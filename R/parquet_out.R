library(DBI)
library(duckdb)
library(apde.connect)
library(progress)
library(fs)
library(memuse)
library(arrow)

# ============================================================
# LOGGING WITH TIMESTAMP
# ============================================================
ts_msg <- function(msg) {
  cat(sprintf("[%s] %s\n",
              format(Sys.time(), "%Y-%m-%d %H:%M:%S"),
              msg))
}

# ============================================================
# SMOOTHED ETA FUNCTION
# ============================================================
smooth_eta <- function(prev, new, alpha = 0.2) {
  if (is.null(prev)) return(new)
  prev * (1 - alpha) + new * alpha
}

# ============================================================
# CONFIGURATION
# ============================================================
TARGET_FILE_GB <- 2
TARGET_FILE_BYTES <- TARGET_FILE_GB * 1024^3
BATCH_DATE <- "20261001"
PARQUET_COMPRESSION <- "zstd"

# Initial rough row-size estimate (overridden by sampling)
EST_ROW_SIZE <- 800

calculate_batch_size <- function() {
  mem <- memuse::Sys.meminfo()
  avail <- as.numeric(mem$free, units = "bytes")
  est <- floor((avail * 0.10) / EST_ROW_SIZE)
  max(50000, min(est, 2000000))
}

# ============================================================
# START SCRIPT
# ============================================================
start_dt <- Sys.time()
ts_msg("Starting export process.")

df <- data.frame(
  db_name    = "hhs_analytics_workspace",
  schema_name = "claims",
  table_name  = "final_apcd_elig_month",
  export_dir  = "//dphcifs/APDE-CDIP/Mcaid-Mcare/testing/v2_hhsaw_r/",
  stringsAsFactors = FALSE
)

# ============================================================
# MAIN LOOP
# ============================================================
for (i in seq_len(nrow(df))) {

  row <- df[i, ]

  ts_msg("Connecting to SQL Server...")
  conn <- apde.connect::connect()

  ts_msg("Counting rows...")
  nrow_tbl <- dbGetQuery(
    conn,
    sprintf("SELECT COUNT_BIG(*) AS n FROM %s.%s",
            row$schema_name, row$table_name)
  )$n
  ts_msg(sprintf("Table contains %s rows.", format(nrow_tbl, big.mark=",")))

  batch_rows <- calculate_batch_size()
  ts_msg(sprintf("Adaptive fetch batch size: %s rows",
                 format(batch_rows, big.mark=",")))

  # Open cursor
  qry <- sprintf("SELECT * FROM %s.%s", row$schema_name, row$table_name)
  ts_msg("Opening SQL cursor...")
  rs <- dbSendQuery(conn, qry)

  dir_create(row$export_dir)

  # ============================================================
  # SAMPLE PARQUET SIZE FOR ROWS-PER-FILE ESTIMATION
  # ============================================================
  ts_msg("Sampling first chunk for Parquet compression ratio...")

  first_chunk <- dbFetch(rs, n=batch_rows)
  if (nrow(first_chunk) == 0) stop("SQL returned no rows.")

  sample_path <- file.path(row$export_dir, "SAMPLE.parquet")
  write_parquet(first_chunk, sample_path, compression=PARQUET_COMPRESSION)
  sample_bytes <- file_info(sample_path)$size
  file_delete(sample_path)

  EST_ROW_SIZE <- sample_bytes / nrow(first_chunk)
  ts_msg(sprintf("Estimated Parquet row size: %.2f bytes", EST_ROW_SIZE))

  rows_per_file <- floor(TARGET_FILE_BYTES / EST_ROW_SIZE)
  rows_per_file <- max(rows_per_file, 50000)
  ts_msg(sprintf("Rows per ~%.1fGB file: %s",
                 TARGET_FILE_GB, format(rows_per_file, big.mark=",")))

  # ============================================================
  # INIT DUCKDB
  # ============================================================
  ts_msg("Initializing DuckDB...")

  duck <- dbConnect(duckdb::duckdb())
  dbExecute(duck, "PRAGMA enable_progress_bar;")  # DuckDB native progress

  ts_msg("Creating staging table in DuckDB from first batch...")
  dbWriteTable(duck, "t", first_chunk, overwrite=TRUE)

  total_rows_processed <- nrow(first_chunk)
  rows_in_file <- nrow(first_chunk)

  # Reset ETA tracking
  streaming_eta <- NULL
  streaming_start <- Sys.time()
  rows_streamed <- nrow(first_chunk)
  last_eta_print <- Sys.time()

  # ============================================================
  # PROGRESS BAR
  # ============================================================
  pb <- progress_bar$new(
    format="File :file | Rows :row/:total [:bar] :percent ETA :eta",
    total=nrow_tbl,
    width=70
  )
  pb$tick(0, tokens=list(
    file="001",
    row=total_rows_processed,
    total=nrow_tbl
  ))

  ts_msg("Beginning streaming of SQL rows into DuckDB...")

  files_written <- 0

  # ============================================================
  # STREAM SQL → DUCKDB UNTIL rows_per_file THRESHOLD
  # ============================================================
  repeat {

    chunk <- dbFetch(rs, n=batch_rows)
    if (nrow(chunk) == 0) break

    # Counters
    total_rows_processed <- total_rows_processed + nrow(chunk)
    rows_in_file <- rows_in_file + nrow(chunk)
    rows_streamed <- rows_streamed + nrow(chunk)

    # Append
    dbWriteTable(duck, "t", chunk, append=TRUE)

    # Update progress bar
    pb$tick(nrow(chunk), tokens=list(
      file=sprintf("%03d", files_written + 1),
      row=total_rows_processed,
      total=nrow_tbl
    ))

    # ============================================================
    # STREAMING ETA — only update once per minute
    # ============================================================
    elapsed <- as.numeric(Sys.time() - streaming_start, units="secs")

    if (elapsed > 0) {
      rows_per_sec <- rows_streamed / elapsed
      remaining_rows <- nrow_tbl - total_rows_processed
      raw_eta <- remaining_rows / max(rows_per_sec, 0.00001)

      # smooth it
      streaming_eta <- smooth_eta(streaming_eta, raw_eta)

      # throttle updates
      time_since <- as.numeric(difftime(Sys.time(), last_eta_print, units="secs"))
      if (time_since >= 60) {

        eta_h <- floor(streaming_eta / 3600)
        eta_m <- floor((streaming_eta %% 3600) / 60)
        eta_s <- round(streaming_eta %% 60)

        ts_msg(sprintf("Estimated streaming time remaining: %dh %dm %ds",
                       eta_h, eta_m, eta_s))

        last_eta_print <- Sys.time()
      }
    }

    # ============================================================
    # ROLLOVER CHECK
    # ============================================================
    if (rows_in_file >= rows_per_file) {

      files_written <- files_written + 1
      out_file <- sprintf("%s.%03d_%s.parquet",
                          row$table_name, files_written, BATCH_DATE)
      out_path <- file.path(row$export_dir, out_file)

      ts_msg(sprintf("Writing file %s via DuckDB COPY...", out_file))

      # DuckDB COPY progress is shown automatically
      dbExecute(
        duck,
        sprintf("COPY (SELECT * FROM t) TO '%s' (FORMAT PARQUET, COMPRESSION %s);",
                out_path, PARQUET_COMPRESSION)
      )

      ts_msg(sprintf("Completed writing file %s", out_file))

      # Reset table + counters
      dbExecute(duck, "DELETE FROM t;")
      rows_in_file <- 0
    }
  }

  # ============================================================
  # FINAL FILE
  # ============================================================
  if (rows_in_file > 0) {

    files_written <- files_written + 1
    out_file <- sprintf("%s.%03d_%s.parquet",
                        row$table_name, files_written, BATCH_DATE)
    out_path <- file.path(row$export_dir, out_file)

    ts_msg(sprintf("Writing final file %s...", out_file))

    dbExecute(
      duck,
      sprintf("COPY (SELECT * FROM t) TO '%s' (FORMAT PARQUET, COMPRESSION='%s');",
              out_path, PARQUET_COMPRESSION)
    )

    ts_msg(sprintf("Final file %s completed.", out_file))
  }

  pb$terminate()
  dbClearResult(rs)
  dbDisconnect(duck, shutdown=TRUE)
  dbDisconnect(conn)

  ts_msg(sprintf("Finished exporting %s.%s.",
                 row$schema_name, row$table_name))
}

# ============================================================
# END OF SCRIPT
# ============================================================
end_dt <- Sys.time()
mins <- round(as.numeric(difftime(end_dt, start_dt, units="mins")))

ts_msg("Export complete.")
ts_msg(sprintf("Total Duration: %d hour(s) %d minute(s).",
               floor(mins/60), mins %% 60))