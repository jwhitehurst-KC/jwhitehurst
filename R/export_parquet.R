#' Check whether Python is installed and available on the system PATH
#'
#' @param python_path Character, path to Python executable (default: "python").
#'
#' @return TRUE if Python responds to `--version`, otherwise FALSE.
#' @export
python_installed <- function(python_path = "python") {
  out <- suppressWarnings(
    system(sprintf('"%s" --version', python_path),
           intern = TRUE, ignore.stderr = TRUE)
  )
  return(length(out) > 0)
}

#' Download and launch the Python installer for Windows
#'
#' Downloads the official Python installer into a temporary location and
#' launches it so the user can complete installation manually. R cannot
#' elevate privileges automatically, so the user must approve the install.
#'
#' @return Invisibly returns TRUE after launching the installer.
#' @export
download_python_installer <- function() {

  installer_url <- "https://www.python.org/ftp/python/3.12.3/python-3.12.3-amd64.exe"
  installer_path <- file.path(tempdir(), "python-installer.exe")

  message("[", format(Sys.time(), "%Y-%m-%d %H:%M:%S"), "] Downloading Python installer...")
  download.file(installer_url, installer_path, mode = "wb")

  message("[", format(Sys.time(), "%Y-%m-%d %H:%M:%S"),
          "] Launching Python installer. Please complete installation...")

  shell(sprintf('"%s"', installer_path), wait = FALSE)

  invisible(TRUE)
}

#' Check whether a specific Python module can be imported
#'
#' @param module Character, module name to check.
#' @param python_path Character, Python executable path.
#'
#' @return TRUE if module imports cleanly, FALSE otherwise.
#' @export
python_module_installed <- function(module, python_path = "python") {
  status <- suppressWarnings(
    system(sprintf('"%s" -c "import %s"', python_path, module),
           ignore.stdout = TRUE, ignore.stderr = TRUE)
  )
  return(status == 0)
}

#' Install a Python module using pip
#'
#' @param module Character, module name to install.
#' @param python_path Character, Python executable path.
#'
#' @return Invisibly returns TRUE if installation succeeded.
#' @export
install_python_module <- function(module, python_path = "python") {

  message("[", format(Sys.time(), "%Y-%m-%d %H:%M:%S"),
          "] Installing Python module: ", module)

  cmd <- sprintf('"%s" -m pip install %s --upgrade', python_path, module)
  status <- system(cmd)

  if (status != 0)
    stop(sprintf("Failed to install Python module: %s", module))

  invisible(TRUE)
}

#' Export a SQL Server table to Parquet (~2GB files) via Python exporter
#'
#' This function validates inputs, ensures Python and required modules
#' are installed, ensures export directories exist, and then executes
#' your Python `export_parquet.py` script to stream data from SQL Server
#' into Parquet files of approximately 2GB each.
#'
#' @param server_address SQL Server hostname.
#' @param db_name Database name.
#' @param schema_name Schema of source table.
#' @param table_name Table to export.
#' @param file_name Output filename prefix (e.g. "elig_20261001").
#' @param export_dir Directory where Parquet files will be saved.
#' @param gb_per_file Numeric size in GB (default 2).
#' @param compression Parquet compression codec.
#' @param python_path Path to Python executable.
#' @param script_path Path to `export_parquet.py`.
#'
#' @return TRUE if export succeeded; stops on error.
#' @export
export_parquet <- function(
  server_address,
  db_name,
  schema_name,
  table_name,
  file_name,
  export_dir,
  gb_per_file = 2,
  compression = "zstd",
  python_path = "python",
  script_path = "export_parquet.py"
) {

  # -------------------------------
  # Validate inputs
  # -------------------------------
  if (!dir.exists(export_dir)) {
    message("Creating export directory: ", export_dir)
    dir.create(export_dir, recursive = TRUE)
  }

  # -------------------------------
  # Check Python presence
  # -------------------------------
  if (!python_installed(python_path)) {
    message("Python not detected. Launching installer...")
    download_python_installer()
    stop("Python installation initiated. Please re-run after installing.")
  }

  # -------------------------------
  # Check + install Python modules
  # -------------------------------
  required <- c("psutil", "pyarrow", "tqdm", "mssql_python")
  for (mod in required) {
    if (!python_module_installed(mod, python_path)) {
      install_python_module(mod, python_path)
    }
  }

  # -------------------------------
  # Validate script path
  # -------------------------------
  if (!file.exists(script_path)) {
    stop("Python exporter script not found at: ", script_path)
  }

  # -------------------------------
  # Run export
  # -------------------------------
  
  exit_code <- system2(
  python_path,
  args = c(
    "-u",
    shQuote(script_path),
    "--server", server_address,
    "--database", db_name,
    "--schema", schema_name,
    "--table", table_name,
    "--outdir", shQuote(export_dir),
    "--outfile", shQuote(file_name),
    "--compression", compression,
    "--target_gb", as.character(gb_per_file) 
  ),
  stdout = "",
  stderr = ""
)

  if (exit_code != 0)
    stop(sprintf("export_parquet.py failed with exit code %s", exit_code))

  invisible(TRUE)
}



#' Import a Parquet file into an existing SQL Server table with fast batch inserts
#'
#' This function streams a Parquet file in batches and inserts data into a
#' pre-existing SQL table using ODBC + fast_executemany. It provides timestamped
#' log messages, percent-complete updates (rounded), and ETA estimation similar
#' to the export_parquet.py script.
#'
#' @param parquet_file Path to the .parquet file to import.
#' @param conn An active DBI ODBC connection to SQL Server.
#' @param schema SQL schema name (string).
#' @param table SQL table name (string).
#' @param batch_size Number of rows per insert batch (default 100,000).
#'
#' @return TRUE on success, otherwise stops with an error.
#' @export
import_parquet <- function(
  parquet_file,
  conn,
  schema,
  table,
  batch_size = 100000
) {

  # Timestamped logger
  log_msg <- function(msg) {
    ts <- format(Sys.time(), "%Y-%m-%d %H:%M:%S")
    message(sprintf("[%s] %s", ts, msg))
  }

  if (!file.exists(parquet_file))
    stop("Parquet file not found: ", parquet_file)

  log_msg(sprintf("Starting import of %s into %s.%s",
                  basename(parquet_file), schema, table))

  library(arrow)
  library(DBI)
  library(odbc)

  # ============================================================
  # Open Parquet file in streaming mode (memory-safe)
  # ============================================================
  pfr <- arrow::ParquetFileReader$create(parquet_file)

  # Total rows = sum of row groups
  total_rows <- sum(pfr$num_rows)
  log_msg(sprintf("File contains %s rows",
                formatC(total_rows, format="d", big.mark=",")))

  # Prepare SQL INSERT
  colnames <- pfr$GetSchema()$names
  placeholders <- paste(rep("?", length(colnames)), collapse = ",")

  insert_sql <- sprintf(
    "INSERT INTO %s.%s WITH (TABLOCK) (%s) VALUES (%s)",
    schema,
    table,
    paste(sprintf("[%s]", colnames), collapse = ","),
    placeholders
  )

  #attr(conn, "handle")@ptr$fast_executemany <- TRUE
  cursor <- DBI::dbSendStatement(conn, insert_sql)

  # Progress tracking
  rows_written <- 0
  last_pct <- 0
  start_time <- Sys.time()
  smoothed_eta <- NULL

  
  # ============================================================
  # Stream row groups and insert in chunks
  # ============================================================

  DBI::dbBegin(conn)

  tryCatch({

    for (rg in seq_len(pfr$num_row_groups)) {

      log_msg(sprintf(
        "Reading row group %d of %d",
        rg,
        pfr$num_row_groups
      ))

      # Read a single row group
      rg_table <- pfr$ReadRowGroup(rg - 1)

      # Convert only this row group to a data.frame
      df <- as.data.frame(rg_table)

      # Release Arrow object ASAP
      rm(rg_table)

      n_rows_rg <- nrow(df)

      # Fix timestamp columns if needed
      posixlt_cols <- names(df)[vapply(
        df,
        inherits,
        logical(1),
        what = "POSIXlt"
      )]

      if (length(posixlt_cols) > 0) {
        for (col in posixlt_cols) {
          df[[col]] <- as.POSIXct(df[[col]])
        }
      }

      # ----------------------------------------------------------
      # Insert slices of the row group
      # ----------------------------------------------------------
      for (start_row in seq.int(1, n_rows_rg, by = batch_size)) {

        end_row <- min(start_row + batch_size - 1, n_rows_rg)

        # Creates only the chunk currently being inserted
        batch_df <- df[start_row:end_row, , drop = FALSE]

        DBI::dbBind(cursor, batch_df)

        rows_written <- rows_written + nrow(batch_df)

        # Immediately discard chunk
        rm(batch_df)

        # Progress + ETA
        pct <- floor((rows_written / total_rows) * 100)

        if (pct > last_pct && pct <= 100) {

          last_pct <- pct

          elapsed <- as.numeric(
            difftime(Sys.time(), start_time, units = "secs")
          )

          rows_per_sec <- rows_written / max(elapsed, 0.1)

          remaining_rows <- total_rows - rows_written

          eta_raw <- remaining_rows / max(rows_per_sec, 0.1)

          if (is.null(smoothed_eta)) {
            smoothed_eta <- eta_raw
          } else {
            smoothed_eta <- 0.7 * smoothed_eta + 0.3 * eta_raw
          }

          eta_min <- floor(smoothed_eta / 60)
          eta_sec <- round(smoothed_eta %% 60)

          log_msg(sprintf(
            "%d%% complete (%s / %s rows). ETA: %dm %ds",
            pct,
            formatC(rows_written, format = "d", big.mark = ","),
            formatC(total_rows, format = "d", big.mark = ","),
            eta_min,
            eta_sec
          ))
        }
      }

      # Release row-group dataframe before reading next group
      rm(df)
      # Force memory recovery between row groups
      gc(verbose = FALSE)
    }
  
    
    # Commit ALL inserts once
    DBI::dbCommit(conn)

  }, error = function(e) {

    # Roll back everything if any batch fails
    DBI::dbRollback(conn)

    stop(e)
  })

  DBI::dbClearResult(cursor)

  total_min <- as.numeric(difftime(Sys.time(), start_time, units="mins"))
  log_msg(sprintf("Import completed: %s rows inserted",
                formatC(rows_written, format="d", big.mark=",")))
  log_msg(sprintf("Total duration: %.1f minutes", total_min))

  return(TRUE)
}
