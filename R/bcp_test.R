### 141 minutes. extract and load
library(apde.etl)
library(zip)
library(R.utils)
library(stringr)

log_msg <- function(msg) {
  ts <- format(Sys.time(), "%Y-%m-%d %H:%M:%S")
  message(sprintf("[%s] %s", ts, msg))
}

start_time <- Sys.time()
dir <- "C:/temp/apcd/final_schema"
#dir <- "//dphcifs/APDE-CDIP/Mcaid-Mcare/testing/bcp"
files <- as.data.frame(list.files(dir))
names(files) <- c("file_name")
files$file_path <- file.path(dir, files$file_name)
files$rows_file <- 0
files$rows_sql <- 0
config <- list()
config$db_name <- "hhs_analytics_workspace"
config$server_path <- "hhsaw"
config$odb_name <- "hhsaw"


for(i in 1:nrow(files)) {
  log_msg(paste0("File ", i, ""))
  log_msg(paste0("...Extracting File: "  , files[i, "file_name"], "..."))
  if(file.exists(str_replace(files[i, "file_path"], '.gz', ''))) {
    file.remove(str_replace(files[i, "file_path"], '.gz', ''))
  }
  gunzip(files[i, "file_path"], remove = F)
  log_msg("...Extracting Complete...")
  # Count rows in file and update ETL log
  log_msg("...Counting Rows in File...")
  file_raw <- str_replace(files[i, "file_path"], ".gz", "")
  files[i, "rows_file"] <- read.table(text = shell(paste("wc -l", file_raw), intern = T))[1,1]
  log_msg("...Loading File to SQL...")
  apde.etl::load_table_from_file(conn = conn,
                       config = config,
                       server = "hhsaw",
                       to_schema = "jwhitehurst",
                       to_table = "a_bcp",
                       file_path = file_raw,
                       truncate = F,
                       first_row = 1,
                       azure = T,
                       azure_uid = keyring::key_list("hhsaw")[["username"]],
                       azure_pwd = keyring::key_get("hhsaw", keyring::key_list("hhsaw")[["username"]])
  )
  log_msg("...Counting Rows in SQL...")
  tot_rows <- sum(files$rows_sql)
  conn <- apde.connect::connect()
  files[i, "rows_sql"] <- DBI::dbGetQuery(conn, "SELECT COUNT(*) FROM jwhitehurst.a_bcp")[1,1] - tot_rows
  log_msg("...Deleting File...")
  file.remove(file_raw)
}
log_msg("COMPLETE")
total_min <- as.numeric(difftime(Sys.time(), start_time, units="mins"))
log_msg(sprintf("Total duration: %.1f minutes", total_min))
