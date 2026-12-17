source(file.path(here::here(), "R/export_parquet.R"))

export_parquet(
    server_address = "kcitazrhpasqlprp16.azds.kingcounty.gov",
    db_name        = "hhs_analytics_workspace",
    schema_name    = "claims",
    table_name     = "final_apcd_elig_month",
    file_name      = "final.apcd_elig_month_20261207",   
    export_dir     = "//dphcifs/APDE-CDIP/Mcaid-Mcare/testing/test",
    gb_per_file    = 2,
    script_path    = file.path(here::here(), "python/export_parquet.py")
  )

import_parquet(
  parquet_file = "//dphcifs/APDE-CDIP/Mcaid-Mcare/testing/v2_hhsaw/final.apcd_elig_month_20261001.001.parquet",
  conn = apde.connect::connect(),
  schema = "jwhitehurst",
  table = "parquet_r"
)
import_parquet(
  parquet_file = "//dphcifs/APDE-CDIP/Mcaid-Mcare/testing/test/final.apcd_elig_month_20261001.002.parquet",
  conn = apde.connect::connect(),
  schema = "jwhitehurst",
  table = "parquet_r"
)


export_parquet(
    server_address = "kcitazrhpasqlprp16.azds.kingcounty.gov",
    db_name        = "hhs_analytics_workspace",
    schema_name    = "claims",
    table_name     = "ref_apcd_provider",
    file_name      = "ref.apcd_provider_2",   
    export_dir     = "//dphcifs/APDE-CDIP/Mcaid-Mcare/testing/test",
    gb_per_file    = 2,
    compression    = "snappy",
    script_path    = file.path(here::here(), "python/export_parquet.py")
  )

import_parquet(
  parquet_file = "//dphcifs/APDE-CDIP/Mcaid-Mcare/testing/test/ref.apcd_provider_2.001.parquet",
  conn = apde.connect::connect(),
  schema = "jwhitehurst",
  table = "parquet_r_ref_apcd_provider",
  batch_size = 500000
)






class(rg_table)

names(rg_table)

methods(class = class(rg_table))















ts_msg <- function(msg) {
  cat(sprintf("[%s] %s\n",
              format(Sys.time(), "%Y-%m-%d %H:%M:%S"),
              msg))
}
source(file.path(here::here(), "R/export_parquet.R"))
export_dir <- "//dphcifs/APDE-CDIP/deaths-named/meo_backup/"
conn <- apde.connect::connect("hhsaw")
tables <- DBI::dbGetQuery(
  conn, 
  "select table_name from INFORMATION_SCHEMA.TABLES 
  where table_schema = 'jwhitehurst' and table_name like 'edrs%' 
  order by table_name"
)
ts_msg("GETTING COLUMNS")
table_list <- data.frame()
for(i in 1:nrow(tables)) {
  columns <- DBI::dbGetQuery(conn, glue::glue_sql(
"SELECT 
'meo' AS 'schema_name',
{tables[i,1]} AS 'table_name',
[COLUMN_NAME] AS 'column_name',
CONCAT(
  UPPER([DATA_TYPE]), 
	CASE
		WHEN [DATA_TYPE] IN('VARCHAR', 'CHAR', 'NVARCHAR') THEN CONCAT('(',CASE
		                  WHEN [CHARACTER_MAXIMUM_LENGTH] = -1 THEN 'MAX'
		                  ELSE CAST([CHARACTER_MAXIMUM_LENGTH] AS VARCHAR(4))
		                END
		                , ') COLLATE ', [COLLATION_NAME])
		WHEN [DATA_TYPE] IN('DECIMAL', 'NUMERIC') THEN CONCAT('(', [NUMERIC_PRECISION], ',', [NUMERIC_SCALE], ')')
		ELSE ''
	END) AS 'column_type',
[ORDINAL_POSITION] AS 'column_position'
FROM [INFORMATION_SCHEMA].[COLUMNS]
WHERE [TABLE_SCHEMA] = 'jwhitehurst'
AND [TABLE_NAME] = {tables[i,1]}
ORDER BY column_position", .con = conn))
  table_list <- rbind(table_list, columns)
}
ts_msg("EXPORT COLUMN LIST")
xlsx::write.xlsx(
  table_list, 
  file.path(export_dir, "EDRS_tables.xlsx"),  
  append = F,
  row.names = F
)
ts_msg("START TABLE EXPORT")
for(i in 23:nrow(tables)) {
  ts_msg(paste0("EXPORTING TABLE ", i, " OF ", nrow(tables), ": ", tables[i,1]))
export_parquet(
    server_address = "kcitazrhpasqlprp16.azds.kingcounty.gov",
    db_name        = "hhs_analytics_workspace",
    schema_name    = "jwhitehurst",
    table_name     = tables[i,1],
    file_name      = paste0("meo.", tables[i,1]),   
    export_dir     = export_dir,
    gb_per_file    = 2,
    script_path    = file.path(here::here(), "python/export_parquet.py")
  )
}
ts_msg("EXPORT COMPLETE")




