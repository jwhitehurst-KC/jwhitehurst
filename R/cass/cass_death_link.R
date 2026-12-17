library(apde.connect)
library(apde.etl)

### READ YAML CONFIG FILE ###
config <- yaml::read_yaml(file.path(here::here(), "R", "cass", "cass_death_link.yaml"))

### LOG FUNCTION WITH TIMESTAMP ###
ts_msg <- function(msg) {
  cat(sprintf("[%s] %s\n",
              format(Sys.time(), "%Y-%m-%d %H:%M:%S"),
              msg))
}

### SET VARIABLES ###
cass_schema <- config$cass_schema
cass_list <- config$cass_list_table
cass_link <- config$cass_link_table
cass_death <- config$cass_death_table
ems_schema <- config$ems_schema
ems_data <- config$ems_data_table
ems_link <- config$ems_link_table
noharms_schema <- config$noharms_schema
noharms_link <- config$noharms_link_table
death_stat_schema <- config$death_stat_schema
death_stat <- config$death_stat_table
death_names_schema <- config$death_names_schema
death_names <- config$death_names_table
start_dt <- Sys.time()

### CREATE TABLES IF NECESSARY ###
conn <- apde.connect::connect(config$server)
if(!DBI::dbExistsTable(conn, DBI::Id(schema = cass_schema, table = cass_list))) {
  ts_msg(glue::glue("Creating {cass_schema}.{cass_list} table."))
  apde.etl::create_table(
    conn,
    to_schema = cass_schema,
    to_table = cass_list,
    vars = config$cass_list_vars
  )
}
if(!DBI::dbExistsTable(conn, DBI::Id(schema = cass_schema, table = cass_link))) {
  ts_msg(glue::glue("Creating {cass_schema}.{cass_link} table."))
  apde.etl::create_table(
    conn,
    to_schema = cass_schema,
    to_table = cass_link,
    vars = config$cass_link_vars
  )
}
if(!DBI::dbExistsTable(conn, DBI::Id(schema = cass_schema, table = cass_death))) {
  ts_msg(glue::glue("Creating {cass_schema}.{cass_death} table."))
  apde.etl::create_table(
    conn,
    to_schema = cass_schema,
    to_table = cass_death,
    vars = config$cass_death_vars
  )
}
rm(conn)

### LOAD CASS LIST ###
ts_msg(glue::glue("Adding new entries to {cass_schema}.{cass_list} table."))
# TO DO
#ts_msg(glue::glue("...{x} entries added."))

### ADD NEW CASS LIST ENTRIES TO CASS LINK TABLE ###
ts_msg(glue::glue("Adding new entries to {cass_schema}.{cass_link} table."))
conn <- apde.connect::connect(config$server)
x <- DBI::dbExecute(
  conn,
  glue::glue_sql(
    "INSERT INTO {`cass_schema`}.{`cass_link`}
    (
	    CASSID, 
	    ArrDate
    )
    SELECT 
	    a.CASSID, 
	    a.ArrDate
    FROM {`cass_schema`}.{`cass_list`} a
    LEFT JOIN {`cass_schema`}.{`cass_link`} b 
	    ON a.CASSID = b.CASSID
    WHERE b.CASSID IS NULL;",
    .con = conn
  )
)
rm(conn)
ts_msg(glue::glue("...{x} entries added."))

### LINK ON [FirstArrivingBLSESOPCRID] ###
ts_msg(glue::glue("Finding new matches on [FirstArrivingBLSESOPCRID]."))
conn <- apde.connect::connect(config$server)
x <- DBI::dbExecute(
  conn,
  glue::glue_sql(
    "UPDATE z
    SET 
      z.source_column = 'FirstArrivingBLSESOPCRID',
      z.source_id = a.FirstArrivingBLSESOPCRID COLLATE SQL_Latin1_General_CP1_CS_AS,
      z.ems_hash_id = b.ems_hash_id,
      z.death_id = d.source_id,
      z.noharms_id = c.noharms_id,
      z.link_datetime = GETDATE()
    FROM {`cass_schema`}.{`cass_link`} z
    INNER JOIN {`cass_schema`}.{`cass_list`} a 
      ON z.CASSID = a.CASSID
    INNER JOIN {`ems_schema`}.{`ems_link`} b 
      ON b.source_system = 'EMS' 
        AND LEN(TRIM(a.FirstArrivingBLSESOPCRID)) > 3 
        AND b.source_id LIKE '%' + a.FirstArrivingBLSESOPCRID COLLATE SQL_Latin1_General_CP1_CS_AS
    INNER JOIN {`noharms_schema`}.{`noharms_link`} c 
      ON b.ems_hash_id COLLATE Latin1_General_CS_AS = c.source_id 
        AND c.source_system = 'EMS'
    INNER JOIN {`noharms_schema`}.{`noharms_link`} d 
      ON c.noharms_id = d.noharms_id 
        AND d.source_system = 'DEATH'
    WHERE z.death_id IS NULL;",
    .con = conn
  )
)
rm(conn)
ts_msg(glue::glue("...{x} new matches found."))

### LINK ON [OtherRespondingBLSESOPCRID1] ###
ts_msg(glue::glue("Finding new matches on [OtherRespondingBLSESOPCRID1]."))
conn <- apde.connect::connect(config$server)
x <- DBI::dbExecute(
  conn,
  glue::glue_sql(
    "UPDATE z
    SET 
      z.source_column = 'OtherRespondingBLSESOPCRID1',
      z.source_id = a.OtherRespondingBLSESOPCRID1 COLLATE SQL_Latin1_General_CP1_CS_AS,
      z.ems_hash_id = b.ems_hash_id,
      z.death_id = d.source_id,
      z.noharms_id = c.noharms_id,
      z.link_datetime = GETDATE()
    FROM {`cass_schema`}.{`cass_link`} z
    INNER JOIN {`cass_schema`}.{`cass_list`} a 
      ON z.CASSID = a.CASSID
    INNER JOIN {`ems_schema`}.{`ems_link`} b 
      ON b.source_system = 'EMS' 
        AND LEN(TRIM(a.OtherRespondingBLSESOPCRID1)) > 3 
        AND b.source_id LIKE '%' + a.OtherRespondingBLSESOPCRID1 COLLATE SQL_Latin1_General_CP1_CS_AS
    INNER JOIN {`noharms_schema`}.{`noharms_link`} c 
      ON b.ems_hash_id COLLATE Latin1_General_CS_AS = c.source_id 
        AND c.source_system = 'EMS'
    INNER JOIN {`noharms_schema`}.{`noharms_link`} d 
      ON c.noharms_id = d.noharms_id 
        AND d.source_system = 'DEATH'
    WHERE z.death_id IS NULL;",
    .con = conn
  )
)
rm(conn)
ts_msg(glue::glue("...{x} new matches found."))

### LINK ON [OtherRespondingBLSESOPCRID2] ###
ts_msg(glue::glue("Finding new matches on [OtherRespondingBLSESOPCRID2]."))
conn <- apde.connect::connect(config$server)
x <- DBI::dbExecute(
  conn,
  glue::glue_sql(
    "UPDATE z
    SET 
      z.source_column = 'OtherRespondingBLSESOPCRID2',
      z.source_id = a.OtherRespondingBLSESOPCRID2 COLLATE SQL_Latin1_General_CP1_CS_AS,
      z.ems_hash_id = b.ems_hash_id,
      z.death_id = d.source_id,
      z.noharms_id = c.noharms_id,
      z.link_datetime = GETDATE()
    FROM {`cass_schema`}.{`cass_link`} z
    INNER JOIN {`cass_schema`}.{`cass_list`} a 
      ON z.CASSID = a.CASSID
    INNER JOIN {`ems_schema`}.{`ems_link`} b 
      ON b.source_system = 'EMS' 
        AND LEN(TRIM(a.OtherRespondingBLSESOPCRID2)) > 3 
        AND b.source_id LIKE '%' + a.OtherRespondingBLSESOPCRID2 COLLATE SQL_Latin1_General_CP1_CS_AS
    INNER JOIN {`noharms_schema`}.{`noharms_link`} c 
      ON b.ems_hash_id COLLATE Latin1_General_CS_AS = c.source_id 
        AND c.source_system = 'EMS'
    INNER JOIN {`noharms_schema`}.{`noharms_link`} d 
      ON c.noharms_id = d.noharms_id 
        AND d.source_system = 'DEATH'
    WHERE z.death_id IS NULL;",
    .con = conn
  )
)
rm(conn)
ts_msg(glue::glue("...{x} new matches found."))

### LINK ON [DispatchIncidentNumber] ###
ts_msg(glue::glue("Finding new matches on [DispatchIncidentNumber]."))
conn <- apde.connect::connect(config$server)
x <- DBI::dbExecute(
  conn,
  glue::glue_sql(
    "UPDATE z
    SET 
      z.source_column = 'DispatchIncidentNumber',
      z.source_id = a.DispatchIncidentNumber COLLATE SQL_Latin1_General_CP1_CS_AS,
      z.ems_hash_id = b.ems_hash_id,
      z.death_id = d.source_id,
      z.noharms_id = c.noharms_id,
      z.link_datetime = GETDATE()
    FROM {`cass_schema`}.{`cass_link`} z
    INNER JOIN {`cass_schema`}.{`cass_list`} a 
      ON z.CASSID = a.CASSID
    INNER JOIN {`ems_schema`}.{`ems_data`} y 
      ON LEN(TRIM(a.DispatchIncidentNumber)) > 3 
        AND a.DispatchIncidentNumber = y.CADMasterIncidentNumber
    INNER JOIN {`ems_schema`}.{`ems_link`} b 
      ON b.source_system = 'EMS' 
        AND y.RespondingAgency_PCRNumber COLLATE SQL_Latin1_General_CP1_CS_AS = b.source_id
    INNER JOIN {`noharms_schema`}.{`noharms_link`} c 
      ON b.ems_hash_id COLLATE Latin1_General_CS_AS = c.source_id 
        AND c.source_system = 'EMS'
    INNER JOIN {`noharms_schema`}.{`noharms_link`} d 
      ON c.noharms_id = d.noharms_id 
        AND d.source_system = 'DEATH'
    WHERE z.death_id IS NULL;",
    .con = conn
  )
)
rm(conn)
ts_msg(glue::glue("...{x} new matches found."))

### LINK ON [FirstArrivingBLSIncidentNumber] ###
ts_msg(glue::glue("Finding new matches on [FirstArrivingBLSIncidentNumber]."))
conn <- apde.connect::connect(config$server)
x <- DBI::dbExecute(
  conn,
  glue::glue_sql(
    "UPDATE z
    SET 
      z.source_column = 'FirstArrivingBLSIncidentNumber',
      z.source_id = a.FirstArrivingBLSIncidentNumber COLLATE SQL_Latin1_General_CP1_CS_AS,
      z.ems_hash_id = b.ems_hash_id,
      z.death_id = d.source_id,
      z.noharms_id = c.noharms_id,
      z.link_datetime = GETDATE()
    FROM {`cass_schema`}.{`cass_link`} z
    INNER JOIN {`cass_schema`}.{`cass_list`} a 
      ON z.CASSID = a.CASSID
    INNER JOIN {`ems_schema`}.{`ems_data`} y 
      ON LEN(TRIM(a.FirstArrivingBLSIncidentNumber)) > 3 
        AND a.FirstArrivingBLSIncidentNumber = y.CADMasterIncidentNumber
    INNER JOIN {`ems_schema`}.{`ems_link`} b 
      ON b.source_system = 'EMS' 
        AND y.RespondingAgency_PCRNumber COLLATE SQL_Latin1_General_CP1_CS_AS = b.source_id
    INNER JOIN {`noharms_schema`}.{`noharms_link`} c 
      ON b.ems_hash_id COLLATE Latin1_General_CS_AS = c.source_id 
        AND c.source_system = 'EMS'
    INNER JOIN {`noharms_schema`}.{`noharms_link`} d 
      ON c.noharms_id = d.noharms_id 
        AND d.source_system = 'DEATH'
    WHERE z.death_id IS NULL;",
    .con = conn
  )
)
rm(conn)
ts_msg(glue::glue("...{x} new matches found."))

### LINK ON [OtherRespondingBLSIncidentNumber1] ###
ts_msg(glue::glue("Finding new matches on [OtherRespondingBLSIncidentNumber1]."))
conn <- apde.connect::connect(config$server)
x <- DBI::dbExecute(
  conn,
  glue::glue_sql(
    "UPDATE z
    SET 
      z.source_column = 'OtherRespondingBLSIncidentNumber1',
      z.source_id = a.OtherRespondingBLSIncidentNumber1 COLLATE SQL_Latin1_General_CP1_CS_AS,
      z.ems_hash_id = b.ems_hash_id,
      z.death_id = d.source_id,
      z.noharms_id = c.noharms_id,
      z.link_datetime = GETDATE()
    FROM {`cass_schema`}.{`cass_link`} z
    INNER JOIN {`cass_schema`}.{`cass_list`} a 
      ON z.CASSID = a.CASSID
    INNER JOIN {`ems_schema`}.{`ems_data`} y 
      ON LEN(TRIM(a.OtherRespondingBLSIncidentNumber1)) > 3 
        AND a.OtherRespondingBLSIncidentNumber1 = y.CADMasterIncidentNumber
    INNER JOIN {`ems_schema`}.{`ems_link`} b 
      ON b.source_system = 'EMS' 
        AND y.RespondingAgency_PCRNumber COLLATE SQL_Latin1_General_CP1_CS_AS = b.source_id
    INNER JOIN {`noharms_schema`}.{`noharms_link`} c 
      ON b.ems_hash_id COLLATE Latin1_General_CS_AS = c.source_id 
        AND c.source_system = 'EMS'
    INNER JOIN {`noharms_schema`}.{`noharms_link`} d 
      ON c.noharms_id = d.noharms_id 
        AND d.source_system = 'DEATH'
    WHERE z.death_id IS NULL;",
    .con = conn
  )
)
rm(conn)
ts_msg(glue::glue("...{x} new matches found."))

### LINK ON [OtherRespondingBLSIncidentNumber2] ###
ts_msg(glue::glue("Finding new matches on [OtherRespondingBLSIncidentNumber2]."))
conn <- apde.connect::connect(config$server)
x <- DBI::dbExecute(
  conn,
  glue::glue_sql(
    "UPDATE z
    SET 
      z.source_column = 'OtherRespondingBLSIncidentNumber2',
      z.source_id = a.OtherRespondingBLSIncidentNumber2 COLLATE SQL_Latin1_General_CP1_CS_AS,
      z.ems_hash_id = b.ems_hash_id,
      z.death_id = d.source_id,
      z.noharms_id = c.noharms_id,
      z.link_datetime = GETDATE()
    FROM {`cass_schema`}.{`cass_link`} z
    INNER JOIN {`cass_schema`}.{`cass_list`} a 
      ON z.CASSID = a.CASSID
    INNER JOIN {`ems_schema`}.{`ems_data`} y 
      ON LEN(TRIM(a.OtherRespondingBLSIncidentNumber2)) > 3 
        AND a.OtherRespondingBLSIncidentNumber2 = y.CADMasterIncidentNumber
    INNER JOIN {`ems_schema`}.{`ems_link`} b 
      ON b.source_system = 'EMS' 
        AND y.RespondingAgency_PCRNumber COLLATE SQL_Latin1_General_CP1_CS_AS = b.source_id
    INNER JOIN {`noharms_schema`}.{`noharms_link`} c 
      ON b.ems_hash_id COLLATE Latin1_General_CS_AS = c.source_id 
        AND c.source_system = 'EMS'
    INNER JOIN {`noharms_schema`}.{`noharms_link`} d 
      ON c.noharms_id = d.noharms_id 
        AND d.source_system = 'DEATH'
    WHERE z.death_id IS NULL;",
    .con = conn
  )
)
rm(conn)
ts_msg(glue::glue("...{x} new matches found."))

### ADD NEW CASS MATCHES TO CASS DEATH TABLE ###
ts_msg(glue::glue("Adding newly matched entries to {cass_schema}.{cass_death} table."))
conn <- apde.connect::connect(config$server)
x <- DBI::dbExecute(
  conn,
  glue::glue_sql(
    "INSERT INTO {`cass_schema`}.{`cass_death`}
    (
      CASSID, 
      state_file_number, 
      social_security_number, 
      date_of_death, 
      age, 
      age_type, 
      sex,
      place_of_death_type, 
      autopsy, 
      autopsy_available, 
      underlying_cod_code, 
      date_of_birth, 
      death_county_wa_code
    )
    SELECT 
      z.CASSID,
      a.state_file_number,
      b.social_security_number,
      a.date_of_death,
      a.age,
      a.age_type,
      a.sex,
      a.place_of_death_type,
      a.autopsy,
      a.autopsy_available,
      a.underlying_cod_code,
      a.date_of_birth,
      a.death_county_wa_code
    FROM {`cass_schema`}.{`cass_link`} z 
    INNER JOIN {`death_stat_schema`}.{`death_stat`} a 
      ON z.death_id = a.state_file_number
    INNER JOIN {`death_names_schema`}.{`death_names`} b 
      ON a.state_file_number = b.state_file_number
    LEFT JOIN {`cass_schema`}.{`cass_death`} y 
      ON z.CASSID = y.CASSID
    WHERE y.CASSID IS NULL;",
    .con = conn
  )
)
rm(conn)
ts_msg(glue::glue("...{x} new entries added."))