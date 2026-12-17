from datetime import datetime

import pyarrow.parquet as pp
from azure.identity import InteractiveBrowserCredential
from mssql_python import connect

# ============================================================
# Start
# ============================================================

start_dt = datetime.now()
print(f"Start Import!... {start_dt:%H:%M:%S}")

# ============================================================
# Configuration
# ============================================================

SERVER = "kcitazrhpasqlprp16.azds.kingcounty.gov"
DATABASE = "hhs_analytics_workspace"

cred = InteractiveBrowserCredential()

# Opens browser window and caches token
cred.authenticate()

conn = connect(
    f"""
    Server={SERVER};
    Database={DATABASE};
    Encrypt=yes;
    TrustServerCertificate=yes;
    Authentication=ActiveDirectoryInteractive
    """
)

TABLE_NAME = "[jwhitehurst].[a_parquet]"

FILE_1_PATH = (
    "C:/temp/apcd/final_schema/"
    "final.apcd_elig_month_20261207.001.parquet"
)

FILE_2_PATH = (
    "C:/temp/apcd/final_schema/"
    "final.apcd_elig_month_20261207.002.parquet"
)

FILE_3_PATH = (
    "C:/temp/apcd/final_schema/"
    "final.apcd_elig_month_20261207.003.parquet"
)

# ============================================================
# Connect
# ============================================================

#conn = connect(SQL_CONNECTION_STRING)
conn.autocommit = True

cursor = conn.cursor()

print(f"Reading files... {datetime.now():%H:%M:%S}")

file_1 = pp.ParquetFile(FILE_1_PATH)
file_2 = pp.ParquetFile(FILE_2_PATH)
file_3 = pp.ParquetFile(FILE_3_PATH)

# ============================================================
# Generate CREATE TABLE from Parquet Schema
# ============================================================


def parquet_to_mssql_create_table(parquet_path: str, table_name: str) -> str:
    """
    Reads a Parquet schema and generates a SQL Server
    CREATE TABLE statement.
    """

    print(f"Creating table definition... {datetime.now():%H:%M:%S}")

    schema = pp.read_schema(parquet_path)

    type_mapping = {
        "bool": "BIT",
        "int8": "TINYINT",
        "int16": "SMALLINT",
        "int32": "INT",
        "int64": "BIGINT",
        "uint8": "TINYINT",
        "uint16": "SMALLINT",
        "uint32": "INT",
        "uint64": "BIGINT",
        "float": "REAL",
        "double": "FLOAT",
        "string": "NVARCHAR(MAX)",
        "binary": "VARBINARY(MAX)",
        "date32[day]": "DATE",
        "timestamp[s]": "DATETIME2",
        "timestamp[ms]": "DATETIME2",
        "timestamp[us]": "DATETIME2",
        "timestamp[ns]": "DATETIME2",
    }

    columns_ddl = []

    for field in schema:

        field_name = field.name
        arrow_type = str(field.type)

        if arrow_type.startswith("decimal"):
            mssql_type = (
                arrow_type
                .replace("decimal128", "DECIMAL")
                .replace("decimal256", "DECIMAL")
            )
        else:
            mssql_type = type_mapping.get(
                arrow_type,
                "NVARCHAR(MAX)"
            )

        nullable = "NULL" if field.nullable else "NOT NULL"

        columns_ddl.append(
            f"    [{field_name}] {mssql_type} {nullable}"
        )

    ddl_body = ",\n".join(columns_ddl)

    return (
        f"CREATE TABLE {table_name} (\n"
        f"{ddl_body}\n"
        f");"
    )


# ============================================================
# Recreate Table
# ============================================================

#drop_sql = f"DROP TABLE IF EXISTS {TABLE_NAME}"
#create_sql = parquet_to_mssql_create_table(
#    FILE_1_PATH,
#    TABLE_NAME
#)

#print(f"Dropping table... {datetime.now():%H:%M:%S}")
#cursor.execute(drop_sql)

#print(f"Creating table... {datetime.now():%H:%M:%S}")
#cursor.execute(create_sql)

#conn.commit()

# ============================================================
# Load File 1
# ============================================================

print(f"Begin loading file 1... {datetime.now():%H:%M:%S}")

cursor.bulkcopy_arrow(
    TABLE_NAME,
    file_1.iter_batches(batch_size=250000),
    timeout=60 * 60 * 3
)

print(f"File 1 complete... {datetime.now():%H:%M:%S}")

# ============================================================
# Load File 2
# ============================================================

print(f"Begin loading file 2... {datetime.now():%H:%M:%S}")

cursor.bulkcopy_arrow(
    TABLE_NAME,
    file_2.iter_batches(batch_size=250000),
    timeout=60 * 60 * 3
)

print(f"File 2 complete... {datetime.now():%H:%M:%S}")

print(f"Begin loading file 3... {datetime.now():%H:%M:%S}")

cursor.bulkcopy_arrow(
    TABLE_NAME,
    file_3.iter_batches(batch_size=250000),
    timeout=60 * 60 * 3
)

print(f"File 3 complete... {datetime.now():%H:%M:%S}")

# ============================================================
# Finish
# ============================================================

cursor.close()
conn.close()

end_dt = datetime.now()

duration = end_dt - start_dt
total_minutes = int(duration.total_seconds() // 60)

hours, minutes = divmod(total_minutes, 60)

print(f"\n{end_dt:%H:%M:%S}: Done!")
print(
    f"Total Duration: {hours} hour(s) and {minutes} minute(s)."
)