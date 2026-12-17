import gc
import os
from datetime import datetime

import pandas as pd
import psutil
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from mssql_python import connect
from tqdm import tqdm

# ============================================================
# Configuration
# ============================================================
SERVER = 'kcitazrhpasqlprp16.azds.kingcounty.gov'
DRIVER = '{ODBC Driver 17 for SQL Server}'

TARGET_FILE_GB = 2
TARGET_FILE_BYTES = int(TARGET_FILE_GB * 1024 * 1024 * 1024)
BATCH_DATE = "20261207"

# Parquet compression options: "snappy", "zstd", "gzip", "brotli", "lz4"
PARQUET_COMPRESSION = "snappy"          # snappy is working better than zstd
USE_DICTIONARY_ENCODING = True        


# ============================================================
# Adaptive batch sizing based on available memory
# ============================================================
def calculate_batch_size():
    """
    Estimate Arrow batch size (rows per batch) based on available memory.
    Uses ~10% of available RAM and assumes ~800 bytes per row.
    """
    mem = psutil.virtual_memory()
    avail = mem.available

    EST_ROW_SIZE = 800  # bytes/row median size estimate
    safe_bytes = int(avail * 0.10)

    est_rows = safe_bytes // EST_ROW_SIZE

    # Constrain within safe limits
    return max(50_000, min(est_rows, 2_000_000))


# ============================================================
# Start
# ============================================================
start_dt = datetime.now()
print(start_dt.strftime("%H:%M:%S") + ": Start Export!")


# ============================================================
# Input table list
# ============================================================
data = {
    "db_name": ["hhs_analytics_workspace"],
    "schema_name": ["claims"],
    "table_name": ["ref_apcd_provider"],
    "export_dir": [
        "//dphcifs/APDE-CDIP/Mcaid-Mcare/testing/test/",
    ]
}
df = pd.DataFrame(data)


# ============================================================
# Main export loop
# ============================================================
for _, row in df.iterrows():

    # Build connection string
    conn_str = f"""
        Server={SERVER};
        Database={row['db_name']};
        Encrypt=yes;
        TrustServerCertificate=yes;
        Authentication=ActiveDirectoryIntegrated
    """

    conn = connect(conn_str)
    conn.autocommit = True
    cursor = conn.cursor()

    # Get SQL column types
    schema_rows = cursor.execute(f"""
        SELECT
            COLUMN_NAME,
            DATA_TYPE
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = '{row["schema_name"]}'
        AND TABLE_NAME = '{row["table_name"]}'
        ORDER BY ORDINAL_POSITION
    """).fetchall()

    sql_to_arrow = {
        "bigint": pa.int64(),
        "int": pa.int32(),
        "smallint": pa.int16(),
        "tinyint": pa.int8(),
        "bit": pa.bool_(),
        "float": pa.float64(),
        "real": pa.float32(),
        "varchar": pa.string(),
        "nvarchar": pa.string(),
        "char": pa.string(),
        "nchar": pa.string(),
        "text": pa.string(),
        "date": pa.date32(),
        "datetime": pa.timestamp("us"),
        "datetime2": pa.timestamp("us"),
        "smalldatetime": pa.timestamp("us"),
        "datetimeoffset": pa.timestamp("us"),
    }

    target_fields = []

    for col_name, sql_type in schema_rows:
        sql_type = sql_type.lower()

        if sql_type in sql_to_arrow:
            target_fields.append(
                pa.field(
                    col_name,
                    sql_to_arrow[sql_type],
                    nullable=True
                )
            )

    target_schema = pa.schema(target_fields)


    # Count rows for progress bar
    nrow = cursor.execute(
        f"SELECT COUNT_BIG(*) FROM {row['schema_name']}.{row['table_name']}"
    ).fetchone()[0]

    print(f"\nExporting {row['schema_name']}.{row['table_name']} ({nrow:,} rows)")

    # Adaptive batch size
    ARROW_BATCH_ROWS = calculate_batch_size()
    print(f"Adaptive batch size: {ARROW_BATCH_ROWS:,} rows per batch")

    # Run SELECT
    cursor.execute(f"SELECT * FROM {row['schema_name']}.{row['table_name']}")
    reader = cursor.arrow_reader(batch_size=ARROW_BATCH_ROWS)

    # Ensure directory exists
    os.makedirs(row['export_dir'], exist_ok=True)

    # Track file writing state
    file_index = 1
    current_writer = None
    current_file_path = None
    bytes_written = 0

    # Progress bar
    pbar = tqdm(total=nrow, unit="rows", desc=row["table_name"])

    def start_new_file(file_index):
        file_name = f"{row['table_name']}.{str(file_index).zfill(3)}_{BATCH_DATE}.parquet"  # noqa: B023
        file_path = os.path.join(row['export_dir'], file_name)  # noqa: B023
        print(f"\nStarting new file: {file_name}")
        return file_path, 0  # reset bytes_written

    # Start first file
    current_file_path, bytes_written = start_new_file(file_index)
    file_index += 1

    # Stream batches
    
    for batch_num, batch in enumerate(reader):

        table = pa.Table.from_batches([batch])

        # Print source schema only once
        if batch_num == 0:
            print("\nSource Arrow Schema:")
            print(table.schema)

        # Force SQL types from SQL metadata
        casted_arrays = []

        for field in target_schema:
            arr = table[field.name]

            try:
                arr = pc.cast(
                    arr,
                    target_type=field.type,
                    safe=False
                )
            except Exception as e:
                print(
                    f"Failed casting column "
                    f"{field.name} "
                    f"from {arr.type} "
                    f"to {field.type}"
                )
                raise

            casted_arrays.append(arr)

        table = pa.Table.from_arrays(
            casted_arrays,
            schema=target_schema
        )

        # Writer lazy init on first batch
        if current_writer is None:
            current_writer = pq.ParquetWriter(
                current_file_path,
                target_schema,
                compression=PARQUET_COMPRESSION,
                use_dictionary=USE_DICTIONARY_ENCODING
            )

        current_writer.write_table(table)
        pbar.update(table.num_rows)
        
        # Check actual file size on disk
        actual_size = os.path.getsize(current_file_path)

        if actual_size >= TARGET_FILE_BYTES:
            print(f"Rolling file at {actual_size/1024/1024/1024:.2f} GB")
            current_writer.close()
            current_writer = None
            gc.collect()

            current_file_path, bytes_written = start_new_file(file_index)
            file_index += 1

    # Close last file
    if current_writer:
        current_writer.close()

    pbar.close()
    print(f"Finished exporting {row['schema_name']}.{row['table_name']}")


# ============================================================
# Finish
# ============================================================
end_dt = datetime.now()
duration = end_dt - start_dt
total_minutes = int(duration.total_seconds() // 60)
hours, minutes = divmod(total_minutes, 60)

print("\n" + end_dt.strftime("%H:%M:%S") + ": Done!")
print(f"Total Duration: {hours} hour(s) and {minutes} minute(s).")


