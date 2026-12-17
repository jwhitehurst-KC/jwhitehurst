import argparse
import gc
import os
from datetime import datetime

import psutil
import pyarrow as pa
import pyarrow.parquet as pq
from mssql_python import connect


# ============================================================
# Timestamp logger
# ============================================================
def log(msg):
    print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {msg}")


# ============================================================
# Adaptive batch sizing
# ============================================================
def calculate_batch_size():
    mem = psutil.virtual_memory()
    avail = mem.available
    EST_ROW_SIZE = 800
    safe = int(avail * 0.10)
    est_rows = safe // EST_ROW_SIZE
    return max(50000, min(est_rows, 2000000))


# ============================================================
# SQL → Arrow Type Mapping
# ============================================================
def sql_to_arrow_type(dtype, char_len, precision, scale):
    dt = dtype.upper()

    if dt == "BIGINT": return pa.int64()
    if dt == "INT": return pa.int32()
    if dt == "SMALLINT": return pa.int16()
    if dt == "TINYINT": return pa.int8()
    if dt == "BIT": return pa.bool_()

    if dt in ("DECIMAL", "NUMERIC"):
        return pa.decimal128(precision, scale)

    if dt == "DATE":
        return pa.date32()

    if dt in ("DATETIME", "DATETIME2", "SMALLDATETIME"):
        return pa.timestamp("ms")

    return pa.string()  # VARCHAR, NVARCHAR, CHAR, TEXT, etc.


# ============================================================
# Load SQL Server metadata into Arrow schema
# ============================================================
def load_sql_schema(cursor, schema, table):
    cursor.execute(f"""
        SELECT COLUMN_NAME, DATA_TYPE,
               ISNULL(CHARACTER_MAXIMUM_LENGTH,0),
               ISNULL(NUMERIC_PRECISION,0),
               ISNULL(NUMERIC_SCALE,0)
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = '{schema}'
          AND TABLE_NAME = '{table}'
        ORDER BY ORDINAL_POSITION
    """)

    rows = cursor.fetchall()

    arrow_fields = []
    sql_schema = []

    for name, dtype, char_len, prec, scale in rows:
        arrow_type = sql_to_arrow_type(dtype, char_len, prec, scale)
        arrow_fields.append(pa.field(name, arrow_type))

        sql_schema.append({
            "name": name,
            "dtype": dtype,
            "char_len": char_len,
            "precision": prec,
            "scale": scale
        })

    return pa.schema(arrow_fields), sql_schema


# ============================================================
# Parquet schema validation
# ============================================================
def validate_parquet_schema(path, sql_schema):
    try:
        pf = pq.ParquetFile(path)
        arrow_schema = pf.schema_arrow
    except Exception as e:
        log(f"ERROR reading parquet for validation: {e}")
        return False

    if len(arrow_schema) != len(sql_schema):
        log(f"Schema mismatch column count ({len(arrow_schema)} vs {len(sql_schema)})")
        return False

    for idx, expected in enumerate(sql_schema):
        if arrow_schema[idx].name != expected["name"]:
            log(f"Column mismatch: {arrow_schema[idx].name} != {expected['name']}")
            return False

    return True


# ============================================================
# MAIN EXPORT FUNCTION
# ============================================================
def export_parquet(server, database, schema, table, outdir, outfile,
                   compression="snappy", use_dict=True, target_gb=2):

    TARGET_BYTES = int(target_gb * 1024 * 1024 * 1024)

    start_dt = datetime.now()
    log(f"Starting export for {schema}.{table}")

    # SQL connection
    conn_str = (
        f"Server={server};"
        f"Database={database};"
        f"Encrypt=yes;"
        f"TrustServerCertificate=yes;"
        f"Authentication=ActiveDirectoryIntegrated"
    )
    conn = connect(conn_str)
    conn.autocommit = True
    cursor = conn.cursor()

    # Load schema
    log("Loading table metadata...")
    arrow_schema, sql_schema = load_sql_schema(cursor, schema, table)

    # Count rows
    nrow = cursor.execute(
        f"SELECT COUNT_BIG(*) FROM {schema}.{table}"
    ).fetchone()[0]

    log(f"Row count: {nrow:,}")

    # Batch sizing
    batch_rows = calculate_batch_size()
    log(f"Adaptive batch size: {batch_rows:,} rows")

    # Execute query
    cursor.execute(f"SELECT * FROM {schema}.{table}")
    reader = cursor.arrow_reader(batch_size=batch_rows)

    os.makedirs(outdir, exist_ok=True)

    # Writer state
    file_index = 1
    current_writer = None
    last_pct = 0
    smoothed_file_time = None

    # Start new file
    def start_new_file(idx):
        fname = f"{outfile}.{idx:03d}.parquet"
        fpath = os.path.join(outdir, fname)
        log(f"Starting file: {fname}")
        return fpath

    current_path = start_new_file(file_index)
    file_index += 1

    # Read batches
    for batch in reader:

        df = batch.to_pandas()
        batch = pa.Table.from_pandas(df, schema=arrow_schema, preserve_index=False).to_batches()[0]

        # Lazily create writer
        if current_writer is None:
            current_writer = pq.ParquetWriter(
                current_path,
                schema=arrow_schema,
                compression=compression,
                use_dictionary=False#use_dict
            )
            file_start_time = datetime.now()
            last_pct = 0

        # Write inside try-finally to guarantee footer flush
        try:
            current_writer.write_batch(batch)
        except Exception as e:
            current_writer.close()
            log(f"ERROR during write_batch: {e}")
            raise

        # File-size percentage tracking
        size_now = os.path.getsize(current_path)
        pct_now = int(round((size_now / TARGET_BYTES) * 100))

        if pct_now > last_pct and pct_now <= 100:
            gb_now = size_now / (1024**3)
            log(f"{pct_now}% ({gb_now:.2f} GB / {target_gb:.2f} GB)")
            last_pct = pct_now

        # Rollover when file ≥ target size
        if size_now >= TARGET_BYTES:

            current_writer.close()
            current_writer = None

            elapsed = (datetime.now() - file_start_time).total_seconds()
            log(f"Completed file in {elapsed:.2f} sec")

            # Schema validation
            if validate_parquet_schema(current_path, sql_schema):
                log("Schema OK")
            else:
                log("SCHEMA ERROR")

            # ETA
            if smoothed_file_time is None:
                smoothed_file_time = elapsed
            else:
                smoothed_file_time = 0.7 * smoothed_file_time + 0.3 * elapsed

            # Estimate remaining files (very approximate)
            avg_rows_per_file = batch_rows * (TARGET_BYTES / (batch_rows * 800))
            est_files_total = max(1, int(nrow / avg_rows_per_file))
            remaining_files = max(0, est_files_total - (file_index - 1))

            if remaining_files > 0:
                eta = smoothed_file_time * remaining_files
                log(f"ETA remaining: {int(eta//60)}m {int(eta%60)}s "
                    f"({remaining_files} files left)")

            # Start next file
            current_path = start_new_file(file_index)
            file_index += 1
            last_pct = 0

    # Final file close
    if current_writer:
        current_writer.close()

        if validate_parquet_schema(current_path, sql_schema):
            log("Schema OK for final file")
        else:
            log("SCHEMA ERROR in final file")

    log(f"Export complete for {schema}.{table}")
    duration = (datetime.now() - start_dt).total_seconds() / 60
    log(f"Total duration: {duration:.1f} minutes")


# ============================================================
# CLI
# ============================================================
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Metadata-aware SQL→Parquet exporter")

    parser.add_argument("--server", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--outdir", required=True)
    parser.add_argument("--outfile", required=True)
    parser.add_argument("--compression", default="zstd")
    parser.add_argument("--target_gb", type=float, default=2.0)
    parser.add_argument("--use_dict", action="store_true")

    args = parser.parse_args()

    export_parquet(
        server=args.server,
        database=args.database,
        schema=args.schema,
        table=args.table,
        outdir=args.outdir,
        outfile=args.outfile,
        compression=args.compression,
        use_dict=args.use_dict,
        target_gb=args.target_gb
    )
    