from mssql_python import connect
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pp
import time

import math
from datetime import datetime

SQL_CONNECTION_STRING="Server=kcitazrhpasqlprp16.azds.kingcounty.gov;Database=hhs_analytics_workspace;Encrypt=yes;TrustServerCertificate=yes;Authentication=ActiveDirectoryInteractive"

conn = connect(SQL_CONNECTION_STRING)
cursor = conn.cursor()

# source: stg_claims.apcd_claim_pharmacy
## How many rows?
nrow = cursor.execute('select count(*) as N from claims.ref_apcd_provider').fetchall()
nrow = nrow[0][0]
num_rows_per_file = nrow

# Open the connection as an arrow stream
cursor.execute('select * from claims.ref_apcd_provider')
reader = cursor.arrow_reader(batch_size = num_rows_per_file)

iter = 1
print(datetime.now().strftime("%H:%M:%S"))
for batch in reader:
    start = time.perf_counter()
    print('Starting iteration ' + str(iter) + ' at ' + datetime.now().strftime("%H:%M:%S"))
    out = "//dphcifs/APDE-CDIP/Mcaid-Mcare/testing/test/test_" + str(iter) + ".parquet"
    writer = pp.ParquetWriter(out, batch.schema)
    writer.write_batch(batch)
    writer.close()
    end = time.perf_counter()
    print('End iteration ' + str(iter) + ' at ' + datetime.now().strftime("%H:%M:%S") + " | Elapsed time = " + str(round(end-start)/60))
    iter = iter + 1

print('Done!')



from mssql_python import connect
import pyarrow as pa
import pyarrow.parquet as pq

# 1. Establish the connection
SQL_CONNECTION_STRING="Server=kcitazrhpasqlprp16.azds.kingcounty.gov;Database=hhs_analytics_workspace;Encrypt=yes;TrustServerCertificate=yes;Authentication=ActiveDirectoryInteractive"

conn = connect(SQL_CONNECTION_STRING)
cursor = conn.cursor()

# 2. Execute the query
query = "SELECT * FROM claims.ref_apcd_provider"
cursor.execute(query)

# 3. Fetch all rows and extract column names
rows = cursor.fetchall()
columns = [column[0] for column in cursor.description]

# 4. Check if data was actually returned
if not rows:
    print("Warning: No data returned from the database query.")
else:
    # 5. Pivot rows into column arrays (required by PyArrow tables)
    column_data = list(zip(*rows))
    
    # 6. Create the PyArrow Table and write to Parquet
    pa_table = pa.Table.from_arrays(column_data, names=columns)
    pq.write_table(pa_table, '//dphcifs/APDE-CDIP/Mcaid-Mcare/testing/test/output_data.parquet')
    print(f"Successfully exported {len(rows)} rows.")

# 7. Always close your connections
cursor.close()
conn.close()
#############################


