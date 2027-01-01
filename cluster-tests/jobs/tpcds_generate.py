"""tpcds_generate.py OUT [SCALE_FACTOR]: TPC-DS data as one Parquet file per table, with DuckDB's tpcds
extension (pip install duckdb). Copy the result to the same path on every node."""
import os
import sys

import duckdb

out, scale = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 1
os.makedirs(out, exist_ok=True)
con = duckdb.connect()
con.execute("INSTALL tpcds; LOAD tpcds;")
con.execute(f"CALL dsdgen(sf={scale})")
for (table,) in con.execute("SHOW TABLES").fetchall():
    con.execute(f"COPY {table} TO '{out}/{table}.parquet' (FORMAT PARQUET)")
    print(table, con.execute(f"SELECT count(*) FROM {table}").fetchone()[0], flush=True)
