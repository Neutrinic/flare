"""tpcds.py DATA QUERIES PASSES RESULT [KNOWN_FAILURES...]: every query in QUERIES, PASSES times in one application.

DATA holds one <table>.parquet per table, from tpcds_generate.py. A query that fails is recorded in
RESULT and the run goes on, but the exit status is 1 unless the query is one of KNOWN_FAILURES.
"""
import glob
import json
import os
import re
import sys
import time

from pyspark.sql import SparkSession

data, queries, passes, result = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
known_failures = set(sys.argv[5:])


def number(path):
    name = os.path.basename(path)
    return int(re.search(r"\d+", name).group()), name


spark = SparkSession.builder.getOrCreate()
for path in glob.glob(f"{data}/*.parquet"):
    spark.read.parquet(path).createOrReplaceTempView(os.path.basename(path)[:-len(".parquet")])
paths = sorted(glob.glob(f"{queries}/q*.sql"), key=number)
if not paths:
    sys.exit(f"no queries in {queries}")
runs = []
for n in range(1, passes + 1):
    started, errors = time.time(), 0
    for path in paths:
        query = os.path.basename(path)[:-len(".sql")]
        spark.sparkContext.setJobDescription(f"tpcds {query}")
        t, rows, error = time.time(), None, None
        try:
            with open(path) as fh:
                rows = len(spark.sql(fh.read()).collect())
        except Exception as e:
            error = str(e)[:200]
            errors += 1
        runs.append({"pass": n, "query": query, "seconds": round(time.time() - t, 2), "rows": rows, "error": error})
    print(f"pass {n}: {time.time() - started:.1f}s, errors {errors}", flush=True)
with open(result, "w") as fh:
    json.dump({"app_id": spark.sparkContext.applicationId, "runs": runs}, fh, indent=1)
spark.stop()
unexpected = sorted({r["query"] for r in runs if r["error"]} - known_failures)
if unexpected:
    sys.exit(f"queries failed: {unexpected}")
