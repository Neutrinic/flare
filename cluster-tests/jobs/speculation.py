"""speculation.py SLOW_HOST: tasks take 12 s on SLOW_HOST and 1 s elsewhere, so Spark launches speculative
copies and kills the slow originals. Needs spark.speculation=true."""
import socket
import sys
import time

from pyspark.sql import SparkSession

slow = sys.argv[1]


def work(rows):
    time.sleep(12 if socket.gethostname() == slow else 1)
    yield sum(1 for _ in rows)


spark = SparkSession.builder.getOrCreate()
for i in range(3):
    spark.sparkContext.setJobDescription(f"speculation round {i}")
    print("round", i, sum(spark.sparkContext.parallelize(range(10000), 20).mapPartitions(work).collect()), flush=True)
spark.stop()
