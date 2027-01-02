// Read by run_local.sh: joins, a cached table, an RDD shuffle and one job that fails on purpose.
// The shell carries on after a line that fails, so count the steps that worked and exit with 1 if any did not.
import org.apache.spark.sql.functions._
var steps = 0
val a = spark.range(0, 200000, 1, 4).withColumn("k", col("id") % 100)
val b = spark.range(0, 100).withColumnRenamed("id", "k").withColumn("v", col("k") * 2)
if (a.join(b, "k").groupBy("v").agg(count("*")).collect().length == 100) steps += 1
if (a.cache().count() == 200000) steps += 1
if (a.filter("k = 3").count() == 2000) steps += 1
if (sc.parallelize(1 to 1000, 4).map(x => (x % 10, 1)).reduceByKey(_ + _).collect().length == 10) steps += 1
try { sc.parallelize(1 to 4, 4).map(x => 1 / (x - x)).collect() } catch { case e: org.apache.spark.SparkException => steps += 1 }
if (spark.sql("SELECT 1").collect().length == 1) steps += 1
spark.stop()
System.exit(if (steps == 6) 0 else 1)
