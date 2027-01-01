// Read by run_local.sh: joins, a cached table, an RDD shuffle and one job that fails on purpose.
import org.apache.spark.sql.functions._
val a = spark.range(0, 200000, 1, 4).withColumn("k", col("id") % 100)
val b = spark.range(0, 100).withColumnRenamed("id", "k").withColumn("v", col("k") * 2)
a.join(b, "k").groupBy("v").agg(count("*")).collect()
a.cache().count()
a.filter("k = 3").count()
sc.parallelize(1 to 1000, 4).map(x => (x % 10, 1)).reduceByKey(_ + _).collect()
try { sc.parallelize(1 to 4, 4).map(x => 1 / (x - x)).collect() } catch { case _: Throwable => println("expected failure") }
spark.sql("SELECT 1").collect()
spark.stop()
System.exit(0)
