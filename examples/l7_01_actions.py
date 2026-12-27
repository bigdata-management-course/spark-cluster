"""Actions run the DAG and either return data to the driver or write it out.
Run: spark-submit /work/examples/l7_01_actions.py
Output: out/l7_01_actions.txt"""
from common import get_spark, data_path, scratch_path, rm_path

spark = get_spark("l7_01_actions")
sc = spark.sparkContext
trips = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
         .where("trip_distance > 0 AND fare_amount > 0"))

# [start:rdd_actions]
fares = trips.select("PULocationID", "fare_amount").rdd.map(lambda r: (r[0], r[1]))
print("count       ->", fares.count())
print("first       ->", fares.first())
print("take(5)     ->", fares.take(5))
print("reduce      ->", round(fares.map(lambda kv: kv[1]).reduce(lambda a, b: a + b), 1))
print("countByKey  ->", sorted(fares.countByKey().items())[:3], "...")
big = fares.filter(lambda kv: kv[1] > 300).collect()
print("collect     ->", len(big), "rows, brought to the driver")
fares.foreach(lambda kv: None)
# [end:rdd_actions]

# [start:write_actions]
out = scratch_path("l7_01_text")
rm_path(spark, out)
fares.saveAsTextFile(out)
print("saveAsTextFile ->", sc.textFile(out).count(), "lines written by the executors")
trips.limit(5).show()
trips.write.mode("overwrite").parquet(scratch_path("l7_01_parquet"))
# [end:write_actions]

print("returns data to the driver: count, first, take, reduce, countByKey, collect")
print("writes or runs for effect : foreach, saveAsTextFile, write.parquet")
spark.stop()
