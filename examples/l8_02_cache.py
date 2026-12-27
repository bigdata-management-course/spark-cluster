"""cache() visible in the plan: InMemoryRelation replaces the scan, and the second pass gets cheap.
Run: spark-submit /work/examples/l8_02_cache.py
Output: out/l8_02_cache.txt (pass times in .time)"""
from pyspark.sql import functions as F

from common import get_spark, data_path, plan_of, timed

spark = get_spark("l8_02_cache")
# [start:setup]
base = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
        .where("trip_distance > 0 AND fare_amount > 0").select("PULocationID", "fare_amount"))


def query():
    return base.groupBy("PULocationID").agg(F.avg("fare_amount").alias("avg_fare"))
# [end:setup]


# [start:uncached]
for i in (1, 2):
    timed(f"uncached_pass{i}", query().collect)
print(plan_of(query()))
# [end:uncached]

# [start:cached]
base.cache()
for i in (1, 2):
    timed(f"cached_pass{i}", query().collect)
plan = plan_of(query())
print(plan)
print("storage level:", base.storageLevel)
if "InMemoryRelation" not in plan:
    raise SystemExit("missing InMemoryRelation")
base.unpersist()
# [end:cached]
spark.stop()
