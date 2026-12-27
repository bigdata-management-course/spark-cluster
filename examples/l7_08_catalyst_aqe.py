"""Catalyst plan stages, then the same query with adaptive execution off and on.
Run: spark-submit /work/examples/l7_08_catalyst_aqe.py
Output: out/l7_08_catalyst_aqe.txt"""
from pyspark.sql import functions as F

from common import get_spark, data_path, job_ids, job_stats, plan_of

spark = get_spark("l7_08_catalyst_aqe")
sc = spark.sparkContext
spark.conf.set("spark.sql.shuffle.partitions", 200)
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
trips = spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
zones = spark.read.csv(data_path("taxi_zone_lookup.csv"), header=True, inferSchema=True)

# [start:query]
q = (trips.where("fare_amount > 0 AND trip_distance > 0")
     .join(zones, trips.PULocationID == zones.LocationID)
     .where("Borough = 'Manhattan'")
     .groupBy("Zone").agg(F.avg("fare_amount").alias("avg_fare")))
# [end:query]

# [start:catalyst]
spark.conf.set("spark.sql.adaptive.enabled", "false")
q.explain(extended=True)
# [end:catalyst]

# [start:aqe]
for flag in ("false", "true"):
    spark.conf.set("spark.sql.adaptive.enabled", flag)
    plan = plan_of(q)
    seen = job_ids(sc)
    rows = q.count()
    jobs, stages, tasks = job_stats(sc, seen)
    print(f"adaptive={flag:5s} AdaptiveSparkPlan in plan: {'AdaptiveSparkPlan' in plan}"
          f"  zones={rows} tasks={tasks}")
# [end:aqe]
spark.stop()
