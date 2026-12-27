"""Join strategy: SortMergeJoin before, BroadcastHashJoin after a hint, and without a hint under AQE.
Run: spark-submit /work/examples/l8_02_explain_join.py
Output: out/l8_02_explain_join.txt (action times in .time)"""
from pyspark.sql import functions as F

from common import get_spark, data_path, plan_of, timed

spark = get_spark("l8_02_explain_join")
# [start:setup]
trips = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
         .where("trip_distance > 0 AND fare_amount > 0").select("PULocationID", "fare_amount"))
zones = spark.read.csv(data_path("taxi_zone_lookup.csv"), header=True, inferSchema=True)


def query(z):
    return (trips.join(z, trips.PULocationID == z.LocationID)
            .groupBy("Borough").agg(F.avg("fare_amount").alias("avg_fare")))


def expect(plan, present, absent=()):
    for s in present:
        if s not in plan:
            raise SystemExit(f"missing {s}")
    for s in absent:
        if s in plan:
            raise SystemExit(f"unexpected {s}")
# [end:setup]


# [start:before]
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", -1)
q = query(zones)
plan = plan_of(q)
print(plan)
expect(plan, ["SortMergeJoin"])
timed("sort_merge", q.collect)
# [end:before]

# [start:after]
q = query(F.broadcast(zones))
plan = plan_of(q)
print(plan)
expect(plan, ["BroadcastHashJoin"], ["SortMergeJoin"])
timed("broadcast_hint", q.collect)
# [end:after]

# [start:aqe]
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
spark.conf.unset("spark.sql.adaptive.autoBroadcastJoinThreshold")
spark.conf.set("spark.sql.adaptive.enabled", "true")
q = query(zones)
timed("aqe_no_hint", q.collect)
plan = plan_of(q)
print(plan)
expect(plan, ["BroadcastHashJoin"])
# [end:aqe]
spark.stop()
