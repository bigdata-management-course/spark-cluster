"""Broadcast variable for a lookup, and the accumulator trap: updates inside a transformation.
Run: spark-submit /work/examples/l7_06_broadcast_accumulator.py
Output: out/l7_06_broadcast_accumulator.txt"""
from common import get_spark, data_path

spark = get_spark("l7_06_broadcast_accumulator")
sc = spark.sparkContext
trips = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
         .where("trip_distance > 0 AND fare_amount > 0"))
zones = spark.read.csv(data_path("taxi_zone_lookup.csv"), header=True, inferSchema=True)

# [start:broadcast]
names = sc.broadcast(dict(zones.rdd.map(lambda z: (z.LocationID, z.Zone)).collect()))
top = (trips.select("PULocationID").rdd
       .map(lambda r: (names.value.get(r[0], "unknown"), 1))
       .reduceByKey(lambda a, b: a + b))
print("busiest pickup zones:", sorted(top.collect(), key=lambda kv: (-kv[1], kv[0]))[:5])
# [end:broadcast]

rows = trips.select("tip_amount").rdd

# [start:accumulator_ok]
no_tip = sc.accumulator(0)
rows.foreach(lambda r: no_tip.add(1) if r[0] == 0 else None)
print("foreach (action)     : trips without tip =", no_tip.value)
# [end:accumulator_ok]

# [start:accumulator_trap]
counted = sc.accumulator(0)


def mark(r):
    if r[0] == 0:
        counted.add(1)
    return r


marked = rows.map(mark)
marked.count()
print("map, after action 1  :", counted.value)
marked.count()
print("map, after action 2  :", counted.value, " <- same data counted again")
# [end:accumulator_trap]
spark.stop()
