"""Partition counts and sizes after repartition vs coalesce; coalesce adds no shuffle.
Run: spark-submit /work/examples/l7_07_partitioning.py
Output: out/l7_07_partitioning.txt"""
from common import get_spark, data_path, plan_of

spark = get_spark("l7_07_partitioning")
df = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
      .where("trip_distance > 0 AND fare_amount > 0").select("PULocationID", "fare_amount"))


def sizes(d):
    return sorted(d.rdd.glom().map(len).collect(), reverse=True)


# [start:counts]
print("source          :", df.rdd.getNumPartitions())
print("repartition(8)  :", df.repartition(8).rdd.getNumPartitions())
print("coalesce(2)     :", df.coalesce(2).rdd.getNumPartitions())
print("repartition(8, PULocationID):", df.repartition(8, "PULocationID").rdd.getNumPartitions())
# [end:counts]

# [start:skew]
print("round-robin sizes:", sizes(df.repartition(8)))
print("by-zone sizes    :", sizes(df.repartition(8, "PULocationID")))
print("rows after coalesce(2):", sum(sizes(df.coalesce(2))), "= source rows:", sum(sizes(df)))
# [end:skew]

# [start:plans]
print(plan_of(df.coalesce(2)))
print(plan_of(df.repartition(8, "PULocationID")))
# [end:plans]
spark.stop()
