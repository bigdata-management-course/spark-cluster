"""cache() vs persist(level): storage levels, and what a cached RDD saves on the second action.
Run: spark-submit /work/examples/l7_05_cache_persist.py
Output: out/l7_05_cache_persist.txt"""
from pyspark import StorageLevel

from common import get_spark, data_path, timed

spark = get_spark("l7_05_cache_persist")
df = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
      .where("trip_distance > 0 AND fare_amount > 0").select("PULocationID", "fare_amount"))


def base():
    return df.rdd.map(lambda r: (r[0], r[1]))


# [start:levels]
plain, mem, disk, only_disk = base(), base().cache(), base(), base()
disk.persist(StorageLevel.MEMORY_AND_DISK)
only_disk.persist(StorageLevel.DISK_ONLY)
for name, r in [("none", plain), ("cache()", mem), ("MEMORY_AND_DISK", disk), ("DISK_ONLY", only_disk)]:
    print(f"{name:16s}", r.getStorageLevel())
# [end:levels]

# [start:timing]
for name, r in [("none", plain), ("cache", mem), ("memory_and_disk", disk), ("disk_only", only_disk)]:
    timed(f"{name}_action1", r.count)
    timed(f"{name}_action2", r.count)
print("each variant ran the same two count() actions; compare the TIME lines")
# [end:timing]

# [start:dataframe]
print("df before cache ->", df.storageLevel)
df.cache().count()
print("df after cache  ->", df.storageLevel)
df.unpersist()
print("df unpersisted  ->", df.storageLevel)
# [end:dataframe]
for r in (mem, disk, only_disk):
    r.unpersist()
spark.stop()
