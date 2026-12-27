"""Step 2: RDD basics on the taxi data: parallelize, map/filter/reduceByKey, collect vs take, partitions, laziness.
Run: spark-submit /work/examples/l8_03_02_rdd_basics.py
Output: out/l8_03_02_rdd_basics.txt"""
from common import data_path, get_spark, job_ids, job_stats

spark = get_spark("l8_03_02_rdd_basics")
sc = spark.sparkContext

# [start:parallelize]
nums = sc.parallelize(range(1, 11), 3)
print("partitions:", nums.getNumPartitions(), "| layout:", nums.glom().collect())
print("squares of evens:", nums.filter(lambda n: n % 2 == 0).map(lambda n: n * n).collect())
# [end:parallelize]

# [start:pairs]
rows = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
        .select("PULocationID", "fare_amount").where("fare_amount > 0").rdd)
pairs = rows.map(lambda r: (r.PULocationID, 1))
counts = pairs.reduceByKey(lambda a, b: a + b)
print("zones:", counts.count())
print("take(3):", counts.take(3))
print("top 3 :", counts.sortBy(lambda kv: -kv[1]).take(3))
# [end:pairs]

# [start:partitions]
print("partitions: rows", rows.getNumPartitions(), "| pairs", pairs.getNumPartitions(),
      "| counts", counts.getNumPartitions())
print(counts.toDebugString().decode())
# [end:partitions]

# [start:lazy]
seen = job_ids(sc)
fares = rows.map(lambda r: r.fare_amount)
print("after map   : jobs =", job_stats(sc, seen)[0])
seen = job_ids(sc)
total = fares.sum()
print("after sum   : jobs =", job_stats(sc, seen)[0], "| total fare =", round(total, 2))
# [end:lazy]
spark.stop()
