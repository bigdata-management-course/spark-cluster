"""Analyst what-if: 8 thresholds on fare per mile. Re-read Parquet each pass vs cache once.
Run: spark-submit /work/examples/l7_09_iterative_whatif.py
Output: out/l7_09_iterative_whatif.txt (per-pass times in .time)"""
from common import get_spark, data_path, timed

spark = get_spark("l7_09_iterative_whatif")
path = data_path("yellow_tripdata_2024-01.parquet")
zones = spark.read.csv(data_path("taxi_zone_lookup.csv"), header=True, inferSchema=True)
THRESHOLDS = range(4, 12)


def load():
    return (spark.read.parquet(path).where("trip_distance > 0 AND fare_amount > 0")
            .select("PULocationID", "fare_amount", "trip_distance"))


def one_pass(df, t):
    hit = (df.where(f"fare_amount / trip_distance > {t}")
           .join(zones, df.PULocationID == zones.LocationID).groupBy("Borough").count())
    return sorted((str(b), n) for b, n in hit.collect())


# [start:reread]
print("A: re-read the Parquet every pass")
for i, t in enumerate(THRESHOLDS, 1):
    res = timed(f"A_pass{i}", lambda: one_pass(load(), t))
    print(f"  t={t:2d} total={sum(n for _, n in res)}")
# [end:reread]

# [start:cached]
print("B: cache once, then the same passes")
cached = load().cache()
for i, t in enumerate(THRESHOLDS, 1):
    res = timed(f"B_pass{i}", lambda: one_pass(cached, t))
    print(f"  t={t:2d} total={sum(n for _, n in res)}")
# [end:cached]
spark.stop()
