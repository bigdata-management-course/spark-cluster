"""Narrow vs wide transformations: only wide ones add a ShuffledRDD to the lineage.
Run: spark-submit /work/examples/l7_02_transformations.py
Output: out/l7_02_transformations.txt"""
import re

from pyspark.sql import functions as F

from common import get_spark, data_path, timed

spark = get_spark("l7_02_transformations")
trips = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
         .where("trip_distance > 0 AND fare_amount > 0"))
zones = spark.read.csv(data_path("taxi_zone_lookup.csv"), header=True, inferSchema=True)


def lineage(rdd):
    s = rdd.toDebugString().decode()
    return re.findall(r"(\w*RDD)\[", s), "ShuffledRDD" in s


# [start:rdd_narrow]
ones = trips.select("PULocationID").rdd.map(lambda r: (r[0], 1))
cheap = ones.filter(lambda kv: kv[0] > 100).map(lambda kv: (kv[0], kv[1] * 2))
words = zones.rdd.map(lambda r: r.Zone).filter(lambda z: z).flatMap(lambda z: z.split())
print("narrow chain ->", lineage(cheap))
print("flatMap      ->", words.count(), "words")
# [end:rdd_narrow]

# [start:rdd_wide]
g = ones.groupByKey().mapValues(sum)
r = ones.reduceByKey(lambda a, b: a + b)
print("groupByKey   ->", lineage(g))
print("reduceByKey  ->", lineage(r))
timed("groupByKey", lambda: g.count())
timed("reduceByKey", lambda: r.count())
assert sorted(g.collect()) == sorted(r.collect())
by_zone = zones.rdd.map(lambda z: (z.LocationID, z.Borough))
j = r.join(by_zone)
print("join         ->", lineage(j))
print("top 5        ->", sorted(((n, z, str(b)) for z, (n, b) in j.collect()), reverse=True)[:5])
# [end:rdd_wide]

# [start:df_equivalents]
res = (trips.where("PULocationID > 100").select("PULocationID")
       .groupBy("PULocationID").count()
       .join(zones, F.col("PULocationID") == F.col("LocationID"))
       .select("Borough", "Zone", "count"))
res.orderBy(F.desc("count"), "Zone").show(5, truncate=False)
# [end:df_equivalents]
spark.stop()
