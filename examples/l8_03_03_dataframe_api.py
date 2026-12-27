"""Step 3: DataFrame API: select/filter/withColumn/groupBy/agg/join/orderBy, and cast vs try_cast.
Run: spark-submit /work/examples/l8_03_03_dataframe_api.py
Output: out/l8_03_03_dataframe_api.txt"""
from pyspark.sql import functions as F

from common import data_path, get_spark

spark = get_spark("l8_03_03_dataframe_api")
# [start:setup]
trips = spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
zones = spark.read.csv(data_path("taxi_zone_lookup.csv"), header=True,
                       schema="LocationID INT, Borough STRING, Zone STRING, service_zone STRING")
# [end:setup]

# [start:select]
t = (trips.select("tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "fare_amount", "tip_amount")
     .where((F.col("fare_amount") > 0) & F.col("PULocationID").isNotNull()))
print("rows kept:", t.count(), "of", trips.count())
t.show(3)
# [end:select]

# [start:withcolumn]
secs = F.timestamp_diff("SECOND", "tpep_pickup_datetime", "tpep_dropoff_datetime")
t = t.withColumn("minutes", F.round(secs / 60, 1)).withColumn("tip_pct", F.round(100 * F.col("tip_amount") / F.col("fare_amount"), 1))
t.select("fare_amount", "tip_amount", "tip_pct", "minutes").show(3)
# [end:withcolumn]

# [start:groupby]
by_zone = (t.groupBy("PULocationID")
           .agg(F.count("*").alias("trips"), F.round(F.avg("fare_amount"), 2).alias("avg_fare")))
by_zone.orderBy(F.desc("trips")).show(3)
# [end:groupby]

# [start:join]
named = by_zone.join(zones, by_zone.PULocationID == zones.LocationID, "left")
print(named.columns)
named.select("Zone", "Borough", "trips", "avg_fare").orderBy(F.desc("trips")).show(5, truncate=False)
print("zones without a name:", named.where(F.col("Zone").isNull()).count())
# [end:join]

# [start:cast]
bad = spark.createDataFrame([("12",), ("x7",)], "s STRING")
bad.select(F.expr("try_cast(s AS INT)").alias("try_cast")).show()
try:
    bad.select(F.col("s").cast("int")).show()
except Exception as e:
    print(type(e).__name__, "->", str(e).splitlines()[0][:215])
# [end:cast]

# [start:mistake]
c = F.col("fare_amount")
for label, build in [("python and", lambda: (c > 0) and F.col("PULocationID").isNotNull()),
                     ("no brackets", lambda: c > 0 & F.col("PULocationID").isNotNull())]:
    try:
        t.where(build())
    except Exception as e:
        print(f"{label:11s}", type(e).__name__, "->", str(e).splitlines()[0][:130])
# [end:mistake]
spark.stop()
