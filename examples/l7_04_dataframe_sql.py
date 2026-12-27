"""Same question three ways: RDD, DataFrame, SQL. Average fare per borough.
Run: spark-submit /work/examples/l7_04_dataframe_sql.py
Output: out/l7_04_dataframe_sql.txt"""
from pyspark.sql import functions as F

from common import get_spark, data_path, timed

spark = get_spark("l7_04_dataframe_sql")
trips = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
         .where("trip_distance > 0 AND fare_amount > 0"))
zones = spark.read.csv(data_path("taxi_zone_lookup.csv"), header=True, inferSchema=True)
fmt = lambda rows: sorted((str(b), round(a, 4)) for b, a in rows)

# [start:rdd]
zone_borough = dict(zones.rdd.map(lambda z: (z.LocationID, z.Borough)).collect())
by_borough = (trips.select("PULocationID", "fare_amount").rdd
              .filter(lambda r: r[0] in zone_borough)
              .map(lambda r: (zone_borough[r[0]], (r[1], 1)))
              .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
              .map(lambda kv: (kv[0], kv[1][0] / kv[1][1])))
rdd_res = fmt(timed("rdd", by_borough.collect))
# [end:rdd]

# [start:dataframe]
df = (trips.join(zones, trips.PULocationID == zones.LocationID)
      .groupBy("Borough").agg(F.avg("fare_amount").alias("avg_fare")))
df_res = fmt(timed("dataframe", lambda: [tuple(r) for r in df.collect()]))
# [end:dataframe]

# [start:sql]
trips.createOrReplaceTempView("trips")
zones.createOrReplaceTempView("zones")
q = """SELECT Borough, AVG(fare_amount) AS avg_fare
       FROM trips JOIN zones ON PULocationID = LocationID GROUP BY Borough"""
sql_res = fmt(timed("sql", lambda: [tuple(r) for r in spark.sql(q).collect()]))
# [end:sql]

for name, res in [("rdd", rdd_res), ("dataframe", df_res), ("sql", sql_res)]:
    print(f"{name:9s}", res)
if not (rdd_res == df_res == sql_res):
    raise SystemExit("the three APIs disagree")
print("identical results")
spark.stop()
