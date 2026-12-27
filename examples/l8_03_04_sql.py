"""Step 4: the same query as SQL over a temp view; views are per session.
Run: spark-submit /work/examples/l8_03_04_sql.py
Output: out/l8_03_04_sql.txt"""
import re

from pyspark.sql import functions as F

from common import data_path, get_spark, plan_of

spark = get_spark("l8_03_04_sql")
# [start:setup]
trips = spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet")).where("fare_amount > 0")
zones = spark.read.csv(data_path("taxi_zone_lookup.csv"), header=True,
                       schema="LocationID INT, Borough STRING, Zone STRING, service_zone STRING")
# [end:setup]

# [start:view]
trips.createOrReplaceTempView("trips")
zones.createOrReplaceTempView("zones")
sql = spark.sql("""
    SELECT z.Borough, COUNT(*) AS trips, ROUND(AVG(t.fare_amount), 2) AS avg_fare
    FROM trips t JOIN zones z ON t.PULocationID = z.LocationID
    GROUP BY z.Borough ORDER BY trips DESC""")
sql.show(4)
# [end:view]

# [start:same]
api = (trips.join(zones, trips.PULocationID == zones.LocationID)
       .groupBy("Borough").agg(F.count("*").alias("trips"), F.round(F.avg("fare_amount"), 2).alias("avg_fare"))
       .orderBy(F.desc("trips")))
norm = lambda df: re.sub(r"#\d+|plan_id=\d+", "#N", plan_of(df))
print("same rows :", sql.collect() == api.collect())
print("same plan :", norm(sql) == norm(api))
# [end:same]

# [start:scope]
print("this session  :", spark.sql("SELECT COUNT(*) AS n FROM zones").first().n)
try:
    spark.newSession().sql("SELECT COUNT(*) FROM zones").show()
except Exception as e:
    print(type(e).__name__, "->", str(e).splitlines()[0][:150])
# [end:scope]
spark.stop()
