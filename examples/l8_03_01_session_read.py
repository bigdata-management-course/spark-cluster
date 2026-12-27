"""Step 1: a SparkSession on the cluster, read Parquet and CSV from HDFS, and what inferSchema costs.
Run: spark-submit /work/examples/l8_03_01_session_read.py
Output: out/l8_03_01_session_read.txt (read times in .time)"""
from pyspark.sql import SparkSession

from common import data_path, job_ids, job_stats, timed

# [start:session]
spark = SparkSession.builder.appName("l8_03_01_session_read").getOrCreate()
sc = spark.sparkContext
executors = sc._jsc.sc().getExecutorMemoryStatus().size() - 1
print("version", spark.version, "| master", sc.master, "| executors", executors)
# [end:session]

# [start:parquet]
trips = spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
trips.printSchema()
print("rows:", trips.count(), "| partitions:", trips.rdd.getNumPartitions())
trips.select("tpep_pickup_datetime", "PULocationID", "fare_amount").show(3)
# [end:parquet]

# [start:csv]
path = data_path("taxi_zone_lookup.csv")
seen = job_ids(sc)
as_text = spark.read.csv(path, header=True)
print("header only     jobs:", job_stats(sc, seen)[0], as_text.dtypes)
seen = job_ids(sc)
inferred = spark.read.csv(path, header=True, inferSchema=True)
print("inferSchema     jobs:", job_stats(sc, seen)[0], inferred.dtypes)
seen = job_ids(sc)
schema = "LocationID INT, Borough STRING, Zone STRING, service_zone STRING"
typed = spark.read.csv(path, header=True, schema=schema)
print("explicit schema jobs:", job_stats(sc, seen)[0], typed.dtypes)
# [end:csv]

# [start:cost]
big = data_path("taxi_2024_01_csv")
full = ("VendorID INT, tpep_pickup_datetime STRING, tpep_dropoff_datetime STRING, passenger_count DOUBLE,"
        " trip_distance DOUBLE, PULocationID INT, DOLocationID INT, fare_amount DOUBLE,"
        " tip_amount DOUBLE, total_amount DOUBLE")
timed("infer_schema", lambda: print("inferSchema rows:", spark.read.csv(big, inferSchema=True).count()))
timed("explicit_schema", lambda: print("explicit   rows:", spark.read.csv(big, schema=full).count()))
# [end:cost]
spark.stop()
