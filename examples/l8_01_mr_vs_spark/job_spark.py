"""Average fare per pickup zone in Spark on the same HDFS CSV (and on Parquet as a format effect).
Run: spark-submit /work/examples/l8_01_mr_vs_spark/job_spark.py [--passes N]
Output: $DATA_DIR/out/spark_avg_fare (CSV); TIME lines on stdout."""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from pyspark.sql import functions as F  # noqa: E402

from common import get_spark, data_path, timed  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--passes", type=int, default=0)
args = ap.parse_args()
spark = get_spark("l8_01_job_spark")
SCHEMA = ("VendorID INT, tpep_pickup_datetime STRING, tpep_dropoff_datetime STRING, passenger_count DOUBLE,"
          " trip_distance DOUBLE, PULocationID INT, DOLocationID INT, fare_amount DOUBLE,"
          " tip_amount DOUBLE, total_amount DOUBLE")


def csv_df():
    return spark.read.csv(data_path("taxi_2024_01_csv"), schema=SCHEMA)


def avg_fare(df):
    return (df.where("PULocationID IS NOT NULL AND fare_amount IS NOT NULL")
            .groupBy("PULocationID").agg(F.avg("fare_amount").alias("avg_fare")))


if args.passes == 0:
    # [start:single]
    out = data_path("out/spark_avg_fare")
    timed("spark_csv", lambda: avg_fare(csv_df()).coalesce(1).write.mode("overwrite").csv(out))
    parquet = spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
    timed("spark_parquet_format_effect", lambda: avg_fare(parquet).collect())
    # [end:single]
else:
    # [start:passes]
    df = csv_df().cache()
    for i in range(1, args.passes + 1):
        hit = df.where(f"trip_distance > 0 AND fare_amount / trip_distance > {3 + i}")
        timed(f"spark_pass{i}", lambda: avg_fare(hit).collect())
    # [end:passes]
spark.stop()
