"""Hold a session open with one cached table so the application UI on :4040 can be read.
Run: spark-submit /work/examples/l8_04_hold_session.py CORES SECONDS
Used by l8_04_live_ui.sh and l8_04_two_sessions.sh (output: out/l8_04_*.txt)."""
import os
import sys
import time

from pyspark.sql import SparkSession

cores, seconds = sys.argv[1], int(sys.argv[2])
spark = SparkSession.builder.appName("l8_04_hold").config("spark.cores.max", cores).getOrCreate()
data = os.environ.get("DATA_DIR", "hdfs://namenode:8020/data")
df = spark.read.parquet(f"{data}/yellow_tripdata_2024-01.parquet").select("PULocationID", "fare_amount", "tip_amount").cache()
print("rows", df.count(), flush=True)
print("READY", flush=True)
time.sleep(seconds)
spark.stop()
