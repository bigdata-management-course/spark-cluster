"""Convert the taxi Parquet to header-less CSV in HDFS so Hadoop Streaming can read it.
Run (cluster): spark-submit /work/examples/l8_00_prepare_csv.py
Output: stdout only; CSV lands in $DATA_DIR/taxi_2024_01_csv"""
from common import get_spark, data_path

spark = get_spark("l8_00_prepare_csv")
# Block size is picked up at file creation: 128 MB gives ~3 map splits, the lab default 2 MB would give ~160.
spark.sparkContext._jsc.hadoopConfiguration().set("dfs.blocksize", "134217728")
COLS = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
        "trip_distance", "PULocationID", "DOLocationID", "fare_amount", "tip_amount", "total_amount"]
out = data_path("taxi_2024_01_csv")

# [start:convert]
df = spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet")).select(COLS)
df.coalesce(1).write.mode("overwrite").option("header", False).csv(out)
# [end:convert]

jvm = spark._jvm
p = jvm.org.apache.hadoop.fs.Path(out)
fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
print("parquet rows:", df.count())
print("csv rows    :", spark.read.csv(out).count())
print("csv bytes   :", fs.getContentSummary(p).getLength())
spark.stop()
