"""Step 5: write results as Parquet, partitionBy, save modes, read back and prune partitions.
Run: spark-submit /work/examples/l8_03_05_write_read.py
Output: out/l8_03_05_write_read.txt"""
import re

from pyspark.sql import functions as F

from common import data_path, get_spark, plan_of, rm_path

spark = get_spark("l8_03_05_write_read")
# [start:setup]
root = data_path("walkthrough")
rm_path(spark, root)
trips = spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet")).where("fare_amount > 0")


def ls(path):
    """Names of the entries under an HDFS directory, without the _SUCCESS marker."""
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return sorted(s.getPath().getName() for s in fs.listStatus(p) if not s.getPath().getName().startswith("_"))
# [end:setup]


# [start:write]
by_zone = trips.groupBy("PULocationID").agg(F.count("*").alias("trips"), F.round(F.avg("fare_amount"), 2).alias("avg_fare"))
by_zone.write.mode("overwrite").parquet(f"{root}/by_zone")
print("files written:", len(ls(f"{root}/by_zone")), ls(f"{root}/by_zone")[:2])
back = spark.read.parquet(f"{root}/by_zone")
print("rows back:", back.count(), "| same as before:", back.count() == by_zone.count())
print(back.dtypes)
# [end:write]

# [start:modes]
for mode in ("append", "ignore", "overwrite"):
    by_zone.write.mode(mode).parquet(f"{root}/by_zone")
    print(f"after {mode:9s}: rows =", spark.read.parquet(f"{root}/by_zone").count())
try:
    by_zone.write.parquet(f"{root}/by_zone")
except Exception as e:
    print("default mode:", type(e).__name__, "->", str(e).splitlines()[0][:150])
# [end:modes]

# [start:partitionby]
slim = trips.select("payment_type", "PULocationID", "fare_amount")
slim.write.mode("overwrite").partitionBy("payment_type").parquet(f"{root}/by_payment")
print("directories:", ls(f"{root}/by_payment"))
print("files in payment_type=1:", len(ls(f"{root}/by_payment/payment_type=1")))
slim.repartition("payment_type").write.mode("overwrite").partitionBy("payment_type").parquet(f"{root}/by_payment_1file")
print("files in payment_type=1 after repartition:", len(ls(f"{root}/by_payment_1file/payment_type=1")))
# [end:partitionby]

# [start:prune]
q = spark.read.parquet(f"{root}/by_payment").where("payment_type = 2")
print(re.search(r"PartitionFilters: \[.*?\](?=, PushedFilters)", plan_of(q)).group(0))
print("rows with payment_type = 2:", q.count())
# [end:prune]
rm_path(spark, root)
spark.stop()
