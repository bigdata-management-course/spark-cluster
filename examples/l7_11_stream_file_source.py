"""File-source stream over taxi CSV slices, then the same code as an incremental batch job.
Run: spark-submit /work/examples/l7_11_stream_file_source.py
Output: out/l7_11_stream_file_source.txt"""
from pyspark.sql import functions as F

from common import get_spark, data_path, scratch_path, rm_path

spark = get_spark("l7_11_stream_file_source")
watch = scratch_path("l7-stream/in")
SLICES, ROWS = 4, 1000
SCHEMA = "PULocationID INT, fare_amount DOUBLE, tpep_pickup_datetime TIMESTAMP"
zones = spark.read.csv(data_path("taxi_zone_lookup.csv"), header=True, inferSchema=True)

# [start:slices]
src = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
       .select("PULocationID", "fare_amount", "tpep_pickup_datetime")
       .sample(False, 0.01, seed=7)
       .orderBy("tpep_pickup_datetime", "PULocationID", "fare_amount").limit(SLICES * ROWS))
rows = src.collect()
rm_path(spark, watch)


def drop_slice(i):
    part = spark.createDataFrame(rows[i * ROWS:(i + 1) * ROWS], SCHEMA)
    part.coalesce(1).write.csv(f"{watch}/slice{i}", header=False)
# [end:slices]


# [start:stream]
def start(ckpt, **trigger):
    stream = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1)
              .csv(f"{watch}/*/part-*.csv"))
    totals = (stream.join(zones, stream.PULocationID == zones.LocationID)
              .groupBy("Borough").agg(F.count("*").alias("trips")))

    def show(df, batch_id):
        print(f"  batch {batch_id}:", sorted((str(r.Borough), r.trips) for r in df.collect()))

    rm_path(spark, ckpt)
    return (totals.writeStream.outputMode("complete").foreachBatch(show)
            .option("checkpointLocation", ckpt).trigger(**trigger).start())
# [end:stream]


# [start:run_streaming]
print("streaming: one new file per micro-batch")
q = start(scratch_path("l7-ckpt/files"), processingTime="500 milliseconds")
for i in range(SLICES):
    drop_slice(i)
    q.processAllAvailable()
q.stop()
# [end:run_streaming]

# [start:run_batch]
print("same code, availableNow: all slices as one incremental batch job")
q = start(scratch_path("l7-ckpt/files-now"), availableNow=True)
q.awaitTermination()
# [end:run_batch]
spark.stop()
