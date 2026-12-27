"""Structured Streaming on a deterministic rate-micro-batch source: output modes, watermark, restart.
Run: spark-submit /work/examples/l7_10_stream_rate_microbatch.py
Output: out/l7_10_stream_rate_microbatch.txt (batch durations in .time)"""
import time

from pyspark.sql import functions as F

from common import get_spark, scratch_path, rm_path

spark = get_spark("l7_10_stream_rate_microbatch")
TRIGGER = "500 milliseconds"


# [start:query]
def run(mode, stop_after, ckpt, watermark=True):
    rate = (spark.readStream.format("rate-micro-batch")
            .option("rowsPerBatch", 100).option("advanceMillisPerBatch", 5000).load())
    trips = rate.select((F.col("value") % 20).alias("zone"), F.col("timestamp").alias("pickup_ts"))
    if watermark:
        trips = trips.withWatermark("pickup_ts", "5 seconds")
    counts = trips.groupBy(F.window("pickup_ts", "10 seconds"), "zone").count()

    def show(batch_df, batch_id):
        rows = sorted((str(r.window.start), r.zone, r["count"]) for r in batch_df.collect())
        if batch_id >= stop_after:  # still consume it: Spark 4.1 fails a batch whose state is never read
            return
        print(f"  batch {batch_id}: {len(rows)} rows, first {rows[:2]}")

    q = (counts.writeStream.outputMode(mode).foreachBatch(show)
         .trigger(processingTime=TRIGGER).option("checkpointLocation", ckpt).start())
    while q.lastProgress is None or q.lastProgress["batchId"] < stop_after - 1:
        q.awaitTermination(0.2)
    print(f"TIME batch_duration_ms {q.lastProgress['batchDuration']}")
    q.stop()
# [end:query]


# [start:modes]
print("trigger:", TRIGGER)
for mode, wm in [("complete", False), ("update", True), ("append", True)]:
    print(f"mode={mode} watermark={wm}")
    ckpt = scratch_path(f"l7-ckpt/{mode}")
    rm_path(spark, ckpt)
    run(mode, 6, ckpt, watermark=wm)
# [end:modes]

# [start:recovery]
ckpt = scratch_path("l7-ckpt/recovery")
rm_path(spark, ckpt)
print("first run, 3 batches")
run("update", 3, ckpt)
time.sleep(1)
print("restart with the same checkpoint, up to batch 6")
run("update", 6, ckpt)
# [end:recovery]
spark.stop()
