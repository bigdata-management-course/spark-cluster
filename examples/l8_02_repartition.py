"""repartition shuffles (Exchange), coalesce does not (Coalesce); shuffle partition count sets task count.
Run: spark-submit /work/examples/l8_02_repartition.py
Output: out/l8_02_repartition.txt"""
from common import get_spark, data_path, job_ids, job_stats, plan_of

spark = get_spark("l8_02_repartition")
sc = spark.sparkContext
# [start:setup]
spark.conf.set("spark.sql.adaptive.enabled", "false")
df = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
      .where("trip_distance > 0 AND fare_amount > 0").select("PULocationID", "fare_amount"))


def expect(plan, present, absent=()):
    for s in present:
        if s not in plan:
            raise SystemExit(f"missing {s}")
    for s in absent:
        if s in plan:
            raise SystemExit(f"unexpected {s}")
# [end:setup]


# [start:plans]
by_key, rr, co = df.repartition(8, "PULocationID"), df.repartition(8), df.coalesce(2)
for name, d in [("repartition(8, PULocationID)", by_key), ("repartition(8)", rr), ("coalesce(2)", co)]:
    print(f"-- {name}: {d.rdd.getNumPartitions()} partitions")
    print(plan_of(d))
expect(plan_of(by_key), ["Exchange hashpartitioning"])
expect(plan_of(rr), ["RoundRobinPartitioning"])
expect(plan_of(co), ["Coalesce 2"], ["Exchange"])
# [end:plans]

# [start:tasks]
for n in (8, 200):
    spark.conf.set("spark.sql.shuffle.partitions", n)
    seen = job_ids(sc)
    df.groupBy("PULocationID").count().collect()
    jobs, stages, tasks = job_stats(sc, seen)
    print(f"shuffle.partitions={n:3d}: stages={stages} tasks={tasks}")
# [end:tasks]
spark.stop()
