"""Transformations build a DAG; only an action starts jobs. Counts jobs, stages, tasks.
Run: spark-submit /work/examples/l7_03_lazy_dag.py
Output: out/l7_03_lazy_dag.txt"""
from common import get_spark, data_path, job_ids, job_stats, timed

spark = get_spark("l7_03_lazy_dag")
sc = spark.sparkContext
trips = spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))

# [start:build]
seen = job_ids(sc)
chain = (trips.rdd
         .map(lambda r: (r.PULocationID, r.fare_amount))
         .filter(lambda kv: kv[0] is not None and kv[1] is not None and kv[1] > 0)
         .reduceByKey(lambda a, b: a + b))
print("before action: jobs started =", job_stats(sc, seen)[0])
# [end:build]

print("== PREDICT: how many jobs and stages will the next line start? ==")
# [start:first_action]
timed("first_action", lambda: chain.count())
jobs, stages, tasks = job_stats(sc, seen)
print(f"after count(): jobs={jobs} stages={stages} tasks={tasks}")
# [end:first_action]

print("== PREDICT: and the same action again, without cache? ==")
# [start:second_action]
seen = job_ids(sc)
timed("second_action", lambda: chain.count())
jobs, stages, tasks = job_stats(sc, seen)
print(f"after 2nd count(): jobs={jobs} stages={stages} tasks={tasks}  (input read again)")
# [end:second_action]
spark.stop()
