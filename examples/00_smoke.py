"""Cluster smoke test: counts a range(1000) and reports how many executors registered.
Run: spark-submit /work/examples/00_smoke.py   (local mode reports executors=0: only the driver)
Output: stdout only (not captured)."""
from common import get_spark

spark = get_spark("00_smoke")
sc = spark.sparkContext
rows = sc.parallelize(range(1000), 8).count()
executors = sc._jsc.sc().getExecutorMemoryStatus().size() - 1
print(f"executors={executors} rows={rows}")
spark.stop()
