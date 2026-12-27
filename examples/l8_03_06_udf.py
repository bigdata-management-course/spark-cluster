"""Step 6: a Python UDF against the built-in function for the same job; a silent null.
Run: spark-submit /work/examples/l8_03_06_udf.py
Output: out/l8_03_06_udf.txt (times in .time)"""
from pyspark.sql import functions as F

from common import data_path, get_spark, plan_of, timed

spark = get_spark("l8_03_06_udf")
# [start:setup]
trips = (spark.read.parquet(data_path("yellow_tripdata_2024-01.parquet"))
         .select("trip_distance", "fare_amount").where("trip_distance > 0 AND fare_amount > 0"))
# [end:setup]

# [start:udf]
@F.udf("string")
def band(d):
    return "short" if d < 1 else "medium" if d < 5 else "long"


with_udf = trips.withColumn("band", band("trip_distance")).groupBy("band").count()
timed("udf", with_udf.collect)
print(sorted(tuple(r) for r in with_udf.collect()))
print("python nodes in plan:", sorted({l.strip() for l in plan_of(with_udf).splitlines() if "Python" in l}))
# [end:udf]

# [start:builtin]
band_col = F.when(F.col("trip_distance") < 1, "short").when(F.col("trip_distance") < 5, "medium").otherwise("long")
builtin = trips.withColumn("band", band_col).groupBy("band").count()
timed("builtin", builtin.collect)
print(sorted(tuple(r) for r in builtin.collect()))
print("same result:", sorted(tuple(r) for r in builtin.collect()) == sorted(tuple(r) for r in with_udf.collect()))
print("python nodes in plan:", sorted({l.strip() for l in plan_of(builtin).splitlines() if "Python" in l}))
# [end:builtin]

# [start:null]
doubled = F.udf(lambda d: d * 2, "int")
trips.limit(3).select("trip_distance", doubled("trip_distance").alias("doubled_as_int")).show()
# [end:null]
spark.stop()
