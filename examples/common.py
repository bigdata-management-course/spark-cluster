"""Shared helpers: the same example code runs local (SPARK_MASTER=local[4]) and on the cluster."""
import contextlib
import io
import os
import time

from pyspark.sql import SparkSession


def get_spark(name):
    return (SparkSession.builder.appName(name)
            .master(os.environ.get("SPARK_MASTER", "local[4]"))
            .config("spark.sql.shuffle.partitions", 8)
            .config("spark.default.parallelism", 8)
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


def data_path(rel):
    return os.environ.get("DATA_DIR", "file:///data") + "/" + rel


def scratch_path(rel):
    # State and output must be visible to every executor: local FS only in local mode.
    if os.environ.get("SPARK_MASTER", "local[4]").startswith("local"):
        return "file:///tmp/l7/" + rel
    return data_path("tmp/" + rel)


def rm_path(spark, p):
    jp = spark._jvm.org.apache.hadoop.fs.Path(p)
    jp.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).delete(jp, True)


def timed(label, fn):
    t = time.perf_counter()
    result = fn()
    print(f"TIME {label} {time.perf_counter() - t:.2f}")
    return result


def job_ids(sc):
    return set(sc.statusTracker().getJobIdsForGroup())


def job_stats(sc, seen):
    """(jobs, stages, completed tasks) of the jobs started since `seen`."""
    time.sleep(1)  # listener bus is asynchronous
    st = sc.statusTracker()
    jobs = job_ids(sc) - set(seen)
    stages = {s for j in jobs for s in st.getJobInfo(j).stageIds}
    infos = [st.getStageInfo(s) for s in stages]
    return len(jobs), len(stages), sum(i.numCompletedTasks for i in infos if i)


def plan_of(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain()
    return buf.getvalue()
