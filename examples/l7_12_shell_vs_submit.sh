#!/usr/bin/env bash
# The same job two ways: the interactive pyspark shell (fed on stdin) and spark-submit.
# Run: ./l7_12_shell_vs_submit.sh   (needs the bd-spark cluster up)
# Output: stdout only.
set -euo pipefail

JUP="docker compose -p bd-spark -f $(dirname "$0")/../cluster/docker-compose.yml exec -T jupyter"
MASTER=spark://spark-master:7077

# [start:shell]
$JUP pyspark --master $MASTER <<'PY'
# without a tty the shell skips its startup file; run it by hand to get `spark`
exec(open(__import__('os').environ['PYTHONSTARTUP']).read())
zones = spark.read.csv("hdfs://namenode:8020/data/taxi_zone_lookup.csv", header=True)
print(zones.count())
zones.groupBy("Borough").count().orderBy("Borough").show()
PY
# [end:shell]

# [start:submit]
$JUP spark-submit --master $MASTER \
    --executor-memory 1g --total-executor-cores 4 \
    --conf spark.sql.shuffle.partitions=8 \
    /work/examples/00_smoke.py
# [end:submit]
