#!/usr/bin/env bash
# Run both jobs, check the per-zone averages agree within 1e-6, print the three timings.
# Run: ./compare.sh   (needs bd-spark cluster, hadoop-lab and l8_00_prepare_csv.py done)
# Output: TIME lines; exits non-zero when the sorted outputs differ.
set -euo pipefail
cd "$(dirname "$0")"

NN="docker exec hadoop-lab-namenode-1"
SPARK="docker compose -p bd-spark -f ../../cluster/docker-compose.yml exec -T -e SPARK_MASTER=spark://spark-master:7077 -e DATA_DIR=hdfs://namenode:8020/data jupyter"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

./run-mr.sh | grep '^TIME '
$SPARK spark-submit /work/examples/l8_01_mr_vs_spark/job_spark.py | grep '^TIME '

# Sums run in a different order in the two engines: compare with a tolerance, not text.
norm() { LC_ALL=C sort -n | tr ',' '\t'; }
$NN hdfs dfs -cat '/data/out/mr_avg_fare/part-*' | norm >"$tmp/mr.tsv"
$NN hdfs dfs -cat '/data/out/spark_avg_fare/part-*.csv' | norm >"$tmp/spark.tsv"
wc -l <"$tmp/mr.tsv" | xargs echo "zones in MapReduce output:"
paste "$tmp/mr.tsv" "$tmp/spark.tsv" | awk -F'\t' '
  { d = $2 - $4; if (d < 0) d = -d; if ($1 != $3 || d > 1e-6) bad++; if (d > max) max = d }
  END { printf "max abs difference: %g\n", max; if (bad) { print bad " zones differ"; exit 1 }
        print "outputs identical within 1e-6" }'
