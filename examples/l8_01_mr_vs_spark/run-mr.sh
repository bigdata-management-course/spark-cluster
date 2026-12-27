#!/usr/bin/env bash
# Average fare per pickup zone as Hadoop Streaming on the Hadoop lab (hadoop-cluster repo).
# Run: ./run-mr.sh [--passes N]   (N jobs with fare-per-mile thresholds 4..)
# Output: HDFS /data/out/mr_avg_fare (or mr_pass_<i>); prints TIME lines.
set -euo pipefail
cd "$(dirname "$0")"

# stdin is needed: the mapper and reducer are copied in through it
NN="docker exec -i hadoop-lab-namenode-1"
IN=/data/taxi_2024_01_csv
PASSES=0
[ "${1:-}" = "--passes" ] && PASSES=$2

for f in mapper.py reducer.py; do $NN sh -c "cat > /tmp/$f" <"$f"; done

# [start:job]
job() { # job <output dir> [threshold]
    $NN hdfs dfs -rm -r -f -skipTrash "$1" >/dev/null
    $NN mapred streaming -D mapreduce.job.reduces=2 \
        -files /tmp/mapper.py,/tmp/reducer.py \
        -mapper "python3 mapper.py ${2:-}" -reducer "python3 reducer.py" \
        -input "$IN" -output "$1" >&2
}
# [end:job]

stamp() { date +%s.%N; }
if [ "$PASSES" -eq 0 ]; then
    t0=$(stamp)
    job /data/out/mr_avg_fare
    t1=$(stamp)
    echo "TIME mapreduce $(echo "$t1 - $t0" | bc -l | xargs printf '%.2f')"
else
    for i in $(seq 1 "$PASSES"); do
        t0=$(stamp)
        job "/data/out/mr_pass_$i" "$((3 + i))"
        t1=$(stamp)
        echo "TIME mapreduce_pass$i $(echo "$t1 - $t0" | bc -l | xargs printf '%.2f')"
    done
fi
