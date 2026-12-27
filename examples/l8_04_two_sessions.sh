#!/bin/bash
# A second application while the first session holds every core, then after the first has stopped.
# Output: out/l8_04_two_sessions.txt
DC="docker compose -p bd-spark -f ../cluster/docker-compose.yml"
J=jupyter
hold() { $DC exec -T $J bash -c "rm -f /tmp/hold.log; spark-submit /work/examples/l8_04_hold_session.py $1 60 > /tmp/hold.log 2>/dev/null &
until grep -q READY /tmp/hold.log; do sleep 1; done"; }
second() { $DC exec -T $J bash -c 'timeout 50 spark-submit /work/examples/00_smoke.py 2>&1 | grep -E "SparkUI. could not bind|Initial job has not accepted|executors=" | sed -E "s/^[0-9/]+ [0-9:]+ //" | uniq | cut -c1-200'; }
echo "## first session takes all cores (spark.cores.max=4)"
hold 4
second
$DC exec -T $J pkill -f l8_04_hold_session
sleep 12
echo "## first session stopped, same second application again"
second
