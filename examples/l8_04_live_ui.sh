#!/bin/bash
# Reads the application UI of a live session through its REST API; samples container memory meanwhile.
# Output: out/l8_04_live_ui.txt
DC="docker compose -p bd-spark -f ../cluster/docker-compose.yml"
J=jupyter
$DC exec -T $J bash -c 'rm -f /tmp/hold.log; spark-submit /work/examples/l8_04_hold_session.py 4 40 > /tmp/hold.log 2>/dev/null &
until grep -q READY /tmp/hold.log; do sleep 1; done; cat /tmp/hold.log'
$DC exec -T $J python3 - <<'PY'
import json, urllib.request
get = lambda p: json.load(urllib.request.urlopen("http://localhost:4040/api/v1/" + p))
app = get("applications")[0]
print("application:", app["name"])
for r in get(f"applications/{app['id']}/storage/rdd"):
    print("storage:", r["storageLevel"], "| cached", r["numCachedPartitions"], "of", r["numPartitions"],
          "partitions | memoryUsed", r["memoryUsed"], "B | diskUsed", r["diskUsed"], "B")
for e in get(f"applications/{app['id']}/executors"):
    print("executor", e["id"], "| memoryUsed", e["memoryUsed"], "B of", e["maxMemory"], "B | cores", e["totalCores"])
PY
for _ in 1 2 3; do
    docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' bd-spark-jupyter bd-spark-worker-1 bd-spark-worker-2
    sleep 2
done | sort | awk '{n[$1]=n[$1]" "$2} END{for (k in n) print k":"n[k]}' | sort
$DC exec -T $J pkill -f l8_04_hold_session
