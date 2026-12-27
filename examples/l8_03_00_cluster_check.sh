#!/bin/bash
# What a healthy cluster looks like, from the host. Output: out/l8_03_00_cluster_check.txt
DC="docker compose -p bd-spark -f ../cluster/docker-compose.yml"
echo '$ docker compose -p bd-spark ps'
$DC ps --format 'table {{.Name}}\t{{.Service}}\t{{.Status}}' | sed -E 's/ \(healthy\)/ (healthy)/'
echo
echo '$ curl -s -o /dev/null -w "%{http_code}" <port>'
for p in 8080 8081 8082 8888 18080 4040; do
    printf '%s: ' $p
    curl -s -o /dev/null -w '%{http_code}\n' --max-time 3 localhost:$p/
done
echo
echo '$ curl -s localhost:8080/json/ | python3 -c ...  (aliveworkers, cores, memory)'
curl -s localhost:8080/json/ | python3 -c 'import json,sys; d=json.load(sys.stdin); print("aliveworkers", d["aliveworkers"], "| cores", d["cores"], "| memory", d["memory"], "MB")'
echo
echo '$ hdfs dfs -ls /data/yellow_tripdata_2024-01.parquet /data/taxi_zone_lookup.csv'
docker exec hadoop-lab-namenode-1 hdfs dfs -ls /data/yellow_tripdata_2024-01.parquet /data/taxi_zone_lookup.csv | sed 's/hadoop *supergroup//; s/ [0-9-]* [0-9:]* / /' | grep -v "^Found"
echo
echo '$ make smoke'
make -s -C ../cluster smoke
