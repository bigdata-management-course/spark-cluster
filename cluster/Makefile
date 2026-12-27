COMPOSE = docker compose -p bd-spark
JUP = bd-spark-jupyter

.PHONY: check-hadoop up down smoke stop-mr shell hdfs-data

check-hadoop:
	@docker network inspect hadoop-lab_default >/dev/null 2>&1 || \
	  { echo "start the Hadoop lab first: 'make up' in your hadoop-cluster clone"; exit 1; }

up: check-hadoop
	$(COMPOSE) build
	$(COMPOSE) up -d --wait

# never -v: the event-log volume is kept, the Hadoop lab is not touched
down:
	$(COMPOSE) down

smoke:
	@docker exec $(JUP) /opt/spark/bin/spark-submit /work/examples/00_smoke.py 2>/dev/null

# frees ~3.8 GB of Docker memory once the MapReduce demo is done
stop-mr:
	docker compose -p hadoop-lab stop resourcemanager nodemanager historyserver

shell:
	docker exec -it $(JUP) bash

# loads ./data into HDFS /data; chmod because the jupyter user (root) is not the hdfs superuser
NN = docker exec -i hadoop-lab-namenode-1
hdfs-data:
	$(NN) hdfs dfs -mkdir -p /data
	$(NN) hdfs dfs -chmod 777 /data
	for f in yellow_tripdata_2024-01.parquet taxi_zone_lookup.csv; do \
	  $(NN) hdfs dfs -put -f - /data/$$f < data/$$f; done
	$(NN) hdfs dfs -ls /data
