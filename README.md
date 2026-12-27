# Spark cluster for Lectures 7 and 8

A small Apache Spark 4.1 cluster in Docker, with every example from Lectures 7 and 8.
It joins the network of the Hadoop lab from
[hadoop-cluster](https://github.com/bigdata-management-course/hadoop-cluster), so Spark and
MapReduce read the same HDFS.

```
  Spark (this repo)                          Hadoop lab (hadoop-cluster)
  spark-master      :8080   schedules apps   namenode         :9870  HDFS at namenode:8020
  spark-worker-1/2  :8081/2 2 cores, 1 GB    datanode1/2             block replicas
  jupyter           :8888   your driver      resourcemanager  :8088  only for the MapReduce demo
  spark-history     :18080  finished apps
```

```
cluster/    docker-compose.yml, Spark config, Makefile, data download
examples/   one runnable file per lecture example, plus the walkthrough notebook
```

## 0. Prerequisites

- Everything from the hadoop-cluster [INSTALL.md](https://github.com/bigdata-management-course/hadoop-cluster/blob/main/INSTALL.md):
  Docker with Compose v2, `make`, `bash`, `curl`. On Windows, work inside WSL2.
- Give Docker **at least 6 GB of memory** (Docker Desktop > Settings > Resources).
  The Spark containers may use up to about 5.5 GB, the Hadoop lab about 5.5 GB: both at full
  load do not fit on an 8 GB laptop. Run the MapReduce demo first, then `make stop-mr` (below).
- hadoop-cluster cloned **next to** this repo, and started:

```sh
git clone https://github.com/bigdata-management-course/hadoop-cluster.git
git clone https://github.com/bigdata-management-course/spark-cluster.git
cd hadoop-cluster && make up && cd ..
```

The first `make up` here pulls the Spark image and builds the Jupyter image, so do it on good Wi-Fi.

## 1. Start the cluster

```sh
cd spark-cluster/cluster
./prepare-data.sh   # NYC taxi trips, January 2024 (50 MB Parquet) + zone CSV into cluster/data
make up             # build the Jupyter image, start 5 containers, wait until healthy
make hdfs-data      # copy cluster/data into HDFS /data
make smoke          # prints executors=2 rows=1000
```

`make up` stops with `start the Hadoop lab first` if hadoop-cluster is not running.
`make hdfs-data` is needed again after every `make down` in hadoop-cluster, because that wipes HDFS.

Other targets: `make shell` (bash in the Jupyter container), `make stop-mr` (stops YARN and the
MapReduce history server, frees about 3.8 GB once the MapReduce demo is done), `make down`.

## 2. Web UIs (this machine only)

| Port | What |
|---|---|
| http://localhost:8888 | JupyterLab (no password: it listens on localhost only) |
| http://localhost:8080 | Spark master: workers, running and finished applications |
| http://localhost:8081, :8082 | the two workers |
| http://localhost:4040 | application UI: jobs, stages, storage (only while a Spark session is alive) |
| http://localhost:18080 | History Server: UIs of finished applications |
| http://localhost:9870, :8088 | HDFS and YARN, from hadoop-cluster |

## 3. Run the examples

**Notebook.** Open http://localhost:8888, then `examples/l8_walkthrough.ipynb`, and run the cells
top to bottom. It follows the Lecture 8 slides step by step. Only one Spark session can hold the
cores at a time: run the notebook's last cell (`spark.stop()`) before you run a script.

**Scripts.** Every `.py` file runs with `spark-submit`, in cluster mode or in local mode (one JVM,
no workers). Both run inside the Jupyter container, so you need no Java or Spark on your machine.
From `examples/`:

```sh
DC="docker compose -p bd-spark -f ../cluster/docker-compose.yml"
# cluster mode: reads hdfs://namenode:8020/data
$DC exec -T -e SPARK_MASTER=spark://spark-master:7077 -e DATA_DIR=hdfs://namenode:8020/data \
    jupyter spark-submit /work/examples/l7_03_lazy_dag.py
# local mode, same code: reads cluster/data, mounted at /data
$DC exec -T -e SPARK_MASTER='local[4]' -e DATA_DIR=file:///data \
    jupyter spark-submit /work/examples/l7_03_lazy_dag.py
```

In a JupyterLab terminal the same is `cd /work/examples && spark-submit l7_03_lazy_dag.py`
(cluster mode is the default there; prefix `SPARK_MASTER='local[4]' DATA_DIR=file:///data` for local mode).

To run every `l7_*` and `l8_02_*` example at once, from `examples/`:

```sh
make capture-local    # local mode, output in out-local/
make capture          # cluster mode, output in out-cluster/
make diff             # the two should print the same results (timings go to *.time)
```

**MapReduce against Spark (Lecture 8).** Needs YARN, so run it before `make stop-mr`. From `examples/`:

```sh
$DC exec -T jupyter spark-submit /work/examples/l8_00_prepare_csv.py   # taxi data as CSV in HDFS, once
./l8_01_mr_vs_spark/compare.sh             # same job in Hadoop Streaming and Spark, three TIME lines
./l8_01_mr_vs_spark/run-mr.sh --passes 8   # eight MapReduce passes (the repeated-pass case)
```

The `l8_03_*` steps and the notebook also read that CSV, so run `l8_00_prepare_csv.py` once first.

| File | What it shows |
|---|---|
| `00_smoke.py` | the cluster works: executors and a count |
| `l7_01_actions.py` | actions that return to the driver vs those that write |
| `l7_02_transformations.py` | narrow vs wide lineage, groupByKey vs reduceByKey, join |
| `l7_03_lazy_dag.py` | nothing runs until an action; jobs, stages, tasks; recompute |
| `l7_04_dataframe_sql.py` | RDD, DataFrame and SQL give the same answer |
| `l7_05_cache_persist.py` | storage levels and what cache saves |
| `l7_06_broadcast_accumulator.py` | broadcast lookup; accumulator double counting in `map` |
| `l7_07_partitioning.py` | repartition vs coalesce, partition sizes, skew |
| `l7_08_catalyst_aqe.py` | Catalyst plan stages; AQE off vs on |
| `l7_09_iterative_whatif.py` | eight what-if passes: re-read vs cache once |
| `l7_10_stream_rate_microbatch.py` | output modes, watermark, restart from checkpoint |
| `l7_11_stream_file_source.py` | file stream, one file per micro-batch, `availableNow` |
| `l7_12_shell_vs_submit.sh` | `pyspark` shell vs `spark-submit`, key flags |
| `l8_00_prepare_csv.py` | Parquet to header-less CSV in HDFS for MapReduce |
| `l8_01_mr_vs_spark/` | same job in Hadoop Streaming and Spark, runtimes, diff |
| `l8_02_explain_join.py` | SortMergeJoin to BroadcastHashJoin, seen in the plan |
| `l8_02_cache.py` | `InMemoryRelation` in the plan after `cache()` |
| `l8_02_repartition.py` | `Exchange` vs `Coalesce`; shuffle partitions set the task count |
| `l8_03_00_cluster_check.sh` | what a healthy cluster looks like (containers, ports, workers, HDFS) |
| `l8_03_01` .. `l8_03_06` | walkthrough steps 1-6: read, RDD basics, DataFrame API, SQL, write/read, UDF (cluster only; `make capture-walkthrough` runs all six) |
| `l8_04_live_ui.sh` | Storage and Executors numbers from `:4040` while a session holds a cached table |
| `l8_04_two_sessions.sh` | `Initial job has not accepted any resources` when a session holds all cores |
| `l8_walkthrough.ipynb` | all of the walkthrough plus the `l8_02_*` tuning cells, as notebook cells |

## 4. Stop

```sh
make -C cluster down            # Spark containers; the Hadoop lab and HDFS stay up
make -C ../hadoop-cluster down  # Hadoop lab; this wipes HDFS
```

Run these from the `spark-cluster` folder. The History Server's event logs stay in the Docker volume
`l7-spark-events`; `docker volume rm l7-spark-events` deletes them.

## Troubleshooting

**`Initial job has not accepted any resources`**: another Spark session holds all four cores, usually
the notebook. Run its last cell, or *Kernel > Shut Down Kernel*, then try again.

**Containers exit with code 137, or the machine slows to a crawl**: Docker is out of memory. Run
`make stop-mr` after the MapReduce demo, raise Docker's memory, and check `docker stats`.

**Port already in use** (8080, 8888, 4040, ...): something else is listening, for example the
Lecture 9 Kafka lab, which also uses 8888 and 4040. Stop it first.

**`Path does not exist: hdfs://namenode:8020/data/...`**: HDFS was wiped by `make down` in hadoop-cluster.
Run `make hdfs-data` again (and `l8_00_prepare_csv.py` for the CSV).

**Windows line endings**: if a script fails with `bash\r` or `python3\r`, your checkout converted it to
CRLF. Clone inside WSL2, or run `dos2unix` on the `.sh` and `.py` files.
