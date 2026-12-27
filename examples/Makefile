# Local mode also runs inside the Jupyter container, so the host needs no Java or Spark.
SHELL       := /bin/bash
.SHELLFLAGS := -eo pipefail -c

DC      := docker compose -p bd-spark -f ../cluster/docker-compose.yml
RUN     := $(DC) exec -T
EX      := $(sort $(wildcard l7_*.py l8_02_*.py))
CLUSTER := spark://spark-master:7077
HDFS    := hdfs://namenode:8020/data
# Plan ids, app ids and data locations differ between runs and modes; timings go to .time.
NORM    := sed -E 's/\#[0-9]+/\#N/g; s/(application|app)-[0-9_-]+//g; s/(Location: ).*/\1<path>/'

.PHONY: smoke capture capture-local diff capture-walkthrough

smoke:
	$(RUN) -e SPARK_MASTER=$(CLUSTER) -e DATA_DIR=$(HDFS) jupyter spark-submit /work/examples/00_smoke.py

# $(1) out dir, $(2) master, $(3) data dir
define CAPTURE
mkdir -p $(1); \
for f in $(EX); do \
  n=$${f%.py}; echo "== $$f"; \
  $(RUN) -e SPARK_MASTER='$(2)' -e DATA_DIR='$(3)' jupyter spark-submit /work/examples/$$f > $(1)/$$n.raw; \
  sed -n '/^TIME /!p' $(1)/$$n.raw | sed '/^{"ts": /d' | $(NORM) > $(1)/$$n.txt; \
  sed -n '/^TIME /p' $(1)/$$n.raw > $(1)/$$n.time; \
  rm $(1)/$$n.raw; \
done
endef

capture-local:
	$(call CAPTURE,out-local,local[4],file:///data)

capture:
	$(call CAPTURE,out-cluster,$(CLUSTER),$(HDFS))

diff:
	diff -r -x '*.time' out-local out-cluster

# Walkthrough steps (l8_03_*) run on the cluster only: they read the CSV that l8_00 puts in HDFS.
capture-walkthrough: EX := $(sort $(wildcard l8_03_*.py))
capture-walkthrough:
	$(call CAPTURE,out,$(CLUSTER),$(HDFS))
