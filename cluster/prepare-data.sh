#!/usr/bin/env bash
# Fetches the taxi data into ./data (gitignored). Safe to re-run.
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p data
base=https://d37ci6vzurychx.cloudfront.net
fetch() {
    [ -s "data/$2" ] || curl -fSL -A curl -o "data/$2" "$base/$1/$2"
}
fetch trip-data yellow_tripdata_2024-01.parquet
fetch misc taxi_zone_lookup.csv
wc -c data/yellow_tripdata_2024-01.parquet data/taxi_zone_lookup.csv
