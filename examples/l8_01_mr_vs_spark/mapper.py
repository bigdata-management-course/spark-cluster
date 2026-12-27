#!/usr/bin/env python3
"""Hadoop Streaming mapper: PULocationID<TAB>fare<TAB>1 from the taxi CSV.
Run: via run-mr.sh. Optional argv[1] = fare-per-mile threshold (repeated-pass job).
Output: key<TAB>fare<TAB>1 on stdout."""
import sys

threshold = float(sys.argv[1]) if len(sys.argv) > 1 else None
for line in sys.stdin:
    f = line.rstrip("\n").split(",")
    try:
        zone, fare, dist = int(f[5]), float(f[7]), float(f[4])
    except (ValueError, IndexError):
        continue
    if threshold is not None and not (dist > 0 and fare / dist > threshold):
        continue
    print(f"{zone}\t{fare}\t1")
