#!/usr/bin/env python3
"""Hadoop Streaming reducer: average fare per key from key<TAB>fare<TAB>count lines.
Run: via run-mr.sh.
Output: key<TAB>average on stdout."""
import sys

key, total, n = None, 0.0, 0
for line in sys.stdin:
    k, fare, c = line.rstrip("\n").split("\t")
    if k != key:
        if key is not None:
            print(f"{key}\t{total / n}")
        key, total, n = k, 0.0, 0
    total += float(fare)
    n += int(c)
if key is not None:
    print(f"{key}\t{total / n}")
