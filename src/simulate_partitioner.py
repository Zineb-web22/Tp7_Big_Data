#!/usr/bin/env python3
# Helper (not a Hadoop job): predicts which reducer receives each key when
# Hadoop's default HashPartitioner is used with N reducers.
#
# In Hadoop Streaming the keys are Text objects. Text.hashCode() is
#   h = 1; for each byte b: h = 31*h + b   (32-bit signed Java int)
# and HashPartitioner returns (h & Integer.MAX_VALUE) % N.
#
# Usage: <mapper output> | python3 src/simulate_partitioner.py 2
# Output: "reducer_index<TAB>key<TAB>value" lines
import sys


def java_text_hash(key: str) -> int:
    h = 1
    for b in key.encode("utf-8"):
        if b > 127:          # Java bytes are signed
            b -= 256
        h = (31 * h + b) & 0xFFFFFFFF
    return h - (1 << 32) if h >= (1 << 31) else h


def partition(key: str, n: int) -> int:
    return (java_text_hash(key) & 0x7FFFFFFF) % n


n = int(sys.argv[1]) if len(sys.argv) > 1 else 2
for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue
    key = line.split("\t", 1)[0]
    print(f"{partition(key, n)}\t{line}")
