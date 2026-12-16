#!/usr/bin/env python3
# TP07 - Task 3 - generic "sum per key" reducer
# Used for Objective A (department counts), Objective B (event-type counts)
# and as the combiner in Task 4 / Experiment B.
# Input  (stdin) : "key<TAB>number" lines, SORTED by key
# Output (stdout): "key<TAB>total"
import sys

current_key = None
total = 0

for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue
    key, value = line.split("\t", 1)
    value = int(value)

    if key == current_key:
        total += value
    else:
        if current_key is not None:
            print(f"{current_key}\t{total}")
        current_key = key
        total = value

if current_key is not None:
    print(f"{current_key}\t{total}")
