#!/usr/bin/env python3
# TP07 - Task 2 - WordCount mapper (Hadoop Streaming)
# Input  (stdin) : raw text lines
# Output (stdout): "word<TAB>1" for every word found
import sys
import re

for line in sys.stdin:
    # Normalize to lowercase and extract word tokens.
    for word in re.findall(r"[A-Za-z0-9']+", line.lower()):
        print(f"{word}\t1")
