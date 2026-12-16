#!/usr/bin/env python3
# TP07 - Task 2 - WordCount reducer (Hadoop Streaming)
# Input  (stdin) : "word<TAB>count" lines, already SORTED by word (Shuffle and Sort)
# Output (stdout): "word<TAB>total" once per distinct word
import sys

current_word = None
current_count = 0

for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue

    word, value = line.split("\t", 1)
    count = int(value)

    if current_word == word:
        current_count += count
    else:
        if current_word is not None:
            print(f"{current_word}\t{current_count}")
        current_word = word
        current_count = count

if current_word is not None:
    print(f"{current_word}\t{current_count}")
