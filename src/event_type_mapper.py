#!/usr/bin/env python3
# TP07 - Task 3 - Objective B - count ALL events by event type (mapper)
# Same as campus_mapper.py, but the check-in filter is replaced as the PDF asks:
# emit event_type as the key for every valid data row.
# (The PDF says "modify the mapper"; it is kept as a separate file here so that
#  Objective A and Objective B can both be re-run. The file name is our choice.)
# Reducer: reuse campus_reducer.py
import sys
import csv

reader = csv.reader(sys.stdin)
for row in reader:
    if not row or row[0] == "event_id":
        continue
    if len(row) != 5:
        continue

    event_id, student_id, event_type, department, event_time = row
    if event_type.strip():
        print(f"{event_type.strip()}\t1")
