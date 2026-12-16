#!/usr/bin/env python3
# TP07 - Task 3 - Objective A - count check-ins by department (mapper)
# Input  (stdin) : CSV lines event_id,student_id,event_type,department,event_time
# Output (stdout): "department<TAB>1" for every check-in record
import sys
import csv

reader = csv.reader(sys.stdin)
for row in reader:
    if not row or row[0] == "event_id":
        continue
    if len(row) != 5:
        continue

    event_id, student_id, event_type, department, event_time = row
    if event_type.strip() == "check-in":
        print(f"{department.strip()}\t1")
