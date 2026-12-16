#!/usr/bin/env python3
# TP07 - Task 3 - Objective C - check-ins strictly after 08:15:00 UTC (mapper)
# Output (stdout): "student_id<TAB>department<TAB>event_time" for each late check-in
# (The PDF asks for "a separate mapper" without naming it; the file name is our choice.)
import sys
import csv
from datetime import datetime, time

reader = csv.reader(sys.stdin)
for row in reader:
    if not row or row[0] == "event_id" or len(row) != 5:
        continue

    event_id, student_id, event_type, department, event_time = row
    if event_type.strip() != "check-in":
        continue

    # Input timestamps are UTC and end with Z.
    ts = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
    if ts.time().replace(tzinfo=None) > time(8, 15):
        print(f"{student_id}\t{department}\t{event_time}")
