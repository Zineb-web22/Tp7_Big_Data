#!/usr/bin/env python3
# OPTIONAL (Section 13, Further Investigation): campus_mapper.py with Hadoop counters.
# Same output as campus_mapper.py, but malformed rows are COUNTED instead of
# silently skipped. Hadoop Streaming reads counter updates from STDERR lines of
# the form:  reporter:counter:<group>,<counter>,<amount>
# The totals appear in the job counters (terminal output / YARN job history).
import sys
import csv


def count(name, amount=1):
    sys.stderr.write(f"reporter:counter:TP07,{name},{amount}\n")


reader = csv.reader(sys.stdin)
for row in reader:
    if not row:
        count("EMPTY_LINES")
        continue
    if row[0] == "event_id":
        count("HEADER_LINES")
        continue
    if len(row) != 5:
        count("MALFORMED_ROWS")
        continue

    event_id, student_id, event_type, department, event_time = row
    if event_type.strip() == "check-in":
        count("CHECKIN_ROWS")
        print(f"{department.strip()}\t1")
    else:
        count("OTHER_EVENT_ROWS")
