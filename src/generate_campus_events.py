#!/usr/bin/env python3
# TP07 - Task 4 - Experiment D - generate a larger synthetic campus_events CSV.
# All records are synthetic. Same schema as data/campus_events.csv.
#
# Usage:
#   python3 src/generate_campus_events.py --rows 10000 --seed 42 \
#       --out data/campus_events_large.csv
#
# The fixed --seed makes the file reproducible: the same command always
# produces the same file, so your counts can be checked by anyone.
import argparse
import csv
import random
from datetime import datetime, timedelta, timezone

DEPARTMENTS = ["Computer Science", "Mathematics", "Physics", "Chemistry", "Biology"]
EVENT_TYPES = ["check-in", "open-course", "library-entry"]
EVENT_WEIGHTS = [0.70, 0.20, 0.10]  # most events are check-ins


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic campus events")
    parser.add_argument("--rows", type=int, default=10000, help="number of data rows (header excluded)")
    parser.add_argument("--seed", type=int, default=42, help="random seed for reproducibility")
    parser.add_argument("--out", default="data/campus_events_large.csv", help="output CSV path")
    args = parser.parse_args()

    rng = random.Random(args.seed)
    day_start = datetime(2026, 11, 10, 7, 30, tzinfo=timezone.utc)

    with open(args.out, "w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["event_id", "student_id", "event_type", "department", "event_time"])
        for event_id in range(1, args.rows + 1):
            student_id = f"S{rng.randint(100, 999)}"
            event_type = rng.choices(EVENT_TYPES, weights=EVENT_WEIGHTS)[0]
            department = rng.choice(DEPARTMENTS)
            # random time between 07:30 and 10:30 UTC, whole minutes
            ts = day_start + timedelta(minutes=rng.randint(0, 180))
            writer.writerow([event_id, student_id, event_type, department,
                             ts.strftime("%Y-%m-%dT%H:%M:%SZ")])

    print(f"Wrote {args.rows} data rows (+1 header) to {args.out}")


if __name__ == "__main__":
    main()
