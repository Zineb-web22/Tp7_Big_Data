#!/usr/bin/env bash
# Local test of every TP07 job WITHOUT Hadoop.
# Simulates:  input | mapper | sort (Shuffle and Sort) | reducer
# Hadoop sorts Text keys byte by byte, so we use LC_ALL=C sort to match.
#
# Run from the project root:   bash src/local_test.sh
# Results are written to output/local-simulation/.
# These are LOCAL SIMULATION results, not Hadoop results: they check the logic
# of the scripts before you submit them to the cluster.
set -euo pipefail
cd "$(dirname "$0")/.."

OUT=output/local-simulation
mkdir -p "$OUT"
export LC_ALL=C

echo "== Task 2: WordCount =="
cat data/wordcount.txt | python3 src/wc_mapper.py | sort | python3 src/wc_reducer.py \
  | tee "$OUT/wordcount.txt"

echo; echo "== Task 3 / Objective A: check-ins by department =="
cat data/campus_events.csv | python3 src/campus_mapper.py | sort | python3 src/campus_reducer.py \
  | tee "$OUT/department-counts.txt"

echo; echo "== Task 3 / Objective B: all events by event type =="
cat data/campus_events.csv | python3 src/event_type_mapper.py | sort | python3 src/campus_reducer.py \
  | tee "$OUT/event-type-counts.txt"

echo; echo "== Task 3 / Objective C: check-ins after 08:15 UTC (identity reducer) =="
cat data/campus_events.csv | python3 src/late_checkin_mapper.py | sort | python3 src/identity_reducer.py \
  | tee "$OUT/late-checkins.txt"

echo; echo "== Task 4 / Experiment A: two reducers (default HashPartitioner) =="
cat data/campus_events.csv | python3 src/campus_mapper.py | python3 src/simulate_partitioner.py 2 \
  > "$OUT/.partitioned.tmp"
for r in 0 1; do
  awk -F'\t' -v r="$r" '$1==r {print $2"\t"$3}' "$OUT/.partitioned.tmp" | sort | python3 src/campus_reducer.py \
    > "$OUT/department-counts-r2.part-0000$r.txt"
  echo "--- reducer $r -> part-0000$r"; cat "$OUT/department-counts-r2.part-0000$r.txt"
done
rm -f "$OUT/.partitioned.tmp"

echo; echo "== Task 4 / Experiment B: combiner (one map task) =="
MAP_OUT=$(cat data/campus_events.csv | python3 src/campus_mapper.py | wc -l)
COMB_OUT=$(cat data/campus_events.csv | python3 src/campus_mapper.py | sort | python3 src/campus_reducer.py | wc -l)
echo "Map output records (= combine input) : $MAP_OUT"
echo "Combine output records (= reduce input): $COMB_OUT"
cat data/campus_events.csv | python3 src/campus_mapper.py | sort | python3 src/campus_reducer.py \
  | sort | python3 src/campus_reducer.py | tee "$OUT/department-counts-combiner.txt"

echo; echo "== Task 4 / Experiment C: map-only (no sort, no reducer) =="
cat data/campus_events.csv | python3 src/late_checkin_mapper.py | tee "$OUT/late-checkins-maponly.txt"

if [ -f data/campus_events_large.csv ]; then
  echo; echo "== Task 4 / Experiment D: large input =="
  echo "Data rows: $(($(wc -l < data/campus_events_large.csv) - 1))"
  cat data/campus_events_large.csv | python3 src/campus_mapper.py | sort | python3 src/campus_reducer.py \
    | tee "$OUT/department-counts-large.txt"
fi
