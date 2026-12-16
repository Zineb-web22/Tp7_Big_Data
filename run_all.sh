#!/usr/bin/env bash
# TP07 - runs Task 1 to Task 5 on Hadoop, in the order of the TP sheet.
# It pauses after each step so you can take the required screenshot.
#
# Usage (from Ubuntu/WSL, HDFS and YARN already started):
#   cd "/mnt/d/Big Data/Tp7/tp07-hadoop-mapreduce"
#   bash run_all.sh
#
# Safe: it only creates/deletes paths under /user/$USER/tp07 in HDFS.
# It never formats anything.
set -eo pipefail
cd "$(dirname "$0")"

: "${HADOOP_HOME:?HADOOP_HOME is not set - run: source ~/.bashrc}"
STREAMING_JAR=${STREAMING_JAR:-$(find "$HADOOP_HOME" -name 'hadoop-streaming-*.jar' \
  ! -name '*sources*' ! -name '*tests*' | head -n 1)}
[ -f "$STREAMING_JAR" ] || { echo "Streaming JAR not found under $HADOOP_HOME"; exit 1; }

BASE=/user/$USER/tp07
LOG=output/run-logs
mkdir -p "$LOG" output

banner() { echo; echo "==================== $1 ===================="; }
pause()  { echo; read -r -p ">>> Screenshot: $1 - then press Enter to continue... " _; }

# run_job <output-name> <streaming options...>
# Deletes ONLY the previous output of this job, runs it with `time`, keeps the log.
run_job() {
  local name=$1; shift
  hdfs dfs -rm -r -f "$BASE/$name" >/dev/null 2>&1 || true
  echo "+ hadoop jar \$STREAMING_JAR $* -output $BASE/$name"
  ( time hadoop jar "$STREAMING_JAR" "$@" -output "$BASE/$name" ) 2>&1 | tee "$LOG/$name.log"
}

chmod +x src/*.py

banner "Environment"
hadoop version | head -n 1
java -version 2>&1 | head -n 1
python3 --version
echo "STREAMING_JAR=$STREAMING_JAR"
jps
yarn node -list 2>/dev/null

# ---------------------------------------------------------------- Task 1
banner "Task 1 - Explore HDFS"
hdfs dfs -mkdir -p "$BASE/input"
hdfs dfs -mkdir -p "$BASE/reference"
hdfs dfs -ls /user/$USER
hdfs dfs -df -h /
hdfs dfs -put -f data/wordcount.txt "$BASE/input/"
hdfs dfs -ls "$BASE/input"
hdfs dfs -cat "$BASE/input/wordcount.txt"
hdfs dfs -du -h "$BASE/input"
pause "01-hdfs-input.png (ls of input + cat of wordcount.txt)"

# ---------------------------------------------------------------- Task 2
banner "Task 2 - WordCount"
run_job wordcount-output \
  -files src/wc_mapper.py,src/wc_reducer.py \
  -mapper "python3 wc_mapper.py" \
  -reducer "python3 wc_reducer.py" \
  -input "$BASE/input/wordcount.txt"
hdfs dfs -ls "$BASE/wordcount-output"
hdfs dfs -cat "$BASE/wordcount-output/part-*"
rm -rf output/wordcount-output
hdfs dfs -get "$BASE/wordcount-output" ./output/wordcount-output
pause "02-wordcount-output.png"

# ---------------------------------------------------------------- Task 3
banner "Task 3 - upload campus_events.csv"
hdfs dfs -put -f data/campus_events.csv "$BASE/input/"
hdfs dfs -cat "$BASE/input/campus_events.csv"

banner "Task 3 - Objective A: check-ins by department"
run_job department-counts \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "$BASE/input/campus_events.csv"
hdfs dfs -cat "$BASE/department-counts/part-*"
pause "03-department-counts.png"

banner "Task 3 - Objective B: events by type"
run_job event-type-counts \
  -files src/event_type_mapper.py,src/campus_reducer.py \
  -mapper "python3 event_type_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "$BASE/input/campus_events.csv"
hdfs dfs -cat "$BASE/event-type-counts/part-*"
pause "04-event-type-counts.png"

banner "Task 3 - Objective C: check-ins after 08:15 UTC"
run_job late-checkins \
  -files src/late_checkin_mapper.py,src/identity_reducer.py \
  -mapper "python3 late_checkin_mapper.py" \
  -reducer "python3 identity_reducer.py" \
  -input "$BASE/input/campus_events.csv"
hdfs dfs -cat "$BASE/late-checkins/part-*"
pause "05-late-checkins.png"

# ---------------------------------------------------------------- Task 4
banner "Task 4 - Experiment A: two reducers"
run_job department-counts-r2 \
  -D mapreduce.job.reduces=2 \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "$BASE/input/campus_events.csv"
echo "--- 1 reducer:";  hdfs dfs -ls "$BASE/department-counts"
echo "--- 2 reducers:"; hdfs dfs -ls "$BASE/department-counts-r2"
for f in $(hdfs dfs -ls "$BASE/department-counts-r2" | awk '/part-/{print $NF}'); do
  echo "--- $f"; hdfs dfs -cat "$f"
done
pause "06-exp-a-two-reducers.png"

banner "Task 4 - Experiment B: combiner"
run_job department-counts-combiner \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -combiner "python3 campus_reducer.py" \
  -reducer "python3 campus_reducer.py" \
  -input "$BASE/input/campus_events.csv"
hdfs dfs -cat "$BASE/department-counts-combiner/part-*"
echo "--- Counters WITHOUT combiner:"
grep -E "Map output records|Combine (input|output) records|Reduce input records" "$LOG/department-counts.log" || true
echo "--- Counters WITH combiner:"
grep -E "Map output records|Combine (input|output) records|Reduce input records" "$LOG/department-counts-combiner.log" || true
pause "07-exp-b-combiner-counters.png"

banner "Task 4 - Experiment C: map-only"
run_job late-checkins-maponly \
  -D mapreduce.job.reduces=0 \
  -files src/late_checkin_mapper.py \
  -mapper "python3 late_checkin_mapper.py" \
  -input "$BASE/input/campus_events.csv"
hdfs dfs -ls "$BASE/late-checkins-maponly"
hdfs dfs -cat "$BASE/late-checkins-maponly/part-*"
pause "08-exp-c-map-only.png"

banner "Task 4 - Experiment D: 10,000 rows"
python3 src/generate_campus_events.py --rows 10000 --seed 42 --out data/campus_events_large.csv
ls -lh data/campus_events_large.csv
hdfs dfs -mkdir -p "$BASE/large-input"
hdfs dfs -put -f data/campus_events_large.csv "$BASE/large-input/"
hdfs dfs -du -h "$BASE/large-input"
hdfs getconf -confKey dfs.blocksize
run_job department-counts-large \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input "$BASE/large-input/campus_events_large.csv"
hdfs dfs -cat "$BASE/department-counts-large/part-*"
grep -E "Launched (map|reduce) tasks|^real" "$LOG/department-counts-large.log" || true
pause "09-exp-d-large-input.png"

# ---------------------------------------------------------------- Task 5
banner "Task 5 - Monitoring"
yarn application -list -appStates ALL 2>/dev/null
APP_ID=$(yarn application -list -appStates ALL 2>/dev/null | awk '/^application_/{print $1}' | sort | tail -n 1)
echo "Last application: $APP_ID"
yarn application -status "$APP_ID" 2>/dev/null
hdfs dfs -ls "$BASE"
hdfs dfs -cat "$BASE/department-counts/part-*"
echo "Web UI: http://localhost:8088  (also NameNode UI: http://localhost:9870)"
pause "10-yarn-application-status.png"

# ---------------------------------------------------------------- Summary
banner "Summary for the report table"
{
  for f in "$LOG"/*.log; do
    echo "## $(basename "$f" .log)"
    grep -E "Launched (map|reduce) tasks|Map input records|Map output records|Combine (input|output) records|Reduce input records|^real" "$f" || true
  done
} | tee "$LOG/summary.txt"
echo
echo "Done. Counters and runtimes saved in $LOG/summary.txt - copy them into report.md."
