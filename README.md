# TP07 — Practical Data Processing with Apache Hadoop MapReduce

Module: Big Data Analytics — Master 2 IA & Data Science — University of El Oued — 2026/2027

Two batch MapReduce applications built with **Hadoop Streaming + Python**:

1. **WordCount** — to learn the Map → Shuffle and Sort → Reduce model.
2. **Smart-campus event analytics** — check-ins by department, events by type, late check-ins (after 08:15 UTC), plus optimization experiments (reducers, combiner, map-only, larger input).

All data is synthetic. Nothing connects to a real attendance system.

---

## 1. Environment

| Item | Command used to check | Value on my machine |
|---|---|---|
| OS | `cat /etc/os-release` | Ubuntu on WSL2 (Windows) |
| Hadoop | `hadoop version` | 3.4.3 |
| Java | `java -version` | OpenJDK 11.0.33 |
| Python | `python3 --version` | 3.14.4 (3.8+ required) |
| Mode | pseudo-distributed / cluster | pseudo-distributed (single node) |
| Streaming JAR | `find "$HADOOP_HOME" -name 'hadoop-streaming*.jar'` | `/home/lapta/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.3.jar` |
| HDFS block size | `hdfs getconf -confKey dfs.blocksize` | 128 MB (default); replication 1 |

**Setup assumptions**

- Apache Hadoop 3.x is already installed (tested with Hadoop 3.4.3, pseudo-distributed, Ubuntu on WSL2, OpenJDK 11, Python 3.14) and configured; HDFS and YARN are running.
- `$HADOOP_HOME` points to the Hadoop installation (if it is empty, see §3).
- `python3` exists on every node that runs tasks (true by default in pseudo-distributed mode).
- All scripts use only the Python standard library (`sys`, `re`, `csv`, `datetime`, `random`, `argparse`).
- Commands are run from the project root `tp07-hadoop-mapreduce/`, located on a path **without spaces** (`-files` rejects paths such as `/mnt/d/Big Data/...`).

> ⚠️ Never run `hdfs namenode -format` on an existing environment (not to start, not to clean up). It can make all existing HDFS metadata inaccessible.

---

## 2. Project structure

```
tp07-hadoop-mapreduce/
├── data/
│   ├── campus_events.csv          # 12 records from the TP sheet
│   └── wordcount.txt              # 5 lines from the TP sheet
├── src/
│   ├── wc_mapper.py               # Task 2 mapper
│   ├── wc_reducer.py              # Task 2 reducer
│   ├── campus_mapper.py           # Task 3 Objective A mapper (check-ins by department)
│   ├── campus_reducer.py          # sum-per-key reducer (A, B, and combiner in Task 4)
│   ├── event_type_mapper.py       # Task 3 Objective B mapper (all events by type)
│   ├── late_checkin_mapper.py     # Task 3 Objective C mapper (check-ins after 08:15 UTC)
│   ├── identity_reducer.py        # Task 3 Objective C reducer
│   ├── generate_campus_events.py  # Task 4 Experiment D data generator
│   ├── campus_mapper_counters.py  # optional: Hadoop counters for malformed rows
│   ├── simulate_partitioner.py    # helper: predicts reducer for each key (local test only)
│   └── local_test.sh              # runs every job locally without Hadoop
├── output/
│   └── local-simulation/          # results of src/local_test.sh (NOT Hadoop results)
├── screenshots/                   # put your screenshots here (see §6)
├── run_all.sh                     # runs Task 1-5 on Hadoop, pauses for screenshots
├── README.md                      # how to run the project
├── report.md                      # technical report: results + 12 questions
└── TP07_Hadoop_MapReduce_Report.pdf  # short report with all screenshots
```

The TP sheet does not name the mappers for Objective B and Objective C. `event_type_mapper.py` and `late_checkin_mapper.py` are names chosen for this project.

---

## 3. Preparation

```bash
# 3.1 Check versions
hadoop version
java -version
python3 --version

# 3.2 Check that HDFS and YARN are up
jps                      # expect NameNode, DataNode, ResourceManager, NodeManager (pseudo-distributed)
hdfs dfs -ls /
yarn node -list          # expect at least one RUNNING NodeManager

# If they are not running, start them with your lab image's procedure, typically:
#   start-dfs.sh
#   start-yarn.sh
# (Do NOT format the NameNode.)

# 3.3 Locate the Streaming JAR
echo "$HADOOP_HOME"      # if empty: dirname "$(dirname "$(readlink -f "$(which hadoop)")")"
find "$HADOOP_HOME" -name 'hadoop-streaming*.jar'
export STREAMING_JAR=/path/to/hadoop-streaming-3.x.x.jar   # paste YOUR exact path

# 3.4 Make scripts executable
chmod +x src/*.py src/*.sh

# 3.5 (Recommended) test the logic locally first, without Hadoop
bash src/local_test.sh
```

---

## 4. Exact commands, in order

Shortcut: `bash run_all.sh` runs every command below in this order, pauses after each step for the screenshot, and saves counters and runtimes in `output/run-logs/summary.txt`.

### Task 1 — Explore HDFS

```bash
hdfs dfs -mkdir -p /user/$USER/tp07/input
hdfs dfs -mkdir -p /user/$USER/tp07/reference
hdfs dfs -ls /user/$USER
hdfs dfs -df -h /

hdfs dfs -put -f data/wordcount.txt /user/$USER/tp07/input/
hdfs dfs -ls /user/$USER/tp07/input
hdfs dfs -cat /user/$USER/tp07/input/wordcount.txt
hdfs dfs -du -h /user/$USER/tp07/input
```
📸 `screenshots/01-hdfs-input.png`

### Task 2 — WordCount with Hadoop Streaming

```bash
hadoop jar "$STREAMING_JAR" \
  -files src/wc_mapper.py,src/wc_reducer.py \
  -mapper "python3 wc_mapper.py" \
  -reducer "python3 wc_reducer.py" \
  -input /user/$USER/tp07/input/wordcount.txt \
  -output /user/$USER/tp07/wordcount-output

hdfs dfs -ls /user/$USER/tp07/wordcount-output
hdfs dfs -cat /user/$USER/tp07/wordcount-output/part-*
mkdir -p output
hdfs dfs -get /user/$USER/tp07/wordcount-output ./output/wordcount-output

# To re-run: delete ONLY the previous output directory, then submit again
# hdfs dfs -rm -r /user/$USER/tp07/wordcount-output
```
📸 `screenshots/02-wordcount-output.png`

### Task 3 — Campus event analytics

```bash
hdfs dfs -put -f data/campus_events.csv /user/$USER/tp07/input/
hdfs dfs -cat /user/$USER/tp07/input/campus_events.csv

# Objective A — check-ins by department
hadoop jar "$STREAMING_JAR" \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/department-counts
hdfs dfs -cat /user/$USER/tp07/department-counts/part-*

# Objective B — all events by event type
hadoop jar "$STREAMING_JAR" \
  -files src/event_type_mapper.py,src/campus_reducer.py \
  -mapper "python3 event_type_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/event-type-counts
hdfs dfs -cat /user/$USER/tp07/event-type-counts/part-*

# Objective C — check-ins strictly after 08:15:00 UTC
hadoop jar "$STREAMING_JAR" \
  -files src/late_checkin_mapper.py,src/identity_reducer.py \
  -mapper "python3 late_checkin_mapper.py" \
  -reducer "python3 identity_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/late-checkins
hdfs dfs -cat /user/$USER/tp07/late-checkins/part-*
```
📸 `screenshots/03-department-counts.png`, `screenshots/04-event-type-counts.png`, `screenshots/05-late-checkins.png`

### Task 4 — Shuffle, Sort, Combiner, Reducers

Generic options (`-D`, `-files`) must come **before** the streaming options (`-mapper`, `-reducer`, …).
Prefix each job with `time` to measure elapsed time, and keep the counters printed at the end of the job.

```bash
# Experiment A — two reducers (compare with department-counts from Task 3)
time hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.reduces=2 \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/department-counts-r2
hdfs dfs -ls /user/$USER/tp07/department-counts
hdfs dfs -ls /user/$USER/tp07/department-counts-r2
hdfs dfs -cat /user/$USER/tp07/department-counts-r2/part-*

# Experiment B — combiner
time hadoop jar "$STREAMING_JAR" \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -combiner "python3 campus_reducer.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/department-counts-combiner
# In the job counters, compare: Map output records, Combine input records,
# Combine output records, Reduce input records (with vs. without combiner).

# Experiment C — map-only job (no -reducer option)
time hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.reduces=0 \
  -files src/late_checkin_mapper.py \
  -mapper "python3 late_checkin_mapper.py" \
  -input /user/$USER/tp07/input/campus_events.csv \
  -output /user/$USER/tp07/late-checkins-maponly
hdfs dfs -ls /user/$USER/tp07/late-checkins-maponly
hdfs dfs -cat /user/$USER/tp07/late-checkins-maponly/part-*

# Experiment D — scale the input (>= 10,000 rows)
python3 src/generate_campus_events.py --rows 10000 --seed 42 --out data/campus_events_large.csv
ls -lh data/campus_events_large.csv
hdfs dfs -mkdir -p /user/$USER/tp07/large-input
hdfs dfs -put -f data/campus_events_large.csv /user/$USER/tp07/large-input/
hdfs dfs -du -h /user/$USER/tp07/large-input
hdfs fsck /user/$USER/tp07/large-input/campus_events_large.csv -files -blocks   # read-only: shows block count
time hadoop jar "$STREAMING_JAR" \
  -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" \
  -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/large-input/campus_events_large.csv \
  -output /user/$USER/tp07/department-counts-large
hdfs dfs -cat /user/$USER/tp07/department-counts-large/part-*
# Record "Launched map tasks" and "Launched reduce tasks" from the job counters.

# Optional: force smaller splits to see more mapper tasks on the same file (~520 KB / 128 KB ≈ 4 splits)
# time hadoop jar "$STREAMING_JAR" \
#   -D mapreduce.input.fileinputformat.split.maxsize=131072 \
#   -files src/campus_mapper.py,src/campus_reducer.py \
#   -mapper "python3 campus_mapper.py" -reducer "python3 campus_reducer.py" \
#   -input /user/$USER/tp07/large-input/campus_events_large.csv \
#   -output /user/$USER/tp07/department-counts-large-splits
```
📸 at least two of: `06-exp-a-two-reducers.png`, `07-exp-b-combiner-counters.png`, `08-exp-c-map-only.png`, `09-exp-d-large-input.png`

### Task 5 — Monitoring and troubleshooting

```bash
yarn application -list                       # running applications
yarn application -list -appStates ALL        # also finished/failed ones
yarn application -status APPLICATION_ID      # copy the id (application_XXXXXXXXXXXXX_NNNN) from the list
hdfs dfs -ls /user/$USER/tp07
hdfs dfs -cat /user/$USER/tp07/department-counts/part-*
```
ResourceManager web UI (if enabled): http://localhost:8088
📸 `screenshots/10-yarn-application-status.png`

| Symptom | Likely cause / fix |
|---|---|
| Output directory already exists | Remove only that output directory (`hdfs dfs -rm -r …`) or choose a new output path. |
| Streaming JAR not found | Locate the JAR that matches the installed Hadoop (`find "$HADOOP_HOME" -name 'hadoop-streaming*.jar'`). |
| Mapper script not found | Ship scripts with `-files` and call the localized file name (`python3 wc_mapper.py`, not `src/wc_mapper.py`). |
| Permission denied | Check HDFS owner/permissions (`hdfs dfs -ls`) and the user running the job. |
| No output records | Check header handling, CSV column count, `event_type` spelling, and the input path. |
| Python module/import error | Use only the standard library, or install the dependency on every worker. |
| Job stuck / no NodeManagers | `yarn node -list`, check resources, read the application diagnostics. |

### Cleanup (after saving all evidence)

```bash
hdfs dfs -rm -r /user/$USER/tp07
# Stop services only if you started them for this lab (e.g. stop-yarn.sh, stop-dfs.sh).
# Never use "hdfs namenode -format" as a cleanup command.
```

---

## 5. Expected results

These were first checked by **local simulation** (`bash src/local_test.sh`, i.e. `mapper | LC_ALL=C sort | reducer`), then **confirmed on Hadoop 3.4.3** with `bash run_all.sh` (see `screenshots/` and `report.md`).

| Job | Result | Note |
|---|---|---|
| WordCount | 21 distinct words, 27 tokens; `data 4`, `hadoop 2`, `mapreduce 2`, `in 2`, `hdfs 1`, all others 1 | The TP sheet lists `in 1` and `HDFS 1`; the data has "in" twice, and the mapper lowercases, so the key is `hdfs`. |
| Objective A | `Computer Science 3`, `Mathematics 3`, `Physics 3` | The TP sheet says Mathematics = 2. The data has 3 Mathematics check-in rows (event_id 2, 6, 12, all S204), and 3+3+3 = 9 matches Objective B's `check-in 9`. These are records, not unique students. |
| Objective B | `check-in 9`, `library-entry 1`, `open-course 2` | Matches the TP sheet. |
| Objective C | S204 08:20, S204 08:30, S204 08:40, S411 08:22 (4 rows) | S913 at 08:14 and anything at exactly 08:15:00 are not late. |
| Exp. A (2 reducers) | `Computer Science`, `Physics` → part-00000; `Mathematics` → part-00001 | Predicted from the HashPartitioner formula and confirmed on Hadoop. |
| Exp. B (combiner) | Measured on Hadoop: map output 9 → combine output 6 → reduce input 6 (2 map tasks, each combines its own part) | Final counts unchanged. |
| Exp. C (map-only) | Same 4 rows, in input order (no sort) | Output written directly by the map task. |
| Exp. D (10,000 rows, seed 42) | `Biology 1337`, `Chemistry 1463`, `Computer Science 1425`, `Mathematics 1403`, `Physics 1328` (6,956 check-ins) | Only valid if generated with `--rows 10000 --seed 42`. |

Hadoop Streaming usually names output files `part-00000`, `part-00001`, … (the TP sheet writes `part-r-xxxxx`, the Java API naming). Report whatever names your version actually produces.

---

## 6. Screenshots required (`screenshots/`)

| File | Content |
|---|---|
| `01-hdfs-input.png` | `hdfs dfs -ls` of the input directory + `hdfs dfs -cat` of wordcount.txt |
| `02-wordcount-output.png` | `hdfs dfs -cat …/wordcount-output/part-*` |
| `03-department-counts.png` | Objective A result |
| `04-event-type-counts.png` | Objective B result (recommended) |
| `05-late-checkins.png` | Objective C result |
| `06…09-exp-*.png` | at least two optimization experiments (with counters / part files) |
| `10-yarn-application-status.png` | `yarn application -status …` or the 8088 web UI |

---

## 7. What is not committed

See `.gitignore`: no `.venv`, Hadoop logs, temporary files, credentials, or large generated datasets (`data/campus_events_large.csv` is regenerated with the command above).
