# TP07 — Technical Report: Data Processing with Apache Hadoop MapReduce

**Student:** Zineb Ben Naceur — **Group:** 2 — **Date:** 08/12/2026
**Environment:** Hadoop 3.4.3 (pseudo-distributed, single node), Ubuntu on WSL2 (Windows), OpenJDK 11.0.33, Python 3.14.4, HDFS block size 128 MB (default), replication 1

> All values below come from my own Hadoop runs (`bash run_all.sh`, counters and `time` output saved in `output/run-logs/`). The logic was first checked locally with `bash src/local_test.sh`, and Hadoop gave the same results.

---

## 1. Results summary

| Job | Result |
|---|---|
| WordCount | 21 distinct words; `data 4`, `hadoop 2`, `mapreduce 2`, `in 2`, all others 1 (`hdfs` in lowercase) |
| A — check-ins by department | Computer Science 3, Mathematics 3, Physics 3 |
| B — events by type | check-in 9, open-course 2, library-entry 1 |
| C — check-ins after 08:15 UTC | S204 08:20, S411 08:22, S204 08:30, S204 08:40 |

## 2. Results table (optimization experiments)

| Run | Input size | Mapper count | Reducer count | Runtime | Observations |
|---|---|---|---|---|---|
| WordCount | 5 lines / 185 B | 2 | 1 | 47.1 s | Map output 27 → Reduce input 27; 21 distinct words |
| A — check-ins by department (default) | 13 lines / 668 B | 2 | 1 | 45.4 s | Map output 9 → Reduce input 9; CS 3, Math 3, Physics 3 |
| B — events by type | 13 lines / 668 B | 2 | 1 | 48.1 s | Map output 12 (every data row) → check-in 9, open-course 2, library-entry 1 |
| C — late check-ins (identity reducer) | 13 lines / 668 B | 2 | 1 | 48.8 s | Map output 4 → 4 records, sorted by student_id |
| Exp. A — 2 reducers | 13 lines / 668 B | 2 | 2 | 50.3 s | 2 part files: part-00000 = Computer Science 3 + Physics 3 (29 B), part-00001 = Mathematics 3 (14 B), as predicted by the HashPartitioner formula; same totals; slowest run (one more reduce container) |
| Exp. B — with combiner | 13 lines / 668 B | 2 | 1 | 44.4 s | Map output 9 → Combine output 6 → Reduce input 6 (9 without combiner) |
| Exp. C — map-only | 13 lines / 668 B | 2 | 0 | 32.2 s | Fastest run: no shuffle, no reducer; 4 records in input order |
| Exp. D — 10,000 rows | 10,001 lines / ~509 KB | 2 | 1 | 40.5 s | Map output 6,956 → Reduce input 6,956; Bio 1337, Chem 1463, CS 1425, Math 1403, Physics 1328 |

Runtime = `real` from `time hadoop jar …`; task counts = counters *Launched map tasks* / *Launched reduce tasks*. Each value comes from a single run.

**Observations.**
- **2 mappers everywhere, even for a 185-byte file.** Hadoop Streaming uses the old `mapred` API, where the split size is `max(minSize, min(totalSize / mapreduce.job.maps, blockSize))` and `mapreduce.job.maps` defaults to 2. Every input here is far below one 128 MB block, so each one is cut into 2 splits.
- **Runtime does not follow input size.** 10,000 rows (40.5 s) ran faster than 12 rows (45.4 s). With inputs this small, almost all the time is container/JVM start-up and scheduling, and the variation between runs is larger than the work itself. One run per configuration is not enough to claim any speed-up; that would need larger inputs (many blocks), repeated runs and a real cluster.
- **Combine output = 6, not 3.** The combiner runs separately in each of the 2 map tasks, so each one emits up to one partial sum per department (2 × 3 = 6). Shuffled records still drop from 9 to 6, and the reducer's final totals are unchanged.
- **Map-only is the clear exception (32.2 s, about 12–16 s less than the others):** with zero reducers there is no shuffle, sort or reduce container at all.

---

## 3. Answers to the report questions

### Q1. HDFS vs. YARN vs. MapReduce

- **HDFS** (Hadoop Distributed File System) **stores the data**. Files are cut into blocks (128 MB by default in Hadoop 3) that are replicated on DataNodes; the NameNode keeps the metadata (namespace, which block is on which DataNode).
- **YARN** (Yet Another Resource Negotiator) **schedules resources**. The ResourceManager allocates containers (CPU/memory) across the cluster; a NodeManager on each worker launches and monitors containers; each job gets an ApplicationMaster that requests containers for its tasks.
- **MapReduce** **executes the computation**. It is the programming model and engine that runs map tasks and reduce tasks inside YARN containers, reading input from HDFS and writing output back to HDFS.

In one sentence: HDFS = where the data lives, YARN = who gets which resources, MapReduce = what computation is run.

### Q2. Complete data flow from an HDFS input file to the final output

1. The input file is stored in HDFS as blocks.
2. On job submission, the InputFormat (TextInputFormat here) computes **input splits** (normally one per block).
3. YARN starts an ApplicationMaster, which asks for one container per **map task** (one map task per split), preferably on a node holding that block (**data locality**).
4. The RecordReader turns the split into records: (byte offset, line). Hadoop Streaming writes each line to the Python mapper's **stdin**.
5. The mapper writes intermediate `key<TAB>value` lines to **stdout**.
6. Map output is buffered, **partitioned** (which reducer gets each key), **sorted by key** inside each partition, optionally **combined**, and spilled to the local disk of the map node (not HDFS).
7. **Shuffle**: each reducer fetches its partition from every map task over the network, then **merge-sorts** them so that equal keys are adjacent.
8. The Python reducer reads the sorted lines on stdin, aggregates consecutive lines with the same key, and writes results on stdout.
9. The OutputFormat writes one file per reducer (`part-00000`, …) into the HDFS output directory, plus a `_SUCCESS` marker when the job succeeds.

### Q3. Mapper input types and WordCount intermediate pairs

- With TextInputFormat, the Java-level input pair is **(LongWritable byte offset, Text line)**. In Hadoop Streaming, only the **value — the line of text —** is passed to the Python mapper on stdin, as a string; the byte-offset key is not given to the script.
- The WordCount mapper emits **(word, 1)** for each token, as the text line `word\t1`. Key = the lowercase word (string), value = the integer 1. Example: the line `Hadoop stores data in HDFS` gives `(hadoop,1) (stores,1) (data,1) (in,1) (hdfs,1)`.

### Q4. Shuffle and Sort — why all values for one key must reach the same reducer

Shuffle and Sort is the phase between map and reduce: map outputs are partitioned by key, transferred over the network to the reducers, and merge-sorted so that all records with the same key arrive **consecutively**. Our reducers only compare the current key with the previous key; they keep one running total and never see the whole dataset. If values for `Mathematics` were split between two reducers, each would output its own partial total (e.g. 2 and 1), and the final output would contain two contradictory lines instead of `Mathematics 3`. A correct aggregation per key therefore requires every value of that key to be in exactly one reducer, and sorted.

### Q5. Role of the partitioner; what goes wrong if one key goes to several reducers

The partitioner decides, for each intermediate key, **which reducer** (which partition) receives it. The default HashPartitioner computes `(hash(key) & Integer.MAX_VALUE) % numReducers`, so the same key always lands on the same reducer and keys are spread roughly evenly. If a custom partitioner sent one key to several reducers (e.g. randomly or round-robin), the key's values would be split, each reducer would produce a **partial result**, and the output would contain duplicate keys with wrong counts. A partitioner that sends too many keys to one reducer causes **skew** (one slow reducer delays the whole job).

### Q6. Why a combiner reduces network traffic; when it is safe

A combiner is a "mini-reducer" run on the map side on each map task's local output, before the shuffle. For Objective A, the single map task emits 9 `(department, 1)` records; a combiner turns them into 3 records `(department, partial_sum)`, so 3 records instead of 9 cross the network (larger gain with large inputs).
It is safe only when the operation is **associative** `(a+b)+c = a+(b+c)` and **commutative** `a+b = b+a`, and when the combiner's output has the same key/value format as its input, because Hadoop may run it **zero, one, or several times**. Sum, count, max, min are safe. An average is not: avg(avg(1,2), avg(3)) = 2.25 ≠ avg(1,2,3) = 2. For an average, emit `(sum, count)` pairs, combine them by summing both parts, and divide only in the reducer.

### Q7. One reducer vs. two reducers vs. map-only (observations)

| | One reducer | Two reducers | Map-only (`reduces=0`) |
|---|---|---|---|
| Output files | 1 (`part-00000`, 43 B) | 2 (`part-00000` 29 B: CS + Physics; `part-00001` 14 B: Mathematics) | 1 per map task |
| Grouping / sort | Yes, globally sorted | Yes, sorted inside each file | No shuffle, no sort, no grouping |
| Result | CS 3, Math 3, Physics 3 | Same totals, split across 2 files | Raw mapper records |
| Runtime (this lab) | 45.4 s | 50.3 s | 32.2 s |

Measured: two reducers were the slowest run (50.3 s against 45.4 s), because an extra container must start while the data is tiny. The map-only job was the fastest (32.2 s), because it skips the shuffle, the sort and the reduce phase entirely. A map-only job is the right choice when each record is processed independently (filtering, like late check-ins) and no aggregation is needed; it skips the whole shuffle.

### Q8. Why Hadoop rejects an existing output directory

To protect results and keep the job deterministic. The output check is done at submission (FileOutputFormat raises `FileAlreadyExistsException`) so that a job cannot silently overwrite or mix its `part-*` files with those of a previous run, which would give wrong, half-old results. Re-running requires deleting only that directory (`hdfs dfs -rm -r …`) or choosing a new output path.

### Q9. Input splits vs. mapper tasks; is one mapper created per file?

There is **one map task per input split**. A split is a logical chunk of the input, by default the size of an HDFS block (`split size = max(minSize, min(maxSize, blockSize))`). So:
- with the new API, a file smaller than one block gives 1 split. But Hadoop Streaming uses the old `mapred` API, where `mapreduce.job.maps` (default 2) is a hint: split size = `max(minSize, min(totalSize / 2, blockSize))`. **Measured in this lab: every job launched 2 map tasks**, even for the 185-byte wordcount.txt and the ~509 KB 10,000-row CSV;
- a 1 GB file with 128 MB blocks → about **8 mappers**;
- many small files → at least one mapper **per file** (splits do not cross files with TextInputFormat), which is inefficient (the "small files problem").

So it is not "one mapper per file": a large file gives several mappers, and the count can also be changed with `mapreduce.input.fileinputformat.split.maxsize/minsize`. Non-splittable compressed files (e.g. gzip) give one mapper for the whole file.

### Q10. TP06 Spark Structured Streaming vs. TP07 Hadoop MapReduce

| Aspect | TP06 — Spark Structured Streaming | TP07 — Hadoop MapReduce |
|---|---|---|
| Processing model | Continuous / micro-batch over unbounded data; DataFrame transformations and windows | Batch over a fixed, bounded dataset; map → shuffle/sort → reduce on key-value pairs |
| Input source | Events arriving through Kafka | Files already stored in HDFS |
| Latency | Seconds or less (near real time) | Minutes to hours; the result exists only when the whole job ends |
| State | Keeps state between micro-batches (window aggregations), recovered with checkpointing | Stateless between jobs; fault tolerance by re-executing failed tasks; intermediate data on local disk |
| Use cases | Live dashboards, alerts, monitoring | Large historical analysis, ETL, nightly reports |

### Q11. Choice of solution

- **(a) Continuous campus alerts** (e.g. a late check-in alert while the class starts): **Spark Structured Streaming (TP06)**. Alerts must be produced seconds after the event; MapReduce only answers after a whole batch job is submitted and finished, which is too late.
- **(b) Nightly analysis of a very large historical dataset**: **Hadoop MapReduce (TP07)** is suitable: the data is already at rest in HDFS, latency of minutes or hours is acceptable, it scales on commodity disks, and failed tasks are simply re-run. (Spark batch would also be a valid, often faster, choice; but between the two workflows of TP06 and TP07, the batch MapReduce workflow fits this need.)

### Q12. Problems encountered (evidence → diagnosis → solution)

**Problem 1 — Expected value for Objective A did not match the data.**
- *Evidence:* the TP sheet gives Mathematics = 2, but both the local simulation and the job output give `Mathematics 3`.
- *Diagnosis:* I filtered the CSV by hand: rows 2, 6 and 12 are Mathematics check-ins (all by S204). Cross-check: Objective B gives `check-in 9`, and 3 + 3 + 3 = 9, while 3 + 2 + 3 = 8 would contradict it. The value counts records, not unique students (unique students would give 1).
- *Solution:* kept the mapper unchanged and reported Mathematics = 3, with the justification.

**Problem 2 — WordCount expected list did not match.**
- *Evidence:* the sheet lists `in 1` and `HDFS 1`; the output has `in 2` and `hdfs 1`.
- *Diagnosis:* "in" appears in line 2 ("data in parallel") and line 3 ("data in HDFS"). The mapper calls `line.lower()`, so `HDFS` becomes the key `hdfs`.
- *Solution:* the code is correct; documented the expected values (21 distinct words, 27 tokens in total).

**Problem 3 — Streaming job failed on a project path containing a space.**
- *Evidence:* `IllegalArgumentException: Error parsing files argument` caused by `URISyntaxException: Illegal character in path at index 15: file:/mnt/d/Big Data/Tp7/...`; HDFS commands of Task 1 had worked, only `hadoop jar` failed.
- *Diagnosis:* `-files` converts every local path into a URI, and the space in "Big Data" is not a legal URI character (index 15 is exactly that space).
- *Solution:* copied the project to `/home/lapta/tp07-hadoop-mapreduce` (no spaces) and re-ran; all jobs succeeded.

**Problem 4 — environment: no Hadoop on Windows, then the C: drive filled up.**
- *Evidence:* `hdfs` not recognized in PowerShell; later `Cannot write to 'hadoop-...tar.gz' (Input/output error)` inside Ubuntu, and `Get-PSDrive C` showed 1.10 GB free.
- *Diagnosis:* Hadoop was not installed; the WSL2 Ubuntu virtual disk lives on C: and could not grow.
- *Solution:* installed Hadoop 3.4.3 in pseudo-distributed mode in Ubuntu (WSL2), and moved the Ubuntu disk to D: with `wsl --manage Ubuntu --move D:\WSL\Ubuntu`.

---

## 4. Conclusion

The same aggregation logic (emit a key and 1, then sum per key) answers WordCount, department counts and event-type counts; only the mapper's choice of key changes. The experiments show that reducers change how the output is partitioned but not the totals, that a combiner reduces shuffled records for associative and commutative operations, and that a map-only job skips the shuffle entirely when no grouping is needed. On small inputs, task start-up overhead dominates, so performance conclusions need large inputs and repeated runs.
