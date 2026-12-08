# Hadoop MapReduce: Regional Store Analytics

A Java MapReduce job that aggregates store-visitor data by geographic region, using a **custom Writable**, a **Combiner** and a **custom Partitioner** so that each of the 4 reducers handles exactly one region.

**Output per region:** total visitors, number of stores, average daily visitors.

```
CSV ──► RegionMapper ──► RegionCombiner ──► RegionPartitioner ──► StoreReducer ──► part-r-0000[0-3]
        (region, StoreWritable)  (local sum)   (North→0 South→1 East→2 West→3)   (totals + average)
```

## My part (Member 5): Partitioner and Reducer

- **`RegionPartitioner`** routes each region to a fixed reducer. Unknown regions fall back to `hash % numReducers`, so the job never fails on unexpected data.
- **`StoreReducer`** sums visitors and store counts and computes the average, with a division-by-zero guard.
- Checked the partition routing and reducer totals against hand-calculated results on the sample dataset, with and without the combiner (`output_no_combiner/` vs `output_with_combiner/`).

## Build and run

```bash
mvn package                                   # builds target/regional-analytics.jar
hadoop jar target/regional-analytics.jar task12.Task12Driver input/stores_sample.csv output
hadoop jar target/regional-analytics.jar task12.Task12Driver input/stores_sample.csv output_nc --no-combiner
```

CI (GitHub Actions) compiles the job, runs it in Hadoop local mode on the sample data, and diffs the result against `results/output_with_combiner/`.

Environment: Hadoop 3.3.6 on Google Cloud Shell.

The team's original submission README follows below.

---

# Task 12: Region-Based Partitioning — Final Submission

## Project Overview

This MapReduce job processes store performance data and groups results by geographic region.
Each reducer handles exactly one region (North, South, East, West).

**Output per region:** Total Visitors, Number of Stores, Average Daily Visitors

---

## Team Contributions

| Member | Role | Files |
|--------|------|-------|
| Member 4 | Mapper, Combiner, Custom Writable | RegionMapper.java, RegionCombiner.java, StoreWritable.java |
| Member 5 | Reducer, Partitioner | StoreReducer.java, RegionPartitioner.java |
| Member 6 | Driver, README, Performance Report | Task12Driver.java, README.md |

---

## File Descriptions

### StoreWritable.java
Custom Hadoop Writable that bundles two fields:
- `totalVisitors` (long) — visitor count
- `storeCount` (int) — number of stores (1 from Mapper, accumulated by Combiner/Reducer)

Required because standard Hadoop types hold only one value. Serialization order in `write()` and `readFields()` must match exactly.

### RegionMapper.java
Reads each CSV line and emits: key = region (Text), value = StoreWritable(visitors, 1).
- Skips header row and blank lines
- Rejects lines with wrong field count
- Rejects empty region names or negative visitor counts
- All errors tracked via Hadoop counters

### RegionCombiner.java
Local pre-aggregator running on each node before shuffle. Sums `totalVisitors` and `storeCount`
per region per node — valid because SUM is associative and commutative.
Reduces shuffle volume significantly on large (1 GB+) datasets.

### RegionPartitioner.java
Routes each region key to a fixed reducer:
- North → Reducer 0
- South → Reducer 1
- East  → Reducer 2
- West  → Reducer 3
- Unknown → hash(region) % numReducers (graceful fallback)

### StoreReducer.java
Aggregates all StoreWritable values for a region and emits one output line:
`<region>  Total Visitors: X  Stores: Y  Avg Visitors: Z.ZZ`
Division-by-zero guard: avgVisitors defaults to 0 if storeCount is 0.

### Task12Driver.java
Main entry point. Configures and submits the Hadoop job:
- Sets Mapper, Combiner, Partitioner, Reducer
- Sets 4 reducers (one per region)
- Registers map output types (Text, StoreWritable) and final output types (Text, Text)
- Accepts input and output paths as command-line arguments

---

## Environment

- Hadoop 3.3.6 on Google Cloud Shell
- Java (OpenJDK, provided by Cloud Shell)
- Compatible with Cloudera Hadoop VM

---

## Setup & Build Instructions

### Step 1 — Start your VM / Cloud Shell and set up directories

```bash
# Create working directories on HDFS
hdfs dfs -mkdir -p /task12/input
hdfs dfs -mkdir -p /task12/output_with_combiner
hdfs dfs -mkdir -p /task12/output_no_combiner
```

### Step 2 — Upload input data to HDFS

```bash
hdfs dfs -put stores_sample.csv /task12/input/
# For the 1 GB dataset:
# hdfs dfs -put stores_large.csv /task12/input/
```

### Step 3 — Compile all Java source files

```bash
# From the directory containing all .java files:
mkdir -p classes

javac -classpath $(hadoop classpath) -d classes \
    StoreWritable.java \
    RegionMapper.java \
    RegionCombiner.java \
    RegionPartitioner.java \
    StoreReducer.java \
    Task12Driver.java
```

### Step 4 — Package into a JAR

```bash
jar -cvf task12.jar -C classes .
```

---

## Running the Job

### Run WITH Combiner (default — Task12Driver.java has combiner enabled)

```bash
hadoop jar task12.jar task12.Task12Driver \
    /task12/input \
    /task12/output_with_combiner
```

### Run WITHOUT Combiner

Comment out the combiner line in Task12Driver.java:
```java
// job.setCombinerClass(RegionCombiner.class);   // disabled for comparison
```
Recompile and repackage, then:

```bash
hadoop jar task12.jar task12.Task12Driver \
    /task12/input \
    /task12/output_no_combiner
```

### View output

```bash
# Each reducer writes its own part file (one per region)
hdfs dfs -cat /task12/output_with_combiner/part-r-00000   # North
hdfs dfs -cat /task12/output_with_combiner/part-r-00001   # South
hdfs dfs -cat /task12/output_with_combiner/part-r-00002   # East
hdfs dfs -cat /task12/output_with_combiner/part-r-00003   # West

# Or see all at once:
hdfs dfs -cat /task12/output_with_combiner/part-r-*
```

---

## Expected Output (sample data)

```
North   Total Visitors: 1680    Stores: 3    Avg Visitors: 560.00
South   Total Visitors: 850     Stores: 2    Avg Visitors: 425.00
East    Total Visitors: 1420    Stores: 2    Avg Visitors: 710.00
West    Total Visitors: 550     Stores: 1    Avg Visitors: 550.00
```

---

## Performance Comparison: Combiner ON vs OFF

### What to measure
After each run, Hadoop prints counters to the console. Look for these in the output:

```
Map-Reduce Framework
    Map output records=8
    Map output bytes=...
    Combine input records=...        ← only appears with combiner ON
    Combine output records=...       ← only appears with combiner ON
    Reduce input records=...
    Reduce input groups=4
    Reduce shuffle bytes=...
```

### Results on sample data (8 records, 4 regions)

Both runs executed successfully on the Cloudera QuickStart VM using `stores_sample.csv`.

| Metric | Without Combiner | With Combiner | Improvement |
|--------|-----------------|---------------|-------------|
| Map output records | 8 | 8 | — |
| Combine input records | 0 | 8 | — |
| Combine output records | 0 | 4 | — |
| Reduce input records | **8** | **4** | **50% fewer** |
| Reduce shuffle bytes | **181** | **102** | **43.6% less** |
| Map output materialized bytes | 181 | 102 | 43.6% less |
| Spilled Records | 16 | 8 | 50% fewer |
| Reduce output records | 4 | 4 | identical |

### Conclusion

With the combiner enabled, each mapper node pre-aggregates its local store records by region
before sending data over the network. In this run, 8 raw mapper output records were merged
into 4 combined records (one per region) — cutting shuffle bytes from 181 to 102 (43.6%
reduction) and halving the Reduce input records from 8 to 4.

On a 1 GB+ dataset with millions of store records, this same ratio translates to hundreds of
MB of saved network traffic per mapper node, significantly reducing job completion time.

The final output (`Reduce output records = 4`, one line per region) is **identical** in both
runs — the combiner improves performance only, not correctness. This is valid because the
SUM aggregation used here is both associative and commutative.

---

## Assumptions

- Input CSV has exactly 5 comma-separated fields per record
- First row is always a header (`store_id,...`) and is skipped
- Region names are case-insensitive (partitioner lowercases before comparing)
- Visitor counts are non-negative integers
- Exactly 4 known regions: North, South, East, West
- Unknown regions are distributed via hash (graceful fallback, not rejected)
- One reducer per region (4 total), configured in Task12Driver

## Known Edge Cases

- **Malformed lines** (wrong field count): skipped, counted via `ERRORS.MALFORMED_LINE` counter
- **Unparseable numbers** (e.g., "abc" in visitors column): skipped, counted via `ERRORS.UNPARSEABLE_NUMBER`
- **Negative visitor counts**: skipped, counted via `ERRORS.NEGATIVE_VISITORS`
- **Empty region name**: skipped, counted via `ERRORS.EMPTY_REGION`
- **Division by zero in Reducer**: guarded — avgVisitors defaults to 0.0 if storeCount is 0
- **Unknown regions**: routed to a reducer via hash, not dropped
