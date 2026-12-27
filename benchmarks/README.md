# PySpark validation and split benchmark

Run one case per Python process so the cases do not share a Spark session,
cached data or JVM warm-up. The default case uses 100,000 generated rows,
five completeness rules, eight input partitions and two local worker threads.
No external data or service is needed.

## Run a case

From the repository root with Java 17 on the path, use a separate environment
for each Spark version. These versions match the PySpark CI lockfiles.

```sh
uv venv --python 3.11 .venv-35
uv pip install --python .venv-35/bin/python -e . pyspark==3.5.10
uv venv --python 3.13 .venv-4
uv pip install --python .venv-4/bin/python -e . pyspark==4.3.0

.venv-35/bin/python benchmarks/pyspark_split.py --output results/smoke-35
.venv-4/bin/python benchmarks/pyspark_split.py --output results/smoke-4
```

Choose a fresh output directory each time. For a full sweep, run sequentially
on an otherwise idle machine. The billion-row tier is opt-in and CPU intensive.

```sh
set -e
for engine in 35 4; do
  for rows in 100000 10000000 1000000000; do
    for rules in 5 20 50; do
      ".venv-$engine/bin/python" benchmarks/pyspark_split.py \
        --rows "$rows" --rules "$rules" --partitions 8 --master 'local[2]' \
        --output "results/trial-1/$engine/$rows/$rules"
    done
  done
done
```

Repeat with fresh trial directories. Compare medians and report the spread
across trials. Keep the commit, CPU, available memory, Java version, Spark
settings and worker allocation with the results. For a cluster, use a classic
Spark master accessible from the driver and record the executor layout.
Keep raw results outside version control.

## Workload

Spark generates IDs from zero through `rows - 1` with `spark.range`. Every
hundredth row, starting at zero, has one null. The null rotates across the
columns so each rule flags rows at threshold 1.0. Increasing the rule count
widens the input while keeping the bad fraction fixed. The run checks the
total, both output counts, the number of failed rules and the total number of
error entries. The default case must produce 99,000 good rows, 1,000 bad rows
and 1,000 errors.

The input is lazy and uncached. This exercises row predicates and excludes
storage I/O, uniqueness and cardinality checks. Shuffle partitions are set to
8, adaptive execution is enabled and the file partition limit is 134217728
bytes (recorded for comparison even though the range reads no files).

## Read the results

`result.json` records the environment, counts and three timed phases.

- **validate** calls `validate(df, rules)`. It includes the aggregate metrics
  job, which returns a single summary row to the driver.
- **split** calls `report.split()` to build both lazy output frames. Check the
  job count here to see whether this step triggered execution.
- **consume** runs two independent aggregates. The good side counts rows and
  the bad side also sums the sizes of `_dq_errors`, so Spark must evaluate
  the error arrays. Each aggregate returns one row. This measures the cost
  of using both branches, including recomputation of the uncached input.

`validate-*.txt` contains physical plans from Spark's SQL event log.
`good.txt` and `bad.txt` contain `explain(mode="cost")` for the two aggregates.
Check the range scans, exchanges and filters alongside job counts. Adaptive
execution can start several jobs for one SQL query. A job count alone cannot
establish how often the data was scanned.

Heap figures are in bytes. The driver JVM is sampled at phase boundaries
and every 100 ms. Each executor entry is the largest nonzero JVM heap sample
Spark recorded across the phase's stages. An empty map means no stage sample
was available. Very short spikes can be missed. In local mode the executor
called `driver` shares the driver JVM, so the two measurements overlap.
These samples exclude Python and off-heap allocations. Use the plans and
the code together to determine which rows reach the driver.
