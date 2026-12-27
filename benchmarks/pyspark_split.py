"""Measure one validation and split workload in a fresh Spark application."""

import argparse
import json
import platform
import tempfile
import threading
import time
from contextlib import contextmanager, redirect_stdout
from importlib.metadata import version
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pyspark import validate

CONFIG = {
    "spark.ui.enabled": "false",
    "spark.sql.debug.maxToStringFields": "256",
    "spark.sql.shuffle.partitions": "8",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.files.maxPartitionBytes": "134217728",
    "spark.eventLog.enabled": "true",
    "spark.eventLog.compress": "false",
    "spark.eventLog.rolling.enabled": "false",
    "spark.eventLog.logStageExecutorMetrics": "true",
    "spark.executor.metrics.pollingInterval": "100",
}


def workload(spark, rows, count, partitions):
    """One null every 100 rows, rotating through the checked columns."""
    fields = [f"value_{i}" for i in range(count)]
    rules = [
        RuleDefinition(field=name, check_type="is_complete", threshold=1.0)
        for name in fields
    ]
    row = F.col("id")
    columns = [
        F.when(row % (100 * count) != 100 * i, row).alias(name)
        for i, name in enumerate(fields)
    ]
    return spark.range(rows, numPartitions=partitions).select("id", *columns), rules


@contextmanager
def measure(sc, phases, name):
    """Measure elapsed time and sample the driver's JVM heap while the phase runs."""
    sc.setJobGroup(name, name)
    bean = sc._jvm.java.lang.management.ManagementFactory.getMemoryMXBean()
    peak = bean.getHeapMemoryUsage().getUsed()
    done = threading.Event()

    def sample():
        nonlocal peak
        while not done.wait(0.1):
            peak = max(peak, bean.getHeapMemoryUsage().getUsed())

    sampler = threading.Thread(target=sample)
    sampler.start()
    elapsed = None
    start = time.perf_counter()
    try:
        yield
        elapsed = time.perf_counter() - start
    finally:
        done.set()
        sampler.join()
        # A failing action may have lost the JVM. Keep its original error.
        if elapsed is not None:
            phases[name] = {
                "seconds": elapsed,
                "driver_heap_peak_bytes": max(
                    peak, bean.getHeapMemoryUsage().getUsed()
                ),
                "jobs": 0,
                "executor_heap_peak_bytes": {},
            }


def spark_events(log_dir):
    """Stream the closed event log, skipping Spark's hidden checksum files."""
    for path in log_dir.iterdir():
        if path.name.startswith(".") or not path.is_file():
            continue
        with path.open(encoding="utf-8") as log:
            yield from map(json.loads, log)


def record_peak(event, stages, phases):
    name = stages.get(event["Stage ID"])
    heap = event["Executor Metrics"].get("JVMHeapMemory", 0)
    if name and heap:
        peaks = phases[name]["executor_heap_peak_bytes"]
        key = event["Executor ID"]
        peaks[key] = max(peaks.get(key, 0), heap)


def add_stage_metrics(log_dir, phases, output):
    """Match each stage to the first job group that used it."""
    stages = {}
    plans = {}
    for event in spark_events(log_dir):
        kind = event["Event"]
        if kind.endswith(".SparkListenerSQLExecutionStart"):
            plans[str(event["executionId"])] = event["physicalPlanDescription"]
        elif kind == "SparkListenerStageExecutorMetrics":
            record_peak(event, stages, phases)
        elif kind == "SparkListenerJobStart":
            properties = event["Properties"] or {}
            name = properties.get("spark.jobGroup.id")
            if name not in phases:
                continue
            execution = properties.get("spark.sql.execution.id")
            if name == "validate" and execution in plans:
                (output / f"validate-{execution}.txt").write_text(
                    plans.pop(execution), encoding="utf-8"
                )
            phases[name]["jobs"] += 1
            for stage in event["Stage IDs"]:
                stages.setdefault(stage, name)


def benchmark(spark, args):
    sc = spark.sparkContext
    df, rules = workload(spark, args.rows, args.rules, args.partitions)
    phases = {}
    with measure(sc, phases, "validate"):
        report = validate(df, rules)
    if report.total_rows != args.rows or len(report.failed) != args.rules:
        raise RuntimeError("Expected every rule to flag at least one row")

    with measure(sc, phases, "split"):
        good, bad = report.split()
    with measure(sc, phases, "consume"):
        good_counts = good.agg(F.count("*"))
        # A plain count on bad rows lets Catalyst prune the error array.
        bad_counts = bad.agg(F.count("*"), F.sum(F.size("_dq_errors")))
        good_rows = good_counts.collect()[0][0]
        bad_rows, errors = bad_counts.collect()[0]

    expected_bad = (args.rows + 99) // 100
    if (good_rows, bad_rows, errors) != (
        args.rows - expected_bad,
        expected_bad,
        expected_bad,
    ):
        raise RuntimeError(f"Unexpected split: {good_rows=}, {bad_rows=}, {errors=}")

    for name, frame in [("good", good_counts), ("bad", bad_counts)]:
        with (
            (args.output / f"{name}.txt").open("w", encoding="utf-8") as plan,
            redirect_stdout(plan),
        ):
            frame.explain(mode="cost")

    return {
        "sumeh": version("sumeh"),
        "python": platform.python_version(),
        "spark": spark.version,
        "java": sc._jvm.java.lang.System.getProperty("java.version"),
        "master": sc.master,
        "config": {key: sc.getConf().get(key) for key in CONFIG},
        "partitions": args.partitions,
        "rows": args.rows,
        "rules": args.rules,
        "good_rows": good_rows,
        "bad_rows": bad_rows,
        "errors": errors,
        "phases": phases,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--rules", type=int, default=5)
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.rules < 1 or args.partitions < 1 or args.rows <= 100 * (args.rules - 1):
        parser.error(
            "Use positive rules and partitions and enough rows for every rule to fail"
        )
    args.output.mkdir(parents=True)
    with tempfile.TemporaryDirectory() as tmp:
        spark = (
            SparkSession.builder.master(args.master)
            .appName("sumeh-split")
            .config(map=CONFIG)
            .config("spark.eventLog.dir", Path(tmp).as_uri())
            .getOrCreate()
        )
        try:
            result = benchmark(spark, args)
        finally:
            spark.stop()
        add_stage_metrics(Path(tmp), result["phases"], args.output)
    (args.output / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
