"""Exercise the standalone benchmark in a fresh JVM, as in the documented run."""

import json
from pathlib import Path
import subprocess
import sys

import pytest


def test_split_benchmark_records_both_outputs_and_plans(tmp_path):
    pytest.importorskip("pyspark")
    script = Path(__file__).resolve().parents[2] / "benchmarks" / "pyspark_split.py"
    output = tmp_path / "trial"
    subprocess.run(
        [
            sys.executable,
            str(script),
            "--output",
            str(output),
            "--rows",
            "501",
            "--rules",
            "5",
            "--partitions",
            "2",
            "--master",
            "local[1]",
        ],
        check=True,
    )
    result = json.loads((output / "result.json").read_text(encoding="utf-8"))
    assert (result["good_rows"], result["bad_rows"], result["errors"]) == (495, 6, 6)
    phases = result["phases"]
    assert phases["validate"]["jobs"] > 0
    assert phases["split"]["jobs"] == 0
    assert phases["consume"]["jobs"] > 0
    assert phases["consume"]["driver_heap_peak_bytes"] > 0
    assert list(output.glob("validate-*.txt"))
    for name in ("good", "bad"):
        assert "Physical Plan" in (output / f"{name}.txt").read_text(encoding="utf-8")
