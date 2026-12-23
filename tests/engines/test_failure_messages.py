"""
The text of a FAIL or ERROR result is the same on every DataFrame engine and on
DuckDB. PySpark has its own tests (test_pyspark.py).
"""

import importlib

import pandas as pd
import pytest

from sumeh.core.models.validation import ValidationStatus
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.core.services.profiler.profiler import DataProfiler
from sumeh.core.utils import has_capability
from sumeh.engines import pandas as sumeh_pandas

FRAME = pd.DataFrame({"n": [1.0, 1.0, -5.0, None], "s": ["a", "a", "b", None]})

# (check_type, field, value): every rule fails, and its message prints a count
RULES = [
    ("is_complete", "n", None),
    ("are_complete", ["n", "s"], None),
    ("is_unique", "n", None),
    ("are_unique", ["n", "s"], None),
    ("is_primary_key", "n", None),
    ("is_composite_key", ["n", "s"], None),
    ("is_equal", "n", 1),
    ("is_equal_than", "n", "n2"),
    ("is_between", "n", [0, 10]),
    ("is_greater_than", "n", 0),
    ("is_less_than", "n", 1),
    ("is_greater_or_equal_than", "n", 1),
    ("is_less_or_equal_than", "n", 0),
    ("is_positive", "n", None),
    ("is_negative", "n", None),
    ("is_in_millions", "n", None),
    ("is_in_billions", "n", None),
    ("is_contained_in", "s", ["a"]),
    ("not_contained_in", "s", ["a"]),
    ("is_in", "s", ["a"]),
    ("not_in", "s", ["a"]),
    ("has_pattern", "s", "^a$"),
    ("is_legit", "s", None),
    ("satisfies", "n", "n > 0"),
    ("validate_date_format", "s", "%Y-%m-%d"),
    ("is_past_date", "s", None),
]

# Rules Ray Data does not implement
NOT_ON_RAY = {
    "is_unique",
    "are_unique",
    "is_primary_key",
    "is_composite_key",
    "is_equal_than",
    "satisfies",
    "validate_date_format",
}


@pytest.fixture(scope="module")
def ray_data():
    ray = pytest.importorskip("ray")
    if not ray.is_initialized():
        ray.init(ignore_reinit_error=True)
    return ray.data


def _rules(skip=()):
    return [
        RuleDefinition(field=field, check_type=check_type, value=value)
        for check_type, field, value in RULES
        if check_type not in skip
    ]


def _messages(report):
    return {r.check_type: (r.status, r.message) for r in report.results}


def _run(engine, rules, request):
    frame = FRAME.assign(n2=1.0)
    module = importlib.import_module(f"sumeh.engines.{engine}")
    if engine == "pandas":
        return module.validate(frame, rules)
    if engine == "polars":
        pl = pytest.importorskip("polars")
        return module.validate(pl.from_pandas(frame), rules)
    if engine == "dask":
        dd = pytest.importorskip("dask.dataframe")
        return module.validate(dd.from_pandas(frame, npartitions=2), rules)
    if engine == "duckdb":
        duckdb = pytest.importorskip("duckdb")
        conn = duckdb.connect()
        conn.register("frame", frame)
        return module.validate("frame", rules, connection=conn)
    data = request.getfixturevalue("ray_data")
    return module.validate(data.from_pandas(frame).repartition(2), rules)


@pytest.mark.parametrize("engine", ["polars", "dask", "duckdb", "ray"])
def test_failure_messages_report_the_same_counts_as_pandas(engine, request):
    skip = NOT_ON_RAY if engine == "ray" else ()
    expected = _messages(sumeh_pandas.validate(FRAME.assign(n2=1.0), _rules(skip)))
    assert {status for status, _ in expected.values()} == {ValidationStatus.FAIL}
    assert not [m for _, m in expected.values() if m.startswith("0 ")]

    assert _messages(_run(engine, _rules(skip), request)) == expected


@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("level", ["ROW", "TABLE"])
def test_error_of_a_rule_that_cannot_run_does_not_say_skipped(engine, level, request):
    # in the manifest, implemented by no engine
    check_type = "has_infogain" if level == "TABLE" else "all_date_checks"
    report = _run(engine, [RuleDefinition(field="s", check_type=check_type)], request)
    (result,) = report.results
    assert result.status == ValidationStatus.ERROR
    assert not result.message.startswith("Skipped")
    # Polars reports a row-level rule with the bare exception text
    if (engine, level) != ("polars", "ROW"):
        assert result.message.startswith("Not implemented: ")


def test_ray_does_not_declare_profiling(ray_data):
    from sumeh.engines import ray as sumeh_ray

    assert not has_capability("ray", "profiling")
    data = ray_data.from_pandas(FRAME)
    with pytest.raises(NotImplementedError, match="not supported on Ray"):
        DataProfiler.profile(data, sumeh_ray)
