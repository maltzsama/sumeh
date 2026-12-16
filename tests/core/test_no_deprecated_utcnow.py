"""Guard against the deprecated ``datetime.utcnow()`` (removed-in-future API)."""

import re
import warnings
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import polars as pl

import sumeh
from sumeh.core import clock
from sumeh.core.models.validation import ValidationResult
from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pandas import validate as validate_pandas
from sumeh.engines.polars import validate as validate_polars
from sumeh.exporters.openmetadata import OpenMetadataExport


def test_package_source_does_not_use_utcnow():
    root = Path(sumeh.__file__).parent
    offenders = [
        str(path.relative_to(root))
        for path in root.rglob("*.py")
        if re.search(r"datetime\.utcnow", path.read_text())
    ]
    assert offenders == []


def test_clock_utcnow_is_naive_utc():
    before = datetime.now(timezone.utc).replace(tzinfo=None)
    now = clock.utcnow()
    after = datetime.now(timezone.utc).replace(tzinfo=None)
    assert now.tzinfo is None
    assert before <= now <= after


def test_paths_emit_no_deprecation_warnings():
    data = {"id": [1, 2, 2], "v": [None, 1, 2]}
    rules = [
        RuleDefinition(field="v", check_type="is_complete"),
        RuleDefinition(field="id", check_type="is_unique"),
    ]
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        ValidationResult()
        validate_pandas(pd.DataFrame(data), rules)
        validate_polars(pl.DataFrame(data), rules)
        exporter = OpenMetadataExport("svc.db.schema.tbl")
        exporter.profile({"table_stats": {}, "column_profiles": {}})
        exporter.test_results(validate_pandas(pd.DataFrame(data), rules))
