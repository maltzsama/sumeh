"""Tests for sumeh/engines/dask/"""

import pandas as pd
import pytest

dd = pytest.importorskip("dask.dataframe")

from sumeh.core.models.validation import ValidationStatus  # noqa: E402
from sumeh.core.rules.rule_definition import RuleDefinition  # noqa: E402
from sumeh.engines.dask import validate  # noqa: E402


def test_has_pattern_is_row_level_rule():
    s = pd.Series(["abc", "nan", None, "ABC", "  "])
    df = dd.from_pandas(pd.DataFrame({"a": s}), npartitions=2)
    rules = [RuleDefinition(field="a", check_type="has_pattern", value="b")]
    report = validate(df, rules)
    res = report.results[0]
    assert res.status == ValidationStatus.FAIL
    assert 0.0 <= res.pass_rate <= 1.0
