"""The Flink SQL builder refuses a check type it has no UDF call for."""

import pytest

from sumeh.core.rules.rule_definition import RuleDefinition


def test_check_type_without_flink_sql_is_refused():
    from sumeh.engines.pyflink.sql_generator import _build_check_sql

    rule = RuleDefinition(field="x", check_type="is_unique")
    with pytest.raises(ValueError, match="check type is not supported"):
        _build_check_sql(rule)
