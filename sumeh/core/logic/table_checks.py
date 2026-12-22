"""
Engine-independent parts of the table-level rules ``has_entropy`` and
``validate_schema``.

``has_entropy``
    Shannon entropy, in bits (``log2``), of the distribution of the non-missing
    values of a column: ``-sum(p * log2(p))``. One distinct value gives ``0.0``,
    ``n`` equally frequent values give ``log2(n)``. Missing values (``NULL``,
    ``NaN``, ``NaT``) are not a category. A column with no value at all has
    entropy ``0.0``. The rule compares it with ``value`` like the other
    aggregations (exact, or within ``tolerance``).

``validate_schema``
    ``value`` is the expected schema, as a
    :class:`~sumeh.core.services.schema.models.SchemaDef`, a ``{column: type}``
    / ``{column: {...}}`` dict, or a JSON string of that dict (the format
    produced by ``sumeh.core.services.schema.extract_schema``). The rule passes
    when :func:`sumeh.core.services.schema.validate` passes (columns present,
    types, nullability, comments, nested fields; extra columns are an error only
    when the ``SchemaDef`` is ``strict_columns``).
"""

import json
import math
from typing import Any, Iterable

from sumeh.core.engine_support import field_label
from sumeh.core.models.metrics import MetricResult
from sumeh.core.rules.rule_definition import RuleDefinition


def shannon_entropy(counts: Iterable[int]) -> float:
    """Entropy in bits of a distribution given as category counts."""
    counts = [int(c) for c in counts if c and c > 0]
    total = sum(counts)
    if total == 0:
        return 0.0
    entropy = -sum((c / total) * math.log2(c / total) for c in counts)
    return entropy + 0.0  # never -0.0


def entropy_metric(
    rule: RuleDefinition, entropy: float, total_rows: int
) -> MetricResult:
    value = float(entropy)
    return MetricResult(
        metric_type="aggregation",
        field=field_label(rule.field),
        value=value,
        total_rows=total_rows,
        affected_row_ids=[],
        metadata={"metric": rule.check_type, "value": value},
    )


def schema_definition(value: Any):
    """Build the expected ``SchemaDef`` from a rule ``value``."""
    from sumeh.core.services.schema.models import SchemaDef

    if isinstance(value, SchemaDef):
        return value
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError as e:
            raise ValueError(f"validate_schema: value is not valid JSON: {e}") from e
    if isinstance(value, dict) and value:
        return SchemaDef.from_dict(value)
    raise ValueError(
        "validate_schema needs the expected schema as value: a SchemaDef, a "
        "{column: type} dict or its JSON string"
    )


def schema_metric(df: Any, rule: RuleDefinition) -> MetricResult:
    """
    Compare the schema of ``df`` (without sumeh's internal columns) with the
    schema in ``rule.value``. The metric is ``1.0`` (matches) or ``0.0``.
    """
    from sumeh.core.services.schema import validate

    expected = schema_definition(rule.value)
    report = validate(df, expected)
    return MetricResult(
        metric_type="schema",
        field=field_label(rule.field),
        value=1.0 if report.passed else 0.0,
        total_rows=0,
        affected_row_ids=[],
        metadata=report.to_dict(),
    )
