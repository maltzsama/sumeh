"""
OpenMetadata Export - "The Variable-Only Mode".
Translates Sumeh results into OpenMetadata schema.
Zero I/O. Zero Side Effects.
"""

import hashlib
import json
import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from sumeh.core.base.protocols import IExporter

Params = List[Tuple[str, str]]


class _Unsupported(Exception):
    """A rule has no faithful OpenMetadata equivalent (the message says why)."""


def _is_number(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def _num(v: Any) -> str:
    return str(v) if isinstance(v, int) else repr(float(v))


def _need_number(rule: Any) -> float:
    if not _is_number(rule.value):
        raise _Unsupported(f"value {rule.value!r} is not a number")
    return rule.value


def _bounds(lo: Any, hi: Any, names: Tuple[str, str]) -> Params:
    out: Params = []
    if lo is not None:
        out.append((names[0], _num(lo)))
    if hi is not None:
        out.append((names[1], _num(hi)))
    return out


def _between(rule: Any) -> Params:
    v = rule.value
    if not (isinstance(v, (list, tuple)) and len(v) == 2 and all(map(_is_number, v))):
        raise _Unsupported("only numeric [min, max] bounds are mapped")
    return _bounds(v[0], v[1], ("minValue", "maxValue"))


def _at_least(rule: Any) -> Params:
    return _bounds(_need_number(rule), None, ("minValue", "maxValue"))


def _at_most(rule: Any) -> Params:
    return _bounds(None, _need_number(rule), ("minValue", "maxValue"))


def _equal(rule: Any) -> Params:
    v = _need_number(rule)
    return _bounds(v, v, ("minValue", "maxValue"))


def _at_least_const(n: int) -> Callable[[Any], Params]:
    return lambda rule: _bounds(n, None, ("minValue", "maxValue"))


def _value_set(name: str, match_enum: bool) -> Callable[[Any], Params]:
    def build(rule: Any) -> Params:
        v = rule.value
        if not isinstance(v, (list, tuple)) or not v:
            raise _Unsupported("value must be a non-empty list")
        if not all(isinstance(x, (str, int, float, bool)) for x in v):
            raise _Unsupported("set members must be strings, numbers or booleans")
        params = [(name, json.dumps(list(v)))]
        if match_enum:
            # Without matchEnum OpenMetadata passes as soon as ONE allowed value
            # occurs; Sumeh requires every value to be in the set.
            params.append(("matchEnum", "true"))
        return params

    return build


def _aggregate(names: Tuple[str, str]) -> Callable[[Any], Params]:
    def build(rule: Any) -> Params:
        v = _need_number(rule)
        tol = rule.tolerance
        if tol is None and rule.threshold is not None:
            # Same fallback as the aggregation constraint (deprecated threshold).
            tol = 0.0 if math.isclose(rule.threshold, 1.0) else rule.threshold
        tol = 0.0 if tol is None else tol
        if not _is_number(tol) or tol < 0:
            raise _Unsupported(f"invalid tolerance {tol!r}")
        if tol == 0:
            lo = hi = v
        elif v != 0:
            lo, hi = v - tol * abs(v), v + tol * abs(v)
        else:
            lo, hi = -tol, tol
        return _bounds(round(lo, 12), round(hi, 12), names)

    return build


def _no_params(rule: Any) -> Params:
    return []


@dataclass(frozen=True)
class _Mapping:
    definition: str
    params: Callable[[Any], Params]
    # Row-level pass-rate threshold has an OpenMetadata equivalent.
    uses_threshold: bool = True
    # True when the mapping needs the RuleDefinition (rule values).
    needs_rule: bool = True


# check_type -> OpenMetadata built-in test definition (names and parameter
# names taken from openmetadata-service/src/main/resources/json/data/tests).
# Only checks with the same semantics are mapped.
_MAPPINGS: Dict[str, _Mapping] = {
    "is_complete": _Mapping("columnValuesToBeNotNull", _no_params, needs_rule=False),
    "is_unique": _Mapping("columnValuesToBeUnique", _no_params, needs_rule=False),
    "is_between": _Mapping("columnValuesToBeBetween", _between),
    "is_greater_or_equal_than": _Mapping("columnValuesToBeBetween", _at_least),
    "is_less_or_equal_than": _Mapping("columnValuesToBeBetween", _at_most),
    "is_equal": _Mapping("columnValuesToBeBetween", _equal),
    "is_in_millions": _Mapping(
        "columnValuesToBeBetween", _at_least_const(1_000_000), needs_rule=False
    ),
    "is_in_billions": _Mapping(
        "columnValuesToBeBetween", _at_least_const(1_000_000_000), needs_rule=False
    ),
    "is_contained_in": _Mapping(
        "columnValuesToBeInSet", _value_set("allowedValues", True)
    ),
    "is_in": _Mapping("columnValuesToBeInSet", _value_set("allowedValues", True)),
    "not_contained_in": _Mapping(
        "columnValuesToBeNotInSet", _value_set("forbiddenValues", False)
    ),
    "not_in": _Mapping(
        "columnValuesToBeNotInSet", _value_set("forbiddenValues", False)
    ),
    "has_min": _Mapping(
        "columnValueMinToBeBetween",
        _aggregate(("minValueForMinInCol", "maxValueForMinInCol")),
        uses_threshold=False,
    ),
    "has_max": _Mapping(
        "columnValueMaxToBeBetween",
        _aggregate(("minValueForMaxInCol", "maxValueForMaxInCol")),
        uses_threshold=False,
    ),
    "has_mean": _Mapping(
        "columnValueMeanToBeBetween",
        _aggregate(("minValueForMeanInCol", "maxValueForMeanInCol")),
        uses_threshold=False,
    ),
    "has_std": _Mapping(
        "columnValueStdDevToBeBetween",
        _aggregate(("minValueForStdDevInCol", "maxValueForStdDevInCol")),
        uses_threshold=False,
    ),
    "has_sum": _Mapping(
        "columnValuesSumToBeBetween",
        _aggregate(("minValueForColSum", "maxValueForColSum")),
        uses_threshold=False,
    ),
}

_STRICT = "OpenMetadata bounds are inclusive; a strict comparison is not expressible"
_DATE = "OpenMetadata has no equivalent of this date check"
_MULTI = "OpenMetadata column tests apply to one column; this check spans several"

# Every other check type of manifest.json, with the reason it is not exported.
UNSUPPORTED_REASONS: Dict[str, str] = {
    "are_complete": _MULTI,
    "are_unique": _MULTI,
    "is_composite_key": _MULTI,
    "is_primary_key": "a primary key is unique AND not null; no single OpenMetadata test says both",
    "is_equal_than": "compares two columns; OpenMetadata has no column-comparison test",
    "is_greater_than": _STRICT,
    "is_less_than": _STRICT,
    "is_positive": _STRICT,
    "is_negative": _STRICT,
    "has_pattern": "Sumeh uses search semantics; the regex flavour and anchoring of "
    "columnValuesToMatchRegex depend on the database dialect",
    "is_legit": "also fails NULL and blank values, which OpenMetadata tests ignore",
    "satisfies": "arbitrary SQL condition; no matching built-in test definition",
    "has_cardinality": "no distinct-count test definition in OpenMetadata",
    "has_entropy": "no entropy test definition in OpenMetadata",
    "has_infogain": "no information-gain test definition in OpenMetadata",
    "validate_schema": "not equivalent to OpenMetadata's table schema tests",
    "validate_date_format": _DATE,
    "all_date_checks": _DATE,
    "is_today": _DATE,
    "is_t_minus_1": _DATE,
    "is_t_minus_2": _DATE,
    "is_t_minus_3": _DATE,
    "is_yesterday": _DATE,
    "is_past_date": _DATE,
    "is_future_date": _DATE,
    "is_date_between": _DATE,
    "is_date_after": _DATE,
    "is_date_before": _DATE,
    "is_on_weekday": _DATE,
    "is_on_weekend": _DATE,
    "is_on_monday": _DATE,
    "is_on_tuesday": _DATE,
    "is_on_wednesday": _DATE,
    "is_on_thursday": _DATE,
    "is_on_friday": _DATE,
    "is_on_saturday": _DATE,
    "is_on_sunday": _DATE,
}

_NAME_RE = re.compile(r"[^A-Za-z0-9_.-]+")


@dataclass
class _Case:
    result: Any
    name: str
    definition: str
    params: Params
    link: str
    column: Optional[str]


class OpenMetadataExport(IExporter):
    """
    Metadata exporter for the OpenMetadata ecosystem.
    Generates ready-to-use dictionaries (payloads) for external consumption.
    """

    def __init__(self, table_fqn: str):
        self.table_fqn = table_fqn

    def profile(self, profile_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Returns a formatted dictionary for the /tableProfile endpoint.
        """
        ts = int(datetime.now(timezone.utc).timestamp() * 1000)
        table_stats = profile_data.get("table_stats", {})
        col_stats = profile_data.get("column_profiles", {})

        return {
            "timestamp": ts,
            "rowCount": table_stats.get("total_rows"),
            "columnCount": table_stats.get("columns_count"),
            "columnProfile": [
                {
                    "name": col,
                    "timestamp": ts,
                    "nullCount": s.get("null_count"),
                    "distinctCount": s.get("distinct_count"),
                    "min": str(s.get("min")) if s.get("min") is not None else None,
                    "max": str(s.get("max")) if s.get("max") is not None else None,
                    "mean": s.get("mean"),
                    "sum": s.get("sum"),
                }
                for col, s in col_stats.items()
            ],
        }

    def validation(
        self,
        report: Any,
        *,
        rules: Optional[Sequence[Any]] = None,
        strict: bool = False,
    ) -> Dict[str, List[Dict[str, Any]]]:
        """Return definitions, results and the rules that could not be exported.

        Args:
            report: A ``ValidationReport``.
            rules: Optional ``RuleDefinition`` list. The report does not carry
                rule values, so checks that need parameters (``is_between``,
                ``is_contained_in``, ``has_mean``...) are matched to their rule
                by ``rule_id`` and exported only when it is found.
            strict: Raise ``ValueError`` instead of skipping unsupported rules.

        Returns:
            ``{"definitions": [...], "results": [...], "unsupported": [...]}``.
            Each ``unsupported`` entry has ``rule_id``, ``check_type``, ``field``
            and ``reason``; those rules are left out of definitions and results.
        """
        cases, unsupported = self._plan(report, rules, strict)
        return {
            "definitions": self._definitions(cases),
            "results": self._results(cases),
            "unsupported": unsupported,
        }

    def test_definitions(
        self,
        report: Any,
        *,
        rules: Optional[Sequence[Any]] = None,
        strict: bool = False,
    ) -> List[Dict[str, Any]]:
        """Generate Test Case definitions (CreateTestCaseRequest)."""
        return self._definitions(self._plan(report, rules, strict)[0])

    def test_results(
        self,
        report: Any,
        *,
        rules: Optional[Sequence[Any]] = None,
        strict: bool = False,
    ) -> List[Dict[str, Any]]:
        """Generate execution results (TestCaseResult), same set as the definitions."""
        return self._results(self._plan(report, rules, strict)[0])

    def _definitions(self, cases: List[_Case]) -> List[Dict[str, Any]]:
        out = []
        for c in cases:
            d: Dict[str, Any] = {
                "name": c.name,
                "description": f"Sumeh DQ: {c.result.check_type}",
                "testDefinition": c.definition,
                "entityLink": c.link,
                "testSuite": f"{self.table_fqn}.testSuite",
            }
            if c.params:
                d["parameterValues"] = [{"name": n, "value": v} for n, v in c.params]
            out.append(d)
        return out

    def _results(self, cases: List[_Case]) -> List[Dict[str, Any]]:
        now = int(datetime.now(timezone.utc).timestamp() * 1000)
        return [
            {
                "test_case_fqn": self._test_case_fqn(c),
                "payload": {
                    "timestamp": now,
                    "testCaseStatus": self._map_status(c.result.status.value),
                    "result": self._result_text(c.result),
                },
            }
            for c in cases
        ]

    def _plan(
        self, report: Any, rules: Optional[Sequence[Any]], strict: bool
    ) -> Tuple[List[_Case], List[Dict[str, Any]]]:
        """Decide, once, which results are exported and under which names.

        Definitions and results both come from here, so they always agree.
        """
        by_id = {r.id: r for r in (rules or []) if getattr(r, "id", None)}
        cases: List[_Case] = []
        unsupported: List[Dict[str, Any]] = []
        used: set = set()
        for index, res in enumerate(report.results):
            try:
                definition, params = self._map(res, by_id)
            except _Unsupported as exc:
                unsupported.append(
                    {
                        "rule_id": res.rule_id,
                        "check_type": res.check_type,
                        "field": res.field,
                        "reason": str(exc),
                    }
                )
                continue
            name = self._unique(self._test_name(res, index), used)
            field = res.field
            column = field if isinstance(field, str) and field else None
            cases.append(
                _Case(res, name, definition, params, self._entity_link(field), column)
            )
        if strict and unsupported:
            lines = ", ".join(
                f"{u['rule_id'] or u['check_type']} ({u['reason']})"
                for u in unsupported
            )
            raise ValueError(
                f"{len(unsupported)} rule(s) cannot be exported to OpenMetadata: {lines}"
            )
        return cases, unsupported

    @staticmethod
    def _map(res: Any, by_id: Dict[str, Any]) -> Tuple[str, Params]:
        mapping = _MAPPINGS.get(res.check_type)
        if mapping is None:
            raise _Unsupported(
                UNSUPPORTED_REASONS.get(
                    res.check_type, "no OpenMetadata test definition for this check"
                )
            )
        field = res.field
        if not isinstance(field, str) or not field:
            raise _Unsupported(_MULTI)
        rule = by_id.get(res.rule_id)
        if rule is None:
            if mapping.needs_rule:
                raise _Unsupported(
                    "parameters needed but no matching rule: pass rules=[...]"
                )
            return mapping.definition, []
        params = list(mapping.params(rule))
        threshold: Any = getattr(rule, "threshold", None)
        if mapping.uses_threshold and _is_number(threshold) and 0 <= threshold < 1:
            params += [
                ("threshold", _num(round((1 - float(threshold)) * 100, 10))),
                ("thresholdUnit", "PERCENTAGE"),
            ]
        return mapping.definition, params

    @staticmethod
    def _unique(name: str, used: set) -> str:
        candidate, n = name, 1
        while candidate in used:
            n += 1
            candidate = f"{name}_{n}"
        used.add(candidate)
        return candidate

    @staticmethod
    def _map_status(status: str) -> str:
        """Map a Sumeh status to an OpenMetadata TestCaseStatus.

        OpenMetadata supports Success, Failed, Aborted and Queued. Rules that
        were not executed (SKIPPED) are reported as Aborted.
        """
        if status == "PASS":
            return "Success"
        if status == "SKIPPED":
            return "Aborted"
        return "Failed"

    @staticmethod
    def _result_text(res: Any) -> str:
        if res.status.value == "SKIPPED":
            return res.message or "Skipped: execute=False"
        pass_rate = getattr(res, "pass_rate", None)
        return f"Sumeh Pass Rate: {(pass_rate or 0.0):.2%}"

    @staticmethod
    def _test_name(res: Any, index: int = 0) -> str:
        """Valid OpenMetadata test case name derived from the rule id."""
        raw = res.rule_id or f"{res.check_type}_{res.field}_{index}"
        name = f"sumeh_{_NAME_RE.sub('_', str(raw)).strip('_')}"
        if len(name) > 200:
            digest = hashlib.sha1(name.encode()).hexdigest()[:10]
            name = f"{name[:189]}_{digest}"
        return name

    def _entity_link(self, field: Any) -> str:
        """Column link for one column, table link for a list or no field."""
        if isinstance(field, str) and field:
            return f"<#E::table::{self.table_fqn}::columns::{field}>"
        return f"<#E::table::{self.table_fqn}>"

    def _test_case_fqn(self, case: _Case) -> str:
        """FQN OpenMetadata gives the test case: <entity FQN>.<test name>."""
        base = self.table_fqn
        if case.column is not None:
            col = case.column
            if "." in col or '"' in col:
                col = '"' + col.replace('"', '\\"') + '"'
            base = f"{base}.{col}"
        return f"{base}.{case.name}"
