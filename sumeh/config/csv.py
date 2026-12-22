"""Load and save validation rules in comma-separated CSV files."""

import csv
import json
from pathlib import Path
from typing import Any, List, Union

from sumeh.core.rules.rule_definition import RuleDefinition


def _read_value(raw: str | None) -> Any:
    if raw is not None:
        value = raw.strip()
        # Distinguish quoted text and JSON booleans from legacy bare CSV values.
        if value[:1] in ('"', "[", "{") or value in ("true", "false"):
            try:
                return json.loads(value)
            except json.JSONDecodeError:
                pass
    return RuleDefinition._parse_value(raw)


def load_rules_csv(filepath: Union[str, Path]) -> List[RuleDefinition]:
    """Load rules from a UTF-8 CSV with field and check_type columns."""
    filepath = Path(filepath)

    if not filepath.exists():
        raise FileNotFoundError(f"Rules file not found: {filepath}")

    rules = []
    with filepath.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle, strict=True)
        try:
            headers = [name.strip().lower() for name in reader.fieldnames or []]
            if len(set(headers)) != len(headers):
                raise ValueError(f"{filepath}:1: duplicate CSV column")
            required = {"field", "check_type"}
            if missing := required.difference(headers):
                raise ValueError(
                    f"{filepath}:1: missing required column(s): {', '.join(sorted(missing))}"
                )
            reader.fieldnames = headers

            for row in reader:
                if None in row:
                    raise ValueError(
                        f"{filepath}:{reader.line_num}: too many CSV fields"
                    )
                if not any(cell and cell.strip() for cell in row.values()):
                    continue
                try:
                    field = row.get("field")
                    check_type = (row.get("check_type") or "").strip()
                    if field is None or not field.strip() or not check_type:
                        raise ValueError("field and check_type must both be present")
                    execute = (row.get("execute") or "").strip().lower()
                    rule = RuleDefinition(
                        field=field,
                        check_type=check_type,
                        value=_read_value(row.get("value")),
                        threshold=RuleDefinition._parse_threshold(row.get("threshold")),
                        tolerance=RuleDefinition._parse_tolerance(row.get("tolerance")),
                        level=row.get("level") or "ROW",
                        category=row.get("category") or "unknown",
                        execute=not execute
                        or execute in ("true", "1", "yes", "y", "t"),
                        id=row.get("rule_id") or row.get("id"),
                        filter=row.get("filter"),
                    )
                except ValueError as exc:
                    raise ValueError(f"{filepath}:{reader.line_num}: {exc}") from exc
                rules.append(rule)
        except (csv.Error, UnicodeError) as exc:
            raise ValueError(f"{filepath}:{reader.line_num or 1}: {exc}") from exc

    return rules


def save_rules_csv(rules: List[RuleDefinition], filepath: Union[str, Path]):
    """Save validation rules to a UTF-8 CSV."""
    filepath = Path(filepath)
    with filepath.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=[
                "field",
                "check_type",
                "value",
                "threshold",
                "tolerance",
                "level",
                "category",
                "execute",
                "id",
                "filter",
            ],
        )
        writer.writeheader()
        for rule in rules:
            value = rule.value
            if isinstance(value, (str, list, dict, bool)):
                value = json.dumps(value)
            writer.writerow(
                {
                    "field": json.dumps(rule.field)
                    if isinstance(rule.field, list)
                    else rule.field,
                    "check_type": rule.check_type,
                    "value": value,
                    "threshold": rule.threshold,
                    "tolerance": rule.tolerance,
                    "level": rule.level,
                    "category": rule.category or "unknown",
                    "execute": str(rule.execute).lower(),
                    "id": rule.id,
                    "filter": rule.filter or "",
                }
            )
