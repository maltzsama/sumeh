"""
CSV rule loader.

Load validation rules from CSV files.
"""

import csv
from pathlib import Path
from typing import List, Union

from sumeh.core.rules.rule_definition import RuleDefinition


def load_rules_csv(filepath: Union[str, Path]) -> List[RuleDefinition]:
    """
    Load validation rules from CSV file.

    CSV Format:
        field,check_type,value,threshold,tolerance,level,category,execute,id,filter
        email,is_complete,,1.0,ROW,completeness
        age,is_positive,,,ROW,comparison
        age,is_between,"[0,120]",,ROW,comparison

    Args:
        filepath: Path to CSV file

    Returns:
        List of RuleDef objects

    Example:
        >>> rules = load_rules_csv("rules.csv")
        >>> report = pandas.validate(df, rules)
    """
    filepath = Path(filepath)

    if not filepath.exists():
        raise FileNotFoundError(f"Rules file not found: {filepath}")

    rules = []

    with open(filepath, "r") as f:
        reader = csv.DictReader(f)

        for row in reader:
            # Parse value (handle JSON strings)
            value = row.get("value", "")
            if value:
                # Try to parse as JSON (lists, dicts)
                import json

                try:
                    value = json.loads(value)
                except Exception:
                    # Keep as string
                    pass
            else:
                value = None

            # Parse threshold
            threshold = row.get("threshold", "1.0")
            try:
                threshold = float(threshold) if threshold else 1.0
            except Exception:
                threshold = 1.0

            # Parse tolerance (optional column; invalid raises ValueError)
            tolerance = RuleDefinition._parse_tolerance(row.get("tolerance"))

            # Parse execute (absent or empty means True)
            execute_raw = (row.get("execute") or "").strip()
            execute = (
                execute_raw.lower() in ("true", "1", "yes", "y", "t")
                if execute_raw
                else True
            )

            # Create RuleDef
            rule = RuleDefinition(
                field=row["field"],
                check_type=row["check_type"],
                value=value,
                threshold=threshold,
                tolerance=tolerance,
                level=row.get("level", "ROW"),
                category=row.get("category", "unknown"),
                execute=execute,
                id=row.get("rule_id") or row.get("id"),
                filter=row.get("filter"),
            )

            rules.append(rule)

    return rules


def save_rules_csv(rules: List[RuleDefinition], filepath: Union[str, Path]):
    """
    Save validation rules to CSV file.

    Args:
        rules: List of RuleDef objects
        filepath: Output path
    """
    filepath = Path(filepath)

    with open(filepath, "w", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "field",
                "check_type",
                "value",
                "threshold",
                "tolerance",
                "level",
                "category",
                "id",
                "filter",
            ],
        )

        writer.writeheader()

        for rule in rules:
            # Serialize value
            import json

            value = (
                json.dumps(rule.value)
                if isinstance(rule.value, (list, dict))
                else str(rule.value or "")
            )

            writer.writerow(
                {
                    "field": rule.field,
                    "check_type": rule.check_type,
                    "value": value,
                    "threshold": rule.threshold,
                    "tolerance": "" if rule.tolerance is None else rule.tolerance,
                    "level": rule.level,
                    "category": rule.category or "unknown",
                    "id": rule.id,
                    "filter": rule.filter or "",
                }
            )
