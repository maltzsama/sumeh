"""
Rule definition model with metadata preservation.

Combines original RuleDef features with metadata preservation.
"""

import ast
import hashlib
import json
import math
import re
from dataclasses import dataclass, field as dataclass_field
from datetime import datetime, date
from typing import Any, List, Optional

from dateutil import parser

from .registry import RuleRegistry


@dataclass
class RuleDefinition:
    """
    Data quality rule with validation and metadata preservation.

    Features:
        - Validates against RuleRegistry (manifest.json)
        - Auto-enriches category/level from manifest
        - Intelligent parsing of field/value
        - Engine compatibility validation
        - Preserves extra columns in metadata dict

    Attributes:
        field: Column name(s) to validate
        check_type: Validation rule type
        value: Threshold or comparison value
        threshold: Minimum pass rate for row-level rules (0.0-1.0)
        tolerance: Relative tolerance for table-level aggregation rules
            (None means exact match). Absolute when the expected value is 0.
        execute: Whether rule should be executed
        category: Rule category (auto-populated)
        level: Validation level (auto-populated)
        engine: Target engine (optional)
        created_at: Rule creation timestamp
        updated_at: Rule update timestamp
        metadata: Extra fields from source (PRESERVED!)
        id: Stable rule identifier. When not given it is derived
            deterministically from check_type, field, value, threshold,
            tolerance and filter, so it is never empty.
        filter: Optional SQL boolean expression restricting the rows the rule
            is evaluated on. Only supported by SQL engines.
    """

    field: str | List[str]
    check_type: str
    value: Any = None
    threshold: float = 1.0
    tolerance: Optional[float] = None
    level: str = "ROW"
    category: str = "unknown"
    execute: bool = True
    updated_at: Optional[Any] = None
    metadata: dict[str, Any] = dataclass_field(default_factory=dict)
    id: Optional[str] = None
    filter: Optional[str] = None

    def __post_init__(self):
        """Validates rule and enriches with metadata from RuleRegistry."""
        # Initialize metadata if None
        if self.metadata is None:
            self.metadata = {}

        if isinstance(self.field, str):
            # Actual column names may contain commas, brackets, quotes or spaces.
            # Keep the documented bracketed list syntax for multi-column rules.
            if (
                self.field.startswith("[")
                and self.field.endswith("]")
                and "," in self.field
            ):
                self.field = self._parse_field(self.field)
        else:
            self.field = self._parse_field(self.field)

        # NaN (e.g. an empty column read through pandas) means "not set"
        if isinstance(self.tolerance, float) and math.isnan(self.tolerance):
            self.tolerance = None

        self.id = self._clean_text(self.id)
        self.filter = self._clean_text(self.filter)

        rule_def = RuleRegistry.get_rule(self.check_type)
        if rule_def is None:
            available = RuleRegistry.list_rules()
            raise ValueError(
                f"Invalid rule type '{self.check_type}'. "
                f"Available rules: {', '.join(available[:10])}... ({len(available)} total)"
            )

        self.level = rule_def.get("level", "ROW")
        self.category = rule_def.get("category", "unknown")

        if self.id is None:
            self.id = self._derive_id()

    @staticmethod
    def _clean_text(raw: Any) -> Optional[str]:
        """Normalize an optional text column: None/empty/NaN/NULL become None."""
        if raw is None:
            return None
        if isinstance(raw, float) and math.isnan(raw):
            return None
        text = str(raw).strip()
        if text == "" or text.upper() in ("NULL", "NONE", "NAN"):
            return None
        return text

    def _derive_id(self) -> str:
        """Deterministic id: ``check_type:field:<hash prefix of the rule content>``."""
        canonical = json.dumps(
            {
                "check_type": self.check_type,
                "field": self.field,
                "value": self.value,
                "threshold": self.threshold,
                "tolerance": self.tolerance,
                "filter": self.filter,
            },
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
        # Not a security use: a short content fingerprint for a stable id.
        digest = hashlib.sha1(
            canonical.encode("utf-8"), usedforsecurity=False
        ).hexdigest()[:8]
        field_str = self.field if isinstance(self.field, str) else ",".join(self.field)
        return f"{self.check_type}:{field_str}:{digest}"

    def _enrich_from_manifest(self):
        """Enrich rule with category and level from manifest."""
        rule_def = RuleRegistry.get_rule(self.check_type)
        if rule_def:
            if self.level is None:
                self.level = rule_def.get("level", "ROW")
            if self.category is None:
                self.category = rule_def.get("category", "unknown")

    @classmethod
    def from_dict(cls, data: dict, engine: Optional[str] = None) -> "RuleDefinition":
        """
        Creates RuleDef from dictionary with metadata preservation.

        Args:
            data: Dictionary containing rule configuration
            engine: Optional engine name for compatibility validation

        Returns:
            Validated RuleDef instance with preserved metadata
        """
        # Known Sumeh fields
        known_fields = {
            "field",
            "check_type",
            "value",
            "threshold",
            "tolerance",
            "level",
            "category",
            "execute",
            "updated_at",
            "id",
            "rule_id",
            "filter",
        }

        # Parse field (handles multiple formats)
        field = cls._parse_field(data.get("field", ""))

        # Parse value (auto-detects type)
        value = cls._parse_value(data.get("value"))

        threshold = cls._parse_threshold(data.get("threshold"))

        tolerance = cls._parse_tolerance(data.get("tolerance"))

        # Parse execute
        execute = data.get("execute", True)
        if isinstance(execute, str):
            execute = execute.lower() in ["true", "1", "yes", "y", "t"]

        # Parse timestamps
        updated_at = cls._parse_timestamp(data.get("updated_at"))

        # Extract metadata (extra fields)
        metadata = {}
        for key, val in data.items():
            if key not in known_fields:
                metadata[key] = val

        check_type = data.get("check_type")
        if not check_type:
            raise ValueError("Missing required field: check_type")

        category = data.get("category", "unknown")

        level = data.get("level", "ROW")

        return cls(
            field=field,
            check_type=check_type,
            value=value,
            threshold=threshold,
            tolerance=tolerance,
            execute=execute,
            category=category,
            level=level,
            updated_at=updated_at,
            metadata=metadata,  # ✅ Preserved!
            id=data.get("rule_id") or data.get("id"),
            filter=data.get("filter"),
        )

    @staticmethod
    def _parse_threshold(raw: Any) -> float:
        """Use the default for missing values and validate explicit thresholds."""
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            return 1.0
        message = "threshold must be a number between 0 and 1"
        if isinstance(raw, bool):
            raise ValueError(message)
        try:
            value = float(raw)
        except (ValueError, TypeError, OverflowError) as exc:
            raise ValueError(message) from exc
        if math.isnan(value):
            return 1.0
        if not 0 <= value <= 1:
            raise ValueError(message)
        return value

    @staticmethod
    def _parse_tolerance(raw: Any) -> Optional[float]:
        """Parse tolerance; None/empty/NaN means unset, invalid raises ValueError."""
        if raw is None:
            return None
        if isinstance(raw, str):
            raw = raw.strip()
            if raw == "" or raw.upper() in ("NULL", "NONE", "NAN"):
                return None
        if isinstance(raw, bool):
            raise ValueError(f"Invalid tolerance {raw!r}: must be a number >= 0")
        try:
            value = float(raw)
        except (ValueError, TypeError):
            raise ValueError(
                f"Invalid tolerance {raw!r}: must be a number >= 0"
            ) from None
        if math.isnan(value):
            return None
        if value < 0 or math.isinf(value):
            raise ValueError(f"Invalid tolerance {raw!r}: must be a number >= 0")
        return value

    @staticmethod
    def _parse_field(field_input: Any) -> str | List[str]:
        """Parse field input into string or list of strings."""
        if isinstance(field_input, list):
            if not field_input:
                raise ValueError("field list must contain at least one column")
            return field_input if len(field_input) > 1 else field_input[0]

        if not isinstance(field_input, str):
            return str(field_input)

        field_str = field_input.strip()

        # Remove outer quotes
        if (field_str.startswith('"') and field_str.endswith('"')) or (
            field_str.startswith("'") and field_str.endswith("'")
        ):
            field_str = field_str[1:-1].strip()

        if not field_str:
            return ""

        # List notation: "[col1, col2]"
        if field_str.startswith("[") and field_str.endswith("]"):
            return RuleDefinition._parse_bracketed_field(field_str)

        return RuleDefinition._split_columns(field_str)

    @staticmethod
    def _parse_bracketed_field(field_str: str) -> str | List[str]:
        """Parse ``[col1, col2]``, with or without quotes around the names."""
        try:
            result = ast.literal_eval(field_str)
            if isinstance(result, list) and result:
                return RuleDefinition._parse_field(result)
        except (ValueError, SyntaxError):
            pass
        return RuleDefinition._split_columns(field_str[1:-1].strip())

    @staticmethod
    def _split_columns(text: str) -> str | List[str]:
        """Split ``col1, col2``; a single name is returned as a string."""
        items = [item.strip(" \"'") for item in text.split(",") if item.strip()]
        if len(items) > 1:
            return items
        return items[0] if items else ""

    @staticmethod
    def _parse_value(value_input: Any) -> Any:
        """Parse value input into appropriate type."""
        if value_input is None:
            return None
        if isinstance(value_input, str) and value_input.upper() in ("NULL", ""):
            return None

        if isinstance(value_input, (int, float, bool, date, datetime)):
            return value_input

        if isinstance(value_input, list):
            return RuleDefinition._parse_value_list(value_input)

        if isinstance(value_input, str):
            return RuleDefinition._parse_value_text(value_input.strip())

        return value_input

    @staticmethod
    def _parse_value_text(value_str: str) -> Any:
        """Parse a stripped string: list notation, date, number or plain text."""
        # Handle list notation
        if value_str.startswith("[") and value_str.endswith("]"):
            items = RuleDefinition._parse_bracketed_value(value_str)
            if items is not None:
                return items

        parsed_date = RuleDefinition._parse_date(value_str)
        if parsed_date is not None:
            return parsed_date

        return RuleDefinition._parse_number(value_str)

    @staticmethod
    def _parse_bracketed_value(value_str: str) -> Optional[List[Any]]:
        """Parse ``[a, b]``, with or without quotes; None if it is not a list."""
        try:
            result = ast.literal_eval(value_str)
            if isinstance(result, list):
                return RuleDefinition._parse_value_list(result)
        except (ValueError, SyntaxError):
            inner = value_str[1:-1].strip()
            if inner:
                items = [item.strip(" \"'") for item in inner.split(",")]
                return RuleDefinition._parse_value_list(items)
        return None

    @staticmethod
    def _parse_date(value_str: str) -> Optional[date]:
        """Parse ``YYYY-MM-DD`` or ``DD/MM/YYYY``; None if it is not a date."""
        try:
            if re.match(r"^\d{4}-\d{2}-\d{2}$", value_str):
                return datetime.strptime(value_str, "%Y-%m-%d").date()
            elif re.match(r"^\d{2}/\d{2}/\d{4}$", value_str):
                return datetime.strptime(value_str, "%d/%m/%Y").date()
        except ValueError:
            pass
        return None

    @staticmethod
    def _parse_number(value_str: str) -> int | float | str:
        """Coerce numeric strings without losing leading zeros on identifiers."""
        if re.fullmatch(r"-?(0|[1-9]\d*)", value_str, re.ASCII):
            return int(value_str)
        if "." in value_str:
            try:
                return float(value_str)
            except ValueError:
                pass

        return value_str

    @staticmethod
    def _parse_value_list(items: List[Any]) -> List[int | float | str]:
        """Only coerce numbers in lists, leaving date-like labels as text."""
        return [
            RuleDefinition._parse_number(item) if isinstance(item, str) else item
            for item in items
        ]

    @staticmethod
    def _parse_timestamp(
        value: Any, default: Optional[datetime] = None
    ) -> Optional[datetime]:
        """Parse timestamp from various formats."""
        if value is None:
            return default
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            try:
                return parser.parse(value)
            except Exception:
                return default
        return default

    def to_dict(self) -> dict:
        """
        Converts RuleDef to dictionary with metadata flattened.

        Returns:
            Dictionary with all fields + metadata
        """
        result = {
            "id": self.id,
            "field": self.field,
            "check_type": self.check_type,
            "value": self.value,
            "threshold": self.threshold,
            "tolerance": self.tolerance,
            "level": self.level,
            "category": self.category,
            "execute": self.execute,
            "filter": self.filter,
            "updated_at": (
                self.updated_at.isoformat()
                if isinstance(self.updated_at, datetime)
                else self.updated_at
            ),
        }

        # Flatten metadata
        if self.metadata:
            result.update(self.metadata)

        # Format date values
        if isinstance(self.value, date) and not isinstance(self.value, datetime):
            result["value"] = self.value.isoformat()

        return result

    def get_description(self) -> str:
        """Returns rule description from manifest."""
        rule_def = RuleRegistry.get_rule(self.check_type)
        return rule_def.get("description", "") if rule_def else ""

    def get_supported_engines(self) -> List[str]:
        """Returns list of engines that support this rule."""
        rule_def = RuleRegistry.get_rule(self.check_type)
        return rule_def.get("engines", []) if rule_def else []

    def is_supported_by_engine(self, engine: str) -> bool:
        """Check if this rule is supported by the given engine."""
        return RuleRegistry.is_rule_supported(self.check_type, engine)

    def is_applicable_for_level(self, target_level: str) -> bool:
        """Check if this rule matches the target level."""
        if self.level is None:
            return True
        rule_level = self.level.upper().replace("_LEVEL", "")
        target_level = target_level.upper().replace("_LEVEL", "")
        return rule_level == target_level

    def get_skip_reason(self, target_level: str, engine: str) -> Optional[str]:
        """Returns reason why rule should be skipped, or None if applicable."""
        if not self.execute:
            return "execute=False"

        if not self.is_applicable_for_level(target_level):
            return f"Wrong level: expected '{target_level}', got '{self.level}'"

        if not self.is_supported_by_engine(engine):
            supported = self.get_supported_engines()
            if not supported:
                return f"'{self.check_type}' is not implemented on any engine"
            return (
                f"Engine '{engine}' not supported (available: {', '.join(supported)})"
            )

        return None

    def __repr__(self) -> str:
        field_str = (
            self.field if isinstance(self.field, str) else f"[{','.join(self.field)}]"
        )
        meta_str = f", +{len(self.metadata)} meta" if self.metadata else ""
        return (
            f"RuleDef(field={field_str}, check={self.check_type}, "
            f"level={self.level}, category={self.category}{meta_str})"
        )
