"""
Sumeh Schema Gatekeeper.
O(1) Structural validation before O(N) Data Quality processing.
"""

import json
import re
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Tuple,
)

from sumeh.core.services.schema.models import SchemaDef, ColumnDef, SchemaReport
from sumeh.core.utils import require_capability

# ============================================================================
# Type Mapping - DataFrame engines only (Pandas, Polars, PySpark, Dask, Ray)
# ============================================================================

TYPE_MAP = {
    # Integers
    "int": "integer",
    "int8": "integer",
    "int16": "integer",
    "int32": "integer",
    "int64": "integer",
    "integer": "integer",
    "long": "integer",
    "bigint": "integer",
    "tinyint": "integer",
    "smallint": "integer",
    # Unsigned integers (Polars)
    "uint8": "integer",
    "uint16": "integer",
    "uint32": "integer",
    "uint64": "integer",
    # Floats
    "float": "float",
    "float16": "float",
    "float32": "float",
    "float64": "float",
    "double": "float",
    "decimal": "float",
    # Strings
    "str": "string",
    "string": "string",
    "object": "string",
    "utf8": "string",
    "utf": "string",
    "categorical": "string",
    "category": "string",
    "enum": "string",
    "varchar": "string",
    "char": "string",
    # Boolean
    "bool": "boolean",
    "boolean": "boolean",
    # DateTime
    "datetime": "datetime",
    "datetime64": "datetime",
    "timestamp": "datetime",
    "timestamp_ntz": "datetime",
    "date": "datetime",
    "time": "datetime",
    # Complex types
    "list": "array",
    "array": "array",
    "struct": "complex",
    "dict": "complex",
    "map": "complex",
    "complex": "complex",
}


def validate(df_target: Any, expected_schema: SchemaDef) -> SchemaReport:
    """
    Validate DataFrame schema against expected schema definition.

    Args:
        df_target: DataFrame to validate (PySpark, Pandas, Polars, Dask)
        expected_schema: Schema definition with expected structure

    Returns:
        SchemaReport with validation results
    """

    require_capability(df_target, "schema_validation", "Schema validation")

    actual_cols = _extract_actual_schema(df_target)
    # On Spark ``nullable`` is the declared schema flag; elsewhere it is observed
    if not isinstance(df_target, dict) and _get_spark_fields(df_target) is None:
        _observe_missing(df_target, expected_schema.columns, actual_cols)

    report = _validate_recursive(expected_schema.columns, actual_cols)

    if expected_schema.strict_columns:
        expected_keys = {c.name for c in expected_schema.columns}
        report.extra_cols = [k for k in actual_cols.keys() if k not in expected_keys]
        if report.extra_cols:
            report.passed = False

    return report


def _validate_recursive(
    expected_cols: List[ColumnDef], actual_cols: Dict[str, dict], parent_path: str = ""
) -> SchemaReport:
    """
    Recursive validation for nested structures (Structs, Arrays).

    Args:
        expected_cols: Expected column definitions
        actual_cols: Actual extracted schema
        parent_path: Path prefix for nested fields

    Returns:
        SchemaReport with validation results
    """
    report = SchemaReport(passed=True)

    for col_def in expected_cols:
        full_path = f"{parent_path}.{col_def.name}" if parent_path else col_def.name
        actual = actual_cols.get(col_def.name)

        # Missing column check
        if not actual:
            if not col_def.is_optional:
                report.missing_cols.append(full_path)
            continue

        _check_column(col_def, actual, full_path, report)

    report.passed = not (
        report.missing_cols or report.type_errors or report.metadata_errors
    )
    return report


def _check_column(
    col_def: ColumnDef, actual: dict, full_path: str, report: SchemaReport
) -> None:
    """Add to ``report`` the errors of a column that is present."""
    # Type validation
    type_error = _type_error(col_def, actual)
    if type_error:
        report.type_errors[full_path] = type_error
        return

    # Array element type validation
    element_error = _element_type_error(col_def, actual)
    if element_error:
        report.type_errors[full_path] = element_error

    # Metadata validation
    comment_error = _comment_error(col_def, actual.get("comment", "").strip())
    if comment_error:
        report.metadata_errors[full_path] = comment_error

    # Nullability validation
    actual_nullable = actual.get("nullable", True)
    if col_def.nullable is False and actual_nullable is True:
        report.type_errors[full_path] = (
            "Schema violation: Contract requires NOT NULL, "
            "but source column allows nulls."
        )

    # Recursive validation for nested structures
    if col_def.fields:
        _check_nested(col_def.fields, actual, full_path, report)


def _type_error(col_def: ColumnDef, actual: dict) -> Optional[str]:
    """Message for a column whose type is not the expected one."""
    canon_expected = _to_canonical_type(col_def.expected_type)
    canon_actual = _to_canonical_type(actual["raw_type"])

    if canon_expected != "unknown" and canon_expected != canon_actual:
        return f"Expected {canon_expected}, got {canon_actual} ({actual['raw_type']})"
    return None


def _element_type_error(col_def: ColumnDef, actual: dict) -> Optional[str]:
    """Message for an array whose element type is not the expected one."""
    if not (col_def.element_type and actual.get("element_type")):
        return None
    expected_elem = _to_canonical_type(col_def.element_type)
    actual_elem = _to_canonical_type(actual["element_type"])
    if expected_elem == actual_elem:
        return None
    return f"Array element type mismatch: expected {expected_elem}, got {actual_elem}"


def _comment_error(col_def: ColumnDef, actual_comment: str) -> Optional[str]:
    """Message for a column comment that breaks the contract."""
    if col_def.expected_comment and col_def.expected_comment != actual_comment:
        return f"Comment mismatch. Expected: '{col_def.expected_comment}'"
    if col_def.require_comment and not actual_comment:
        return "Missing required column comment."
    return None


def _check_nested(
    fields: List[ColumnDef], actual: dict, full_path: str, report: SchemaReport
) -> None:
    """Validate the nested ``fields`` of a column against its nested schema."""
    if "nested_fields" in actual:
        child_report = _validate_recursive(
            expected_cols=fields,
            actual_cols=actual["nested_fields"],
            parent_path=full_path,
        )
        report.missing_cols.extend(child_report.missing_cols)
        report.type_errors.update(child_report.type_errors)
        report.metadata_errors.update(child_report.metadata_errors)
    elif full_path not in report.type_errors:
        report.type_errors[full_path] = (
            f"Cannot check the nested 'fields' of this contract: column type "
            f"'{actual['raw_type']}' has no nested schema that sumeh can read "
            f"(only Polars and Spark structs, or lists of them). Remove "
            f"'fields' to check the column type alone."
        )


def _to_canonical_type(raw_type: str) -> str:
    """
    Convert DataFrame dtype to canonical type.

    Supports: Pandas, Polars, PySpark, Dask, Ray dtypes.

    Args:
        raw_type: Raw dtype string from DataFrame

    Returns:
        Canonical type name (integer, float, string, etc)
    """
    raw = str(raw_type).strip().lower()
    # Try exact match first (before stripping digits)
    if raw in TYPE_MAP:
        return TYPE_MAP[raw]

    # Strip backend qualifiers such as Pandas "[pyarrow]"
    if raw.endswith("[pyarrow]"):
        raw = raw[: -len("[pyarrow]")].strip()
        if raw in TYPE_MAP:
            return TYPE_MAP[raw]

    # Parameterized or complex type prefixes:
    # datetime64[us], datetime64[us, utc], Datetime(...), Decimal(...),
    # decimal(10,2), decimal128(10,2), List(...), Array(...), Struct(...),
    # Enum(...), array<...>, struct<...>, map<...>
    prefix_match = re.match(r"^([a-z0-9_]+)\s*[\(\[<]", raw)
    if prefix_match:
        base = prefix_match.group(1)
        if base in TYPE_MAP:
            return TYPE_MAP[base]
        if base.startswith("decimal"):
            return "float"
        if base.startswith(("datetime", "timestamp")):
            return "datetime"

    # Strip brackets, ns suffix, whitespace — but keep digits for uint8/int64 etc.
    clean = re.sub(r"[\[\]()<>,\s]", "", raw.removesuffix("ns"))
    if clean.endswith("type"):
        clean = clean[:-4]
    return TYPE_MAP.get(clean, "unknown")


def _extract_list_inner(dtype_str: str) -> Optional[str]:
    """Extract inner element dtype string from ``List(...)`` or ``List[...]``."""
    if len(dtype_str) > 6 and (
        (dtype_str.startswith("List(") and dtype_str.endswith(")"))
        or (dtype_str.startswith("List[") and dtype_str.endswith("]"))
    ):
        return dtype_str[5:-1]
    return None


def _needs_missing_check(col_def: ColumnDef) -> bool:
    """Whether the contract, or one of its nested fields, sets ``nullable: False``."""
    return col_def.nullable is False or any(
        _needs_missing_check(child) for child in col_def.fields or []
    )


def _struct_values(series: Any) -> Any:
    """The structs of a Polars struct column, or of a list/array of structs."""
    if not hasattr(series.dtype, "inner"):
        return series
    import polars as pl

    series = series.drop_nulls()
    if isinstance(series.dtype, pl.Array):  # fixed size: there is no empty one
        return series.explode()
    # An empty list has no element, but ``explode`` would turn it into a null
    return series.filter(series.list.len() > 0).explode()


def _missing_checks(
    expected_cols: List[ColumnDef],
    actual_cols: Dict[str, dict],
    get_series: Callable[[str], Any],
) -> Iterator[Tuple[dict, Any]]:
    """Yield ``(actual column, its values)`` for the contracts that need the data."""
    for col_def in expected_cols:
        actual = actual_cols.get(col_def.name)
        if actual is None or not _needs_missing_check(col_def):
            continue
        series = get_series(col_def.name)
        if col_def.nullable is False:
            yield actual, series
        children = [c for c in col_def.fields or [] if _needs_missing_check(c)]
        if children and "nested_fields" in actual:
            yield from _missing_checks(
                children, actual["nested_fields"], _struct_values(series).struct.field
            )


def _observe_missing(
    obj: Any, expected_cols: List[ColumnDef], actual_cols: Dict[str, dict]
) -> None:
    """
    Set ``nullable`` from the data of a Pandas/Polars/Dask DataFrame: whether
    the column holds a missing value (null or NaN). Only the columns whose
    contract sets ``nullable: False`` are read; Dask computes them in one pass.
    """
    names = {str(col): col for col in obj.columns}
    checks = list(
        _missing_checks(expected_cols, actual_cols, lambda name: obj[names[name]])
    )
    if not checks:
        return

    if obj.__class__.__module__.startswith("dask"):
        import dask

        results = dask.compute(*[series.isna().any() for _, series in checks])
    else:
        results = [_has_missing(series) for _, series in checks]

    for (actual, _), has_missing in zip(checks, results, strict=True):
        actual["nullable"] = bool(has_missing)


def _has_missing(series: Any) -> bool:
    """Whether a Pandas or Polars series holds a null or a NaN."""
    if not hasattr(series, "null_count"):  # Pandas: isna() includes NaN
        return bool(series.isna().any())
    if series.null_count() > 0:
        return True
    return series.dtype.is_float() and bool(series.is_nan().any())


def _extract_df_field_data(dtype: Any) -> Dict[str, Any]:
    """Build actual schema metadata for a Pandas/Polars/Dask column or nested dtype."""
    dtype_str = str(dtype)
    field_data: Dict[str, Any] = {
        "raw_type": dtype_str,
        "comment": "",
        # Unknown from the dtype alone: see _observe_missing
        "nullable": True,
    }

    if hasattr(dtype, "inner") and dtype.inner is not None:
        field_data["element_type"] = str(dtype.inner)
        inner_fields = getattr(dtype.inner, "fields", None)
        if isinstance(inner_fields, list):
            field_data["nested_fields"] = {
                f.name: _extract_df_field_data(f.dtype) for f in inner_fields
            }
    elif isinstance(getattr(dtype, "fields", None), list):
        field_data["nested_fields"] = {
            f.name: _extract_df_field_data(f.dtype) for f in dtype.fields
        }
    else:
        inner = _extract_list_inner(dtype_str)
        if inner:
            field_data["element_type"] = inner

    return field_data


def _extract_df_schema_entry(dtype: Any) -> Dict[str, Any]:
    """Build SchemaDef dict entry for a Pandas/Polars/Dask column or nested dtype."""
    dtype_str = str(dtype)
    field_data: Dict[str, Any] = {"type": _to_canonical_type(dtype_str)}

    if hasattr(dtype, "inner") and dtype.inner is not None:
        field_data["element_type"] = _to_canonical_type(str(dtype.inner))
        inner_fields = getattr(dtype.inner, "fields", None)
        if isinstance(inner_fields, list):
            field_data["fields"] = {
                f.name: _extract_df_schema_entry(f.dtype) for f in inner_fields
            }
    elif isinstance(getattr(dtype, "fields", None), list):
        field_data["fields"] = {
            f.name: _extract_df_schema_entry(f.dtype) for f in dtype.fields
        }
    else:
        inner = _extract_list_inner(dtype_str)
        if inner:
            field_data["element_type"] = _to_canonical_type(inner)

    return field_data


def _get_spark_fields(obj: Any) -> Optional[List[Any]]:
    """Return Spark StructField list for a PySpark DataFrame or StructType."""
    if hasattr(obj, "schema") and hasattr(obj.schema, "fields"):
        return list(obj.schema.fields)
    if hasattr(obj, "simpleString") and isinstance(getattr(obj, "fields", None), list):
        return list(obj.fields)
    return None


def _extract_spark_field_data(field: Any) -> Dict[str, Any]:
    """Build actual schema metadata for a Spark StructField."""
    dtype = field.dataType
    field_data: Dict[str, Any] = {
        "raw_type": dtype.simpleString(),
        "comment": (
            field.metadata.get("comment", "") if hasattr(field, "metadata") else ""
        ),
        "nullable": field.nullable,
    }

    # Extract array element type
    if hasattr(dtype, "elementType"):
        field_data["element_type"] = dtype.elementType.simpleString()

    # Extract nested struct fields
    if hasattr(dtype, "fields"):
        field_data["nested_fields"] = _extract_actual_schema(dtype)
    elif hasattr(dtype, "elementType") and hasattr(dtype.elementType, "fields"):
        field_data["nested_fields"] = _extract_actual_schema(dtype.elementType)

    return field_data


def _extract_actual_schema(obj: Any) -> Dict[str, dict]:
    """
    Extract schema from DataFrame object.

    Supports: PySpark, Pandas, Polars, Dask DataFrames.

    Args:
        obj: DataFrame object or dict (for testing)

    Returns:
        Dictionary mapping column names to schema info

    Raises:
        TypeError: If object type is not supported
    """
    # Dict (for testing/mocking)
    if isinstance(obj, dict):
        return {
            str(k): {"raw_type": str(v), "comment": "", "nullable": True}
            for k, v in obj.items()
        }

    # PySpark DataFrame or StructType
    spark_fields = _get_spark_fields(obj)
    if spark_fields is not None:
        return {f.name: _extract_spark_field_data(f) for f in spark_fields}

    # Pandas / Polars / Dask DataFrame
    if hasattr(obj, "dtypes") and hasattr(obj, "columns"):
        return {str(c): _extract_df_field_data(obj[c].dtype) for c in obj.columns}

    # Unsupported type
    supported_types = (
        "PySpark DataFrame, Pandas DataFrame, Polars DataFrame, Dask DataFrame, or dict"
    )
    raise TypeError(
        f"Cannot extract schema from {type(obj).__name__}. "
        f"Supported types: {supported_types}"
    )


def _extract_spark_schema_entry(field: Any) -> Dict[str, Any]:
    """Build SchemaDef dict entry for a Spark StructField."""
    dtype = field.dataType
    field_data: Dict[str, Any] = {
        "type": _to_canonical_type(dtype.simpleString()),
        "nullable": field.nullable,
    }

    comment = field.metadata.get("comment", "") if hasattr(field, "metadata") else ""
    if comment:
        field_data["expected_comment"] = comment
        field_data["require_comment"] = True

    # Extract array element type
    if hasattr(dtype, "elementType"):
        field_data["element_type"] = _to_canonical_type(
            dtype.elementType.simpleString()
        )

    # Extract nested fields
    if hasattr(dtype, "fields"):
        field_data["fields"] = _schema_entries(dtype)
    elif hasattr(dtype, "elementType") and hasattr(dtype.elementType, "fields"):
        field_data["fields"] = _schema_entries(dtype.elementType)
        field_data["type"] = "array"

    return field_data


def _schema_entries(obj: Any) -> Dict[str, Any]:
    """SchemaDef dict of a DataFrame, a Spark StructType or a dict."""
    # Dict (for testing)
    if isinstance(obj, dict):
        return {str(k): {"type": _to_canonical_type(str(v))} for k, v in obj.items()}

    # PySpark DataFrame or StructType
    spark_fields = _get_spark_fields(obj)
    if spark_fields is not None:
        return {f.name: _extract_spark_schema_entry(f) for f in spark_fields}

    # Pandas / Polars / Dask
    if hasattr(obj, "dtypes") and hasattr(obj, "columns"):
        return {str(c): _extract_df_schema_entry(obj[c].dtype) for c in obj.columns}

    # Unsupported type
    supported_types = (
        "PySpark DataFrame, Pandas DataFrame, Polars DataFrame, Dask DataFrame, or dict"
    )
    raise TypeError(
        f"Cannot extract schema from {type(obj).__name__}. "
        f"Supported types: {supported_types}"
    )


def extract_schema(obj: Any, as_json: bool = False) -> Dict[str, Any] | str:
    """
    Extract schema from DataFrame and convert to SchemaDef format.

    Args:
        obj: DataFrame object
        as_json: If True, return JSON string instead of dict

    Returns:
        Schema definition as dict or JSON string

    Raises:
        TypeError: If object type is not supported
    """
    extracted = _schema_entries(obj)
    return json.dumps(extracted, indent=2) if as_json else extracted
