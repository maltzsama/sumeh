"""
Tests for sumeh/core/services/schema/

Covers:
- models: ColumnDef, SchemaDef, SchemaReport
- validator: _to_canonical_type, _extract_actual_schema, validate, extract_schema
"""

import datetime as dt
import decimal
import json
from types import SimpleNamespace

import pandas as pd
import pytest

from sumeh.core.services.schema.models import ColumnDef, SchemaDef, SchemaReport
from sumeh.core.services.schema.validator import (
    _to_canonical_type,
    _extract_actual_schema,
    validate,
    extract_schema,
)

# ColumnDef


class TestColumnDef:

    def test_basic_instantiation(self):
        col = ColumnDef(name="email", expected_type="string")
        assert col.name == "email"
        assert col.expected_type == "string"

    def test_defaults(self):
        col = ColumnDef(name="email", expected_type="string")
        assert col.is_optional is False
        assert col.nullable is True
        assert col.element_type is None
        assert col.require_comment is False
        assert col.expected_comment is None
        assert col.fields is None

    def test_from_dict_string_shorthand(self):
        col = ColumnDef.from_dict("email", "string")
        assert col.name == "email"
        assert col.expected_type == "string"

    def test_from_dict_full_props(self):
        props = {
            "type": "integer",
            "is_optional": True,
            "nullable": False,
            "require_comment": True,
            "expected_comment": "User age",
        }
        col = ColumnDef.from_dict("age", props)
        assert col.expected_type == "integer"
        assert col.is_optional is True
        assert col.nullable is False
        assert col.require_comment is True
        assert col.expected_comment == "User age"

    def test_from_dict_default_type_is_string(self):
        col = ColumnDef.from_dict("notes", {})
        assert col.expected_type == "string"

    def test_from_dict_nested_fields(self):
        props = {
            "type": "complex",
            "fields": {
                "street": "string",
                "city": "string",
            },
        }
        col = ColumnDef.from_dict("address", props)
        assert col.fields is not None
        assert len(col.fields) == 2
        names = {f.name for f in col.fields}
        assert "street" in names
        assert "city" in names

    def test_from_dict_element_type(self):
        col = ColumnDef.from_dict("tags", {"type": "array", "element_type": "string"})
        assert col.element_type == "string"


# SchemaDef


class TestSchemaDef:

    def test_from_dict_creates_columns(self):
        schema = SchemaDef.from_dict({"email": "string", "age": "integer"})
        assert len(schema.columns) == 2

    def test_from_dict_column_names(self):
        schema = SchemaDef.from_dict({"email": "string", "age": "integer"})
        names = {c.name for c in schema.columns}
        assert "email" in names
        assert "age" in names

    def test_strict_false_by_default(self):
        schema = SchemaDef.from_dict({"email": "string"})
        assert schema.strict_columns is False

    def test_strict_true_when_passed(self):
        schema = SchemaDef.from_dict({"email": "string"}, strict=True)
        assert schema.strict_columns is True


# SchemaReport


class TestSchemaReport:

    def test_passed_report(self):
        report = SchemaReport(passed=True)
        assert report.passed is True
        assert bool(report) is True

    def test_failed_report(self):
        report = SchemaReport(passed=False, missing_cols=["email"])
        assert report.passed is False
        assert bool(report) is False

    def test_to_dict_keys(self):
        report = SchemaReport(passed=True)
        d = report.to_dict()
        for key in [
            "passed",
            "missing_columns",
            "type_errors",
            "metadata_errors",
            "extra_columns",
            "total_issues",
        ]:
            assert key in d

    def test_to_dict_total_issues_correct(self):
        report = SchemaReport(
            passed=False,
            missing_cols=["col_a"],
            type_errors={"col_b": "Expected integer, got string"},
            metadata_errors={"col_c": "Missing comment"},
            extra_cols=["col_d", "col_e"],
        )
        assert report.to_dict()["total_issues"] == 5

    def test_to_dict_total_issues_zero_on_pass(self):
        report = SchemaReport(passed=True)
        assert report.to_dict()["total_issues"] == 0

    def test_repr_passed(self):
        report = SchemaReport(passed=True)
        assert "PASSED" in repr(report)

    def test_repr_failed(self):
        report = SchemaReport(passed=False, missing_cols=["col_a"])
        assert "FAILED" in repr(report)

    def test_defaults_are_empty(self):
        report = SchemaReport(passed=True)
        assert report.missing_cols == []
        assert report.type_errors == {}
        assert report.metadata_errors == {}
        assert report.extra_cols == []


# _to_canonical_type


class TestToCanonicalType:

    @pytest.mark.parametrize(
        "raw,expected",
        [
            ("int64", "integer"),
            ("int32", "integer"),
            ("int8", "integer"),
            ("Int64", "integer"),
            ("uint8", "integer"),
            ("uint64", "integer"),
            ("float64", "float"),
            ("float32", "float"),
            ("double", "float"),
            ("decimal", "float"),
            ("object", "string"),
            ("str", "string"),
            ("string", "string"),
            ("utf8", "string"),
            ("bool", "boolean"),
            ("boolean", "boolean"),
            ("datetime64", "datetime"),
            ("timestamp", "datetime"),
            ("date", "datetime"),
            ("array", "array"),
            ("struct", "complex"),
            ("complex", "complex"),
            ("category", "string"),
            ("timestamp_ntz", "datetime"),
            ("datetime64[us]", "datetime"),
            ("datetime64[us, UTC]", "datetime"),
            ("Datetime(time_unit='us', time_zone=None)", "datetime"),
            ("Datetime(time_unit='ns', time_zone='UTC')", "datetime"),
            ("Decimal(precision=38, scale=1)", "float"),
            ("List(Int64)", "array"),
            ("List(List(Int64))", "array"),
            ("Array(Int64, shape=(2,))", "array"),
            ("Struct({'a': Int64})", "complex"),
            ("Enum(categories=['a', 'b'])", "string"),
            ("decimal(10,2)", "float"),
            ("array<int>", "array"),
            ("struct<a:int>", "complex"),
            ("map<string,int>", "complex"),
            ("decimal128(10, 2)[pyarrow]", "float"),
            ("int64[pyarrow]", "integer"),
            ("totally_unknown_type", "unknown"),
        ],
    )
    def test_canonical_mapping(self, raw, expected):
        assert _to_canonical_type(raw) == expected


# _extract_actual_schema


class TestExtractActualSchema:

    def test_dict_input(self):
        d = {"email": "string", "age": "int64"}
        result = _extract_actual_schema(d)
        assert "email" in result
        assert "age" in result
        assert result["email"]["raw_type"] == "string"

    def test_dict_nullable_true(self):
        result = _extract_actual_schema({"email": "string"})
        assert result["email"]["nullable"] is True

    def test_pandas_df(self):
        df = pd.DataFrame({"email": ["a@a.com"], "age": [25]})
        result = _extract_actual_schema(df)
        assert "email" in result
        assert "age" in result

    def test_pandas_raw_type_present(self):
        df = pd.DataFrame({"age": [25]})
        result = _extract_actual_schema(df)
        assert "raw_type" in result["age"]

    def test_unsupported_type_raises(self):
        with pytest.raises(TypeError, match="Cannot extract schema"):
            _extract_actual_schema(42)

    def test_unsupported_type_raises_on_string(self):
        with pytest.raises(TypeError, match="Cannot extract schema"):
            _extract_actual_schema("not_a_df")


# validate()


class TestValidate:

    def test_all_columns_correct_type(self):
        df = pd.DataFrame(
            {
                "user_id": [1, 2, 3],
                "email": ["a@a.com", "b@b.com", "c@c.com"],
            }
        )
        schema = SchemaDef.from_dict({"user_id": "integer", "email": "string"})
        report = validate(df, schema)
        assert report.passed is True

    def test_missing_required_column(self):
        df = pd.DataFrame({"user_id": [1, 2, 3]})
        schema = SchemaDef.from_dict({"user_id": "integer", "email": "string"})
        report = validate(df, schema)
        assert report.passed is False
        assert "email" in report.missing_cols

    def test_optional_missing_column_passes(self):
        df = pd.DataFrame({"user_id": [1, 2, 3]})
        schema = SchemaDef.from_dict(
            {
                "user_id": "integer",
                "email": {"type": "string", "is_optional": True},
            }
        )
        report = validate(df, schema)
        assert report.passed is True
        assert "email" not in report.missing_cols

    def test_type_mismatch_detected(self):
        df = pd.DataFrame({"age": ["twenty", "thirty"]})  # string, not integer
        schema = SchemaDef.from_dict({"age": "integer"})
        report = validate(df, schema)
        assert report.passed is False
        assert "age" in report.type_errors

    def test_strict_mode_detects_extra_columns(self):
        df = pd.DataFrame({"user_id": [1], "email": ["a@a.com"], "extra_col": ["x"]})
        schema = SchemaDef.from_dict(
            {"user_id": "integer", "email": "string"}, strict=True
        )
        report = validate(df, schema)
        assert report.passed is False
        assert "extra_col" in report.extra_cols

    def test_non_strict_mode_ignores_extra_columns(self):
        df = pd.DataFrame({"user_id": [1], "email": ["a@a.com"], "extra_col": ["x"]})
        schema = SchemaDef.from_dict(
            {"user_id": "integer", "email": "string"}, strict=False
        )
        report = validate(df, schema)
        assert report.passed is True

    def test_returns_schema_report(self):
        df = pd.DataFrame({"user_id": [1]})
        schema = SchemaDef.from_dict({"user_id": "integer"})
        report = validate(df, schema)
        assert isinstance(report, SchemaReport)

    def test_multiple_missing_columns(self):
        df = pd.DataFrame({"user_id": [1]})
        schema = SchemaDef.from_dict(
            {
                "user_id": "integer",
                "email": "string",
                "age": "integer",
            }
        )
        report = validate(df, schema)
        assert "email" in report.missing_cols
        assert "age" in report.missing_cols


# extract_schema()


class TestExtractSchema:

    def test_pandas_returns_dict(self):
        df = pd.DataFrame({"age": [25], "email": ["a@a.com"]})
        result = extract_schema(df)
        assert isinstance(result, dict)

    def test_pandas_column_names_present(self):
        df = pd.DataFrame({"age": [25], "email": ["a@a.com"]})
        result = extract_schema(df)
        assert "age" in result
        assert "email" in result

    def test_pandas_type_key_present(self):
        df = pd.DataFrame({"age": [25]})
        result = extract_schema(df)
        assert "type" in result["age"]

    def test_pandas_integer_type(self):
        df = pd.DataFrame({"age": pd.array([25, 30], dtype="int64")})
        result = extract_schema(df)
        assert result["age"]["type"] == "integer"

    def test_pandas_string_type(self):
        df = pd.DataFrame({"email": ["a@a.com"]})
        result = extract_schema(df)
        assert result["email"]["type"] == "string"

    def test_as_json_returns_string(self):
        df = pd.DataFrame({"age": [25]})
        result = extract_schema(df, as_json=True)
        assert isinstance(result, str)

    def test_as_json_is_valid_json(self):
        df = pd.DataFrame({"age": [25], "email": ["a@a.com"]})
        result = extract_schema(df, as_json=True)
        parsed = json.loads(result)
        assert "age" in parsed
        assert "email" in parsed

    def test_dict_input(self):
        result = extract_schema({"email": "string", "age": "int64"})
        assert "email" in result
        assert "age" in result

    def test_unsupported_type_raises(self):
        with pytest.raises(TypeError, match="Cannot extract schema"):
            extract_schema(42)


class TestExtendedDtypesAndRoundTrip:
    def test_pandas_datetime_tz_and_category_validate_and_roundtrip(self):
        df = pd.DataFrame(
            {
                "dt": [pd.Timestamp("2024-01-01")],
                "tz": [pd.Timestamp("2024-01-01", tz="UTC")],
                "cat": pd.Categorical(["a"]),
            }
        )
        schema = SchemaDef.from_dict(
            {"dt": "datetime", "tz": "timestamp", "cat": "string"}
        )
        report = validate(df, schema)
        assert report.passed is True, report.type_errors

        extracted = extract_schema(df)
        assert all(meta["type"] != "unknown" for meta in extracted.values())
        assert validate(df, SchemaDef.from_dict(extracted)).passed is True

    def test_polars_datetime_decimal_list_struct_validate_and_roundtrip(self):
        pl = pytest.importorskip("polars")
        df = pl.DataFrame(
            {
                "dt": [dt.datetime(2024, 1, 1)],
                "dec": [decimal.Decimal("1.5")],
                "lst": [[1, 2]],
                "st": [{"a": 1}],
            }
        )
        schema = SchemaDef.from_dict(
            {
                "dt": "datetime",
                "dec": "decimal",
                "lst": {"type": "list", "element_type": "int"},
                "st": "struct",
            }
        )
        report = validate(df, schema)
        assert report.passed is True, report.type_errors

        extracted = extract_schema(df)
        assert all(meta["type"] != "unknown" for meta in extracted.values())
        assert extracted["lst"]["element_type"] == "integer"
        assert extracted["st"]["fields"] == {"a": {"type": "integer"}}
        assert validate(df, SchemaDef.from_dict(extracted)).passed is True

    def test_polars_list_element_type_mismatch_fails(self):
        pl = pytest.importorskip("polars")
        df = pl.DataFrame({"lst": [[1, 2]]})
        schema = SchemaDef.from_dict(
            {"lst": {"type": "list", "element_type": "string"}}
        )
        report = validate(df, schema)
        assert report.passed is False
        assert "lst" in report.type_errors
        assert "Array element type mismatch" in report.type_errors["lst"]

    def test_spark_type_strings_validate_and_roundtrip(self, monkeypatch):
        class _SparkType:
            def __init__(self, simple: str, element_type=None, fields=None):
                self._simple = simple
                if element_type is not None:
                    self.elementType = element_type
                if fields is not None:
                    self.fields = fields

            def simpleString(self) -> str:
                return self._simple

        class _SparkField:
            def __init__(self, name: str, data_type, nullable: bool = True):
                self.name = name
                self.dataType = data_type
                self.nullable = nullable
                self.metadata: dict = {}

        class _SparkSchema:
            def __init__(self, fields):
                self.fields = fields

        class _MockSparkDF:
            rdd = object()

            def __init__(self, fields):
                self.schema = _SparkSchema(fields)

        sdf = _MockSparkDF(
            [
                _SparkField("dec", _SparkType("decimal(10,2)"), nullable=False),
                _SparkField(
                    "arr", _SparkType("array<int>", element_type=_SparkType("int"))
                ),
                _SparkField(
                    "st",
                    _SparkType(
                        "struct<a:int>",
                        fields=[_SparkField("a", _SparkType("int"), nullable=False)],
                    ),
                ),
                _SparkField("mp", _SparkType("map<string,int>")),
                _SparkField("ts", _SparkType("timestamp_ntz")),
            ]
        )

        extracted = extract_schema(sdf)
        assert all(meta["type"] != "unknown" for meta in extracted.values())
        assert extracted["dec"]["type"] == "float"
        assert extracted["arr"]["type"] == "array"
        assert extracted["arr"]["element_type"] == "integer"
        assert extracted["st"]["type"] == "complex"
        assert extracted["st"]["fields"]["a"]["type"] == "integer"
        assert extracted["mp"]["type"] == "complex"
        assert extracted["ts"]["type"] == "datetime"
        monkeypatch.setattr(
            "sumeh.core.services.schema.validator.require_capability",
            lambda *args, **kwargs: None,
        )
        assert validate(sdf, SchemaDef.from_dict(extracted)).passed is True


class TestNullabilityAndNestedContracts:
    def test_nullable_false_pandas(self):
        df_ok = pd.DataFrame(
            {
                "a": [1, 2],
                "dt": [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")],
            }
        )
        schema = SchemaDef.from_dict(
            {
                "a": {"type": "integer", "nullable": False},
                "dt": {"type": "datetime", "nullable": False},
            }
        )
        assert validate(df_ok, schema).passed is True

        df_null = pd.DataFrame(
            {"a": [1, None], "dt": [pd.Timestamp("2024-01-01"), pd.NaT]}
        )
        report = validate(df_null, schema)
        assert report.passed is False
        assert "a" in report.type_errors
        assert "dt" in report.type_errors

    def test_nullable_false_polars(self):
        pl = pytest.importorskip("polars")
        schema = SchemaDef.from_dict({"a": {"type": "integer", "nullable": False}})
        assert validate(pl.DataFrame({"a": [1, 2]}), schema).passed is True

        report = validate(pl.DataFrame({"a": [1, None]}), schema)
        assert report.passed is False
        assert "a" in report.type_errors

    def test_nullable_false_dask(self):
        dd = pytest.importorskip("dask.dataframe")
        schema = SchemaDef.from_dict({"a": {"type": "integer", "nullable": False}})
        ddf_ok = dd.from_pandas(pd.DataFrame({"a": [1, 2]}), npartitions=2)
        assert validate(ddf_ok, schema).passed is True

        ddf_null = dd.from_pandas(pd.DataFrame({"a": [1.0, None]}), npartitions=2)
        schema_float = SchemaDef.from_dict({"a": {"type": "float", "nullable": False}})
        report = validate(ddf_null, schema_float)
        assert report.passed is False
        assert "a" in report.type_errors

    def test_polars_struct_nested_missing_and_mistyped_fields(self):
        pl = pytest.importorskip("polars")
        df = pl.DataFrame({"st": [{"a": 1, "sub": {"x": "ok"}}]})

        # Valid nested contract
        ok_schema = SchemaDef.from_dict(
            {
                "st": {
                    "type": "struct",
                    "fields": {
                        "a": {"type": "integer", "nullable": False},
                        "sub": {"type": "struct", "fields": {"x": "string"}},
                    },
                }
            }
        )
        assert validate(df, ok_schema).passed is True

        # Missing nested field (even when parent type is 'unknown')
        missing_schema = SchemaDef.from_dict(
            {"st": {"type": "unknown", "fields": {"a": "integer", "zz": "integer"}}}
        )
        missing_report = validate(df, missing_schema)
        assert missing_report.passed is False
        assert "st.zz" in missing_report.missing_cols

        # Mistyped nested field
        mistyped_schema = SchemaDef.from_dict(
            {"st": {"type": "struct", "fields": {"a": "string"}}}
        )
        mistyped_report = validate(df, mistyped_schema)
        assert mistyped_report.passed is False
        assert "st.a" in mistyped_report.type_errors

        # Null inside nested struct fails nullable=False
        df_null_nested = pl.DataFrame({"st": [{"a": 1}, None]})
        null_report = validate(
            df_null_nested,
            SchemaDef.from_dict(
                {
                    "st": {
                        "type": "struct",
                        "fields": {"a": {"type": "integer", "nullable": False}},
                    }
                }
            ),
        )
        assert null_report.passed is False
        assert "st.a" in null_report.type_errors

    def test_nested_contract_on_non_struct_column_fails(self):
        df = pd.DataFrame({"st": [{"a": 1}]})
        schema = SchemaDef.from_dict(
            {"st": {"type": "unknown", "fields": {"a": "integer"}}}
        )
        report = validate(df, schema)
        assert report.passed is False
        assert "st" in report.type_errors


class TestObservedNullability:
    @staticmethod
    def _not_null(*columns, type_="float"):
        return SchemaDef.from_dict(
            {c: {"type": type_, "nullable": False} for c in columns}
        )

    def test_nan_is_missing_on_pandas(self):
        df = pd.DataFrame({"a": [1.0, float("nan")]})
        assert "a" in validate(df, self._not_null("a")).type_errors

    def test_nan_is_missing_on_polars(self):
        pl = pytest.importorskip("polars")
        df = pl.DataFrame({"a": [1.0, float("nan")]}, nan_to_null=False)
        assert df["a"].null_count() == 0
        assert "a" in validate(df, self._not_null("a")).type_errors

    def test_nan_is_missing_on_dask(self):
        dd = pytest.importorskip("dask.dataframe")
        df = dd.from_pandas(pd.DataFrame({"a": [1.0, float("nan")]}), npartitions=2)
        assert "a" in validate(df, self._not_null("a")).type_errors

    def test_nan_is_missing_in_a_polars_struct_field(self):
        pl = pytest.importorskip("polars")
        df = pl.DataFrame({"st": [{"x": float("nan")}]})
        schema = SchemaDef.from_dict(
            {
                "st": {
                    "type": "struct",
                    "fields": {"x": {"type": "float", "nullable": False}},
                }
            }
        )
        assert "st.x" in validate(df, schema).type_errors

    @pytest.mark.parametrize("frame", ["pandas", "polars"])
    def test_empty_frame_satisfies_not_null(self, frame):
        lib = pytest.importorskip(frame)
        df = lib.DataFrame({"a": [1.0]}).head(0)
        assert validate(df, self._not_null("a")).passed is True

    @pytest.mark.parametrize("frame", ["pandas", "polars"])
    def test_only_not_null_columns_are_read(self, frame, monkeypatch):
        lib = pytest.importorskip(frame)
        read = []

        def has_missing(series):
            read.append(series.name)
            return False

        monkeypatch.setattr(
            "sumeh.core.services.schema.validator._has_missing", has_missing
        )
        df = lib.DataFrame({"a": [1], "b": [2]})

        assert validate(df, SchemaDef.from_dict({"a": "int", "b": "int"})).passed
        extract_schema(df)
        assert read == []

        schema = SchemaDef.from_dict(
            {"a": {"type": "int", "nullable": False}, "b": "int"}
        )
        assert validate(df, schema).passed
        assert read == ["a"]

    def test_dask_computes_nothing_unless_needed_and_then_once(self):
        dask = pytest.importorskip("dask")
        dd = pytest.importorskip("dask.dataframe")
        df = dd.from_pandas(
            pd.DataFrame({"a": [1.0, 2.0], "b": [1.0, None], "c": [1.0, 2.0]}),
            npartitions=2,
        )
        computes = []

        def scheduler(graph, keys, **kwargs):
            computes.append(keys)
            return dask.get(graph, keys)

        with dask.config.set(scheduler=scheduler):
            plain = SchemaDef.from_dict({"a": "float", "b": "float"})
            assert validate(df, plain).passed
            assert computes == []

            report = validate(df, self._not_null("a", "b", "c"))

        assert list(report.type_errors) == ["b"]
        assert len(computes) == 1


class TestNestedListsOfStructs:
    CONTRACT = SchemaDef.from_dict(
        {
            "l": {
                "type": "array",
                "fields": {"a": {"type": "int", "nullable": False}},
            }
        }
    )

    @pytest.mark.parametrize("fixed", [False, True])
    def test_not_null_field_passes_without_nulls(self, fixed):
        pl = pytest.importorskip("polars")
        struct = pl.Struct({"a": pl.Int64})
        dtype = pl.Array(struct, 1) if fixed else pl.List(struct)
        rows = [[{"a": 1}], None]
        if not fixed:
            rows.append([])  # no element, so nothing is missing
        df = pl.DataFrame({"l": pl.Series(rows, dtype=dtype)})
        report = validate(df, self.CONTRACT)
        assert report.passed is True, report.type_errors

    @pytest.mark.parametrize("element", [{"a": None}, None])
    def test_not_null_field_fails_with_a_null(self, element):
        pl = pytest.importorskip("polars")
        df = pl.DataFrame({"l": [[{"a": 1}, element]]})
        assert "l.a" in validate(df, self.CONTRACT).type_errors


def test_fields_without_nested_schema_names_the_fix():
    df = pd.DataFrame({"st": [{"a": 1}]})
    schema = SchemaDef.from_dict({"st": {"type": "string", "fields": {"a": "integer"}}})
    message = validate(df, schema).type_errors["st"]
    assert "'fields'" in message
    assert "Remove 'fields'" in message


def test_categorical_with_non_string_categories_is_a_string():
    df = pd.DataFrame({"c": pd.Categorical([1, 2])})
    assert validate(df, SchemaDef.from_dict({"c": "category"})).passed
    assert extract_schema(df) == {"c": {"type": "string"}}


@pytest.mark.parametrize(
    "contract, message",
    [
        ({"require_comment": True}, "Missing required column comment."),
        ({"expected_comment": "Name"}, "Comment mismatch. Expected: 'Name'"),
    ],
)
def test_column_comment_contract(contract, message):
    df = pd.DataFrame({"name": ["a"]})
    schema = SchemaDef.from_dict({"name": {"type": "string", **contract}})
    assert validate(df, schema).metadata_errors == {"name": message}


def test_spark_array_of_structs_is_validated(monkeypatch):
    # PySpark itself is not needed to read the schema
    monkeypatch.setattr(
        "sumeh.core.services.schema.validator.require_capability",
        lambda *args, **kwargs: None,
    )

    def dtype(simple, **attrs):
        return SimpleNamespace(simpleString=lambda: simple, **attrs)

    def field(name, data_type):
        return SimpleNamespace(name=name, dataType=data_type, nullable=True)

    struct = dtype("struct<a:int>", fields=[field("a", dtype("int"))])
    items = field("items", dtype("array<struct<a:int>>", elementType=struct))
    df = SimpleNamespace(schema=SimpleNamespace(fields=[items]))
    contract = {"items": {"type": "array", "fields": {"a": "string"}}}
    report = validate(df, SchemaDef.from_dict(contract))
    assert report.type_errors == {"items.a": "Expected string, got integer (int)"}
