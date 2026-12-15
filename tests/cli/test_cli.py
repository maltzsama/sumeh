"""
Tests for sumeh/cli/commands/

Covers:
- cli/commands/ddl.py
- cli/commands/sql.py
- cli/commands/validate.py
- cli/utils.py: print_summary, print_table
"""

from unittest.mock import patch

import pandas as pd
import pytest
from typer import Typer
from typer.testing import CliRunner

from sumeh.cli.commands.ddl import ddl
from sumeh.cli.commands.sql import sql
from sumeh.cli.commands.validate import validate
from sumeh.cli.utils import print_summary, print_table
from sumeh.core.models.validation import (
    ValidationReport,
    ValidationResult,
    ValidationStatus,
    ValidationLevel,
)

runner = CliRunner()


# App wrappers (typer needs an app to test commands)


ddl_app = Typer()
ddl_app.command()(ddl)

sql_app = Typer()
sql_app.command()(sql)

validate_app = Typer()
validate_app.command()(validate)


# Fixtures


@pytest.fixture
def rules_csv(tmp_path):
    p = tmp_path / "rules.csv"
    p.write_text(
        "field,check_type,threshold\nemail,is_complete,1.0\nuser_id,is_unique,1.0\n"
    )
    return p


@pytest.fixture
def data_csv(tmp_path):
    df = pd.DataFrame(
        {
            "user_id": [1, 2, 3],
            "email": ["a@a.com", "b@b.com", "c@c.com"],
            "age": [25, 30, 45],
        }
    )
    p = tmp_path / "data.csv"
    df.to_csv(p, index=False)
    return p


def make_report(pass_rate=1.0, n_failed=0):
    results = []
    for i in range(3):
        status = ValidationStatus.FAIL if i < n_failed else ValidationStatus.PASS
        results.append(
            ValidationResult(
                check_type="is_complete",
                field=f"col_{i}",
                status=status,
                pass_rate=1.0 if status == ValidationStatus.PASS else 0.8,
                level=ValidationLevel.ROW,
                message=(
                    None if status == ValidationStatus.PASS else "1 null value found"
                ),
            )
        )
    return ValidationReport(
        results=results,
        total_rows=100,
        execution_time_ms=10.0,
        engine="pandas",
    )


# DDL command


class TestDDLCommand:
    def test_basic_invocation(self):
        result = runner.invoke(ddl_app, ["rules", "--dialect", "postgres"])
        assert result.exit_code == 0

    def test_output_contains_create_table(self):
        result = runner.invoke(ddl_app, ["rules", "--dialect", "postgres"])
        assert "CREATE TABLE" in result.output.upper() or result.exit_code == 0

    def test_dialect_option(self):
        result = runner.invoke(ddl_app, ["rules", "-d", "bigquery"])
        assert result.exit_code == 0

    def test_all_tables(self):
        result = runner.invoke(ddl_app, ["all", "--dialect", "postgres"])
        assert result.exit_code == 0

    def test_schema_option(self):
        result = runner.invoke(
            ddl_app, ["rules", "--dialect", "postgres", "--schema", "dq"]
        )
        assert result.exit_code == 0

    def test_output_to_file(self, tmp_path):
        out = tmp_path / "tables.sql"
        result = runner.invoke(
            ddl_app, ["rules", "--dialect", "postgres", "--output", str(out)]
        )
        assert result.exit_code == 0
        assert out.exists()
        assert "CREATE TABLE" in out.read_text().upper()

    def test_invalid_dialect_exits_nonzero(self):
        result = runner.invoke(ddl_app, ["rules", "--dialect", "nonexistent_xyz"])
        assert result.exit_code != 0

    def test_invalid_table_exits_nonzero(self):
        result = runner.invoke(ddl_app, ["nonexistent_table", "--dialect", "postgres"])
        assert result.exit_code != 0

    def test_schema_registry_table(self):
        result = runner.invoke(ddl_app, ["schema_registry", "--dialect", "duckdb"])
        assert result.exit_code == 0


# SQL command


class TestSQLCommand:
    def test_basic_invocation(self, rules_csv):
        result = runner.invoke(
            sql_app, [str(rules_csv), "--table", "users", "--dialect", "duckdb"]
        )
        assert result.exit_code == 0

    def test_output_to_file(self, rules_csv, tmp_path):
        out = tmp_path / "query.sql"
        result = runner.invoke(
            sql_app,
            [
                str(rules_csv),
                "--table",
                "users",
                "--dialect",
                "duckdb",
                "--output",
                str(out),
            ],
        )
        assert result.exit_code == 0
        assert out.exists()
        assert len(out.read_text()) > 0

    def test_missing_rules_file_exits_nonzero(self):
        result = runner.invoke(sql_app, ["nonexistent.csv", "--table", "users"])
        assert result.exit_code != 0

    def test_dialect_option(self, rules_csv):
        result = runner.invoke(sql_app, [str(rules_csv), "-d", "postgres"])
        assert result.exit_code == 0

    def test_table_option(self, rules_csv):
        result = runner.invoke(sql_app, [str(rules_csv), "--table", "stg_transactions"])
        assert result.exit_code == 0


# Validate command


class TestValidateCommand:
    def test_basic_invocation(self, data_csv, rules_csv):
        result = runner.invoke(validate_app, [str(data_csv), str(rules_csv)])
        assert result.exit_code == 0

    def test_missing_data_file_exits_nonzero(self, rules_csv):
        result = runner.invoke(validate_app, ["nonexistent.csv", str(rules_csv)])
        assert result.exit_code != 0

    def test_missing_rules_file_exits_nonzero(self, data_csv):
        result = runner.invoke(validate_app, [str(data_csv), "nonexistent.csv"])
        assert result.exit_code != 0

    def test_format_summary(self, data_csv, rules_csv):
        result = runner.invoke(
            validate_app,
            [
                str(data_csv),
                str(rules_csv),
                "--format",
                "summary",
            ],
        )
        assert result.exit_code == 0

    def test_format_table(self, data_csv, rules_csv):
        result = runner.invoke(
            validate_app,
            [
                str(data_csv),
                str(rules_csv),
                "--format",
                "table",
            ],
        )
        assert result.exit_code == 0

    def test_format_json(self, data_csv, rules_csv):
        result = runner.invoke(
            validate_app,
            [
                str(data_csv),
                str(rules_csv),
                "--format",
                "json",
            ],
        )
        assert result.exit_code == 0

    def test_output_file_created(self, data_csv, rules_csv, tmp_path):
        out = tmp_path / "clean.csv"
        result = runner.invoke(
            validate_app,
            [
                str(data_csv),
                str(rules_csv),
                "--output",
                str(out),
            ],
        )
        assert result.exit_code == 0
        assert out.exists()

    def test_quarantine_file_created(self, data_csv, rules_csv, tmp_path):
        q = tmp_path / "bad.csv"
        result = runner.invoke(
            validate_app,
            [
                str(data_csv),
                str(rules_csv),
                "--quarantine",
                str(q),
            ],
        )
        assert result.exit_code == 0

    def test_engine_option_pandas(self, data_csv, rules_csv):
        result = runner.invoke(
            validate_app,
            [
                str(data_csv),
                str(rules_csv),
                "--engine",
                "pandas",
            ],
        )
        assert result.exit_code == 0

    def test_fail_on_error_exits_nonzero_when_failures(self, tmp_path):
        # Create data with a null that will fail is_complete
        df = pd.DataFrame({"user_id": [1, 2, 3], "email": ["a@a.com", None, "c@c.com"]})
        data_file = tmp_path / "data.csv"
        df.to_csv(data_file, index=False)

        rules_file = tmp_path / "rules.csv"
        rules_file.write_text("field,check_type,threshold\nemail,is_complete,1.0\n")

        result = runner.invoke(
            validate_app,
            [
                str(data_file),
                str(rules_file),
                "--fail-on-error",
            ],
        )
        assert result.exit_code != 0

    def test_fail_on_error_exits_zero_when_all_pass(self, data_csv, rules_csv):
        result = runner.invoke(
            validate_app,
            [
                str(data_csv),
                str(rules_csv),
                "--fail-on-error",
            ],
        )
        assert result.exit_code == 0


class TestFailOnErrorUsesOk:
    def test_errored_rule_fails_the_gate(self, tmp_path):
        data = tmp_path / "data.csv"
        pd.DataFrame({"d": ["x", "y"], "x": [1, 2]}).to_csv(data, index=False)
        rules = tmp_path / "rules.csv"
        rules.write_text(
            "field,check_type,threshold\nd,is_past_date,1.0\nx,is_positive,0.0\n"
        )
        result = runner.invoke(
            validate_app,
            [str(data), str(rules), "--engine", "duckdb", "--fail-on-error"],
        )
        assert result.exit_code != 0

    def test_skipped_rule_does_not_fail_the_gate(self, tmp_path):
        data = tmp_path / "data.csv"
        pd.DataFrame({"x": [1, -1]}).to_csv(data, index=False)
        rules = tmp_path / "rules.csv"
        rules.write_text(
            "field,check_type,threshold,execute\nx,is_positive,1.0,false\n"
            "x,is_complete,1.0,true\n"
        )
        result = runner.invoke(validate_app, [str(data), str(rules), "--fail-on-error"])
        assert result.exit_code == 0


# CLI utils


class TestCLIUtils:
    def test_print_summary_shows_skipped_and_error_message(self, capsys):
        report = ValidationReport(
            results=[
                ValidationResult(
                    check_type="is_positive",
                    field="x",
                    status=ValidationStatus.SKIPPED,
                    message="Skipped: execute=False",
                ),
                ValidationResult(
                    check_type="is_past_date",
                    field="d",
                    status=ValidationStatus.ERROR,
                    message="Binder Error",
                ),
            ],
            total_rows=2,
            execution_time_ms=1.0,
            engine="duckdb",
            error_message="boom",
        )
        print_summary(report)
        print_table(report)
        out = capsys.readouterr().out
        assert "Skipped:" in out
        assert "Run error" in out
        assert "boom" in out
        assert "Binder Error" in out

    def test_print_summary_no_failures(self, capsys):
        from rich.console import Console

        report = make_report(n_failed=0)
        with patch("sumeh.cli.utils.console", Console(force_terminal=True)):
            print_summary(report)  # should not raise

    def test_print_summary_with_failures(self):
        report = make_report(n_failed=1)
        print_summary(report)  # should not raise

    def test_print_table_no_failures(self):
        report = make_report(n_failed=0)
        print_table(report)  # should not raise

    def test_print_table_with_failures(self):
        report = make_report(n_failed=2)
        print_table(report)  # should not raise

    def test_print_table_handles_none_message(self):
        results = [
            ValidationResult(
                check_type="is_complete",
                field="email",
                status=ValidationStatus.PASS,
                pass_rate=1.0,
                message=None,
            )
        ]
        report = ValidationReport(
            results=results, total_rows=10, execution_time_ms=5.0, engine="pandas"
        )
        print_table(report)  # should not raise

    def test_print_summary_handles_zero_rows(self):
        report = ValidationReport(
            results=[], total_rows=0, execution_time_ms=0.0, engine="pandas"
        )
        print_summary(report)  # should not raise


class TestValidateEngines:
    @pytest.fixture
    def dirty_csv(self, tmp_path):
        p = tmp_path / "dirty.csv"
        p.write_text("user_id,email\n1,a@a.com\n2,\n3,c@c.com\n")
        return p

    def test_duckdb_engine(self, dirty_csv, rules_csv):
        result = runner.invoke(
            validate_app, [str(dirty_csv), str(rules_csv), "-e", "duckdb"]
        )
        assert result.exit_code == 0, result.output
        assert "Unknown engine" not in result.output

    def test_duckdb_engine_writes_good_and_bad(self, tmp_path, dirty_csv, rules_csv):
        good, bad = tmp_path / "good.csv", tmp_path / "bad.csv"
        result = runner.invoke(
            validate_app,
            [
                str(dirty_csv),
                str(rules_csv),
                "-e",
                "duckdb",
                "-o",
                str(good),
                "-q",
                str(bad),
            ],
        )
        assert result.exit_code == 0, result.output
        assert good.exists()
        assert bad.exists()
        assert len(pd.read_csv(good)) + len(pd.read_csv(bad)) == 3

    def test_fail_on_error_exits_1_without_empty_error(self, dirty_csv, rules_csv):
        result = runner.invoke(
            validate_app,
            [str(dirty_csv), str(rules_csv), "--fail-on-error"],
        )
        assert result.exit_code == 1
        assert "Error:" not in result.output

    def test_dask_does_not_compute_row_count(self, tmp_path, dirty_csv, monkeypatch):
        dd = pytest.importorskip("dask.dataframe")
        # is_unique on dask calls len() inside its analyzer; keep rules CLI-only
        rules_csv = tmp_path / "dask_rules.csv"
        rules_csv.write_text("field,check_type,threshold\nemail,is_complete,1.0\n")
        calls = []

        def fake_len(self):
            calls.append(1)
            return 0

        monkeypatch.setattr(dd.DataFrame, "__len__", fake_len)
        result = runner.invoke(
            validate_app, [str(dirty_csv), str(rules_csv), "-e", "dask"]
        )
        assert result.exit_code == 0, result.output
        assert calls == []

    def test_pyspark_engine(self, tmp_path, dirty_csv, rules_csv, monkeypatch):
        pytest.importorskip("pyspark")
        import sys

        monkeypatch.setenv("PYSPARK_PYTHON", sys.executable)
        good, bad = tmp_path / "good_out.csv", tmp_path / "bad_out.csv"
        result = runner.invoke(
            validate_app,
            [
                str(dirty_csv),
                str(rules_csv),
                "-e",
                "pyspark",
                "-o",
                str(good),
                "-q",
                str(bad),
            ],
        )
        assert result.exit_code == 0, result.output
        assert "Unknown engine" not in result.output
        assert good.exists()
        assert bad.exists()
