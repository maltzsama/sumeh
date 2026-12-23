"""Validate command - Validate data against rules."""

import json
from enum import Enum
from pathlib import Path
from typing import Optional

import typer
from rich.console import Console

from sumeh.cli.utils import print_summary, print_table

console = Console(stderr=True)


class Engine(str, Enum):
    """Supported DataFrame engines."""

    pandas = "pandas"
    polars = "polars"
    dask = "dask"
    pyspark = "pyspark"
    duckdb = "duckdb"


class OutputFormat(str, Enum):
    """Output formats for reports."""

    json = "json"
    table = "table"
    summary = "summary"


def _cheap_row_count(df, engine: str) -> Optional[int]:
    """Row count for in-memory frames only; dask/spark would trigger a full job."""
    if engine in ("dask", "pyspark"):
        return None
    try:
        return len(df)
    except TypeError:
        return None


def _print_rows(prefix: str, df, engine: str) -> None:
    count = _cheap_row_count(df, engine)
    if count is None:
        console.print(f"✓ {prefix}")
    else:
        console.print(f"✓ {prefix} {count:,} rows")


def _print_report(report, format: OutputFormat) -> None:
    if format == OutputFormat.summary:
        print_summary(report)
    elif format == OutputFormat.table:
        print_table(report)
    elif format == OutputFormat.json:
        print(json.dumps(report.summary(), indent=2))


def _csv_quarantine(df, engine: str):
    """Encode the nested error list as JSON for CSV only."""
    if engine == "polars":
        import polars as pl

        items = pl.col("_dq_errors").list.eval(pl.element().struct.json_encode())
        return df.with_columns(_dq_errors=pl.format("[{}]", items.list.join(",")))
    if engine in ("pandas", "duckdb"):
        return df.assign(_dq_errors=df["_dq_errors"].map(json.dumps))
    # save_data already stringifies nested Spark columns.
    return df


def _save_outputs(
    report, output: Optional[Path], quarantine: Optional[Path], engine: str
) -> None:
    if not (output or quarantine):
        return

    from sumeh.core.io import save_data

    good_df, bad_df = report.split()

    if output:
        console.print(f"💾 Saving clean data: [cyan]{output}[/cyan]")
        save_data(good_df, output, engine=engine)
        _print_rows("Saved", good_df, engine)

    if quarantine:
        console.print(f"💾 Saving quarantine: [cyan]{quarantine}[/cyan]")
        if quarantine.suffix.lower() == ".csv":
            bad_df = _csv_quarantine(bad_df, engine)
        save_data(bad_df, quarantine, engine=engine)
        _print_rows("Saved", bad_df, engine)


def validate(
    data_file: Path = typer.Argument(
        ..., exists=True, help="Data file (CSV, Parquet, JSON)"
    ),
    rules_file: Path = typer.Argument(..., exists=True, help="Rules file (CSV)"),
    engine: Engine = typer.Option(
        Engine.pandas, "--engine", "-e", help="DataFrame engine"
    ),
    output: Optional[Path] = typer.Option(
        None, "--output", "-o", help="Output file (good data)"
    ),
    quarantine: Optional[Path] = typer.Option(
        None, "--quarantine", "-q", help="Quarantine file (bad data)"
    ),
    format: OutputFormat = typer.Option(
        OutputFormat.summary, "--format", "-f", help="Report format"
    ),
    fail_on_error: bool = typer.Option(
        False, "--fail-on-error", help="Exit with error code if validation fails"
    ),
):
    """
    Validate data file against quality rules.

    Examples:
        sumeh validate data.csv rules.csv
        sumeh validate data.parquet rules.csv --engine polars
        sumeh validate data.csv rules.csv -o clean.csv -q quarantine.csv
    """
    try:
        if engine == Engine.dask and (output or quarantine):
            raise ValueError("Dask does not support --output or --quarantine.")

        # Import modules
        from sumeh.core.io import load_data
        from sumeh.config.csv import load_rules_csv
        import sumeh

        # Load data
        console.print(f"📂 Loading data: [cyan]{data_file}[/cyan]")
        df = load_data(data_file, engine=engine.value)
        _print_rows("Loaded", df, engine.value)

        # Load rules
        console.print(f"📋 Loading rules: [cyan]{rules_file}[/cyan]")
        rules = load_rules_csv(rules_file)
        console.print(f"✓ Loaded {len(rules)} rules")

        # Get engine module
        engine_module = getattr(sumeh, engine.value)

        # Validate
        console.print("🔍 Running validation...")
        if engine == Engine.duckdb:
            report = engine_module.validate(
                df, rules, bifurcate=bool(output or quarantine)
            )
        else:
            report = engine_module.validate(df, rules)

        _print_report(report, format)
        _save_outputs(report, output, quarantine, engine.value)

        # Exit code
        if fail_on_error and not report.ok:
            raise typer.Exit(code=1)

    except typer.Exit:
        raise
    except Exception as e:
        console.print(f"[red]❌ Error: {e}[/red]")
        raise typer.Exit(code=1) from e
