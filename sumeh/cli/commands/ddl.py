"""DDL command - Generate DDL for config tables."""

import sys
from pathlib import Path
from typing import Optional

import typer
from rich import print as rprint
from rich.console import Console
from rich.syntax import Syntax

console = Console(stderr=True)


def ddl(
    table: str = typer.Argument(..., help="Table name (rules, schema_registry, all)"),
    dialect: str = typer.Option("postgres", "--dialect", "-d", help="SQL dialect"),
    schema: Optional[str] = typer.Option(None, "--schema", "-s", help="Schema name"),
    output: Optional[Path] = typer.Option(None, "--output", "-o", help="Output file"),
):
    """
    Generate DDL for config tables.

    Examples:
        sumeh ddl rules --dialect bigquery
        sumeh ddl all -d postgres -s dq_framework -o tables.sql
    """
    try:
        from sumeh.generators import SQLGenerator

        console.print(f"🔨 Generating DDL for [cyan]{table}[/cyan] ({dialect})...")

        # ``all`` is generated table by table to terminate each statement.
        tables = SQLGenerator.list_tables() if table == "all" else [table]
        ddl_sql = "\n\n".join(
            SQLGenerator.generate(name, dialect, schema) + ";" for name in tables
        )

        if output:
            output.write_text(ddl_sql)
            console.print(f"💾 Saved: [cyan]{output}[/cyan]")
        elif sys.stdout.isatty():
            rprint("\n[bold]Generated DDL:[/bold]\n")
            rprint(Syntax(ddl_sql, "sql", theme="monokai"))
        else:
            print(ddl_sql)

    except Exception as e:
        console.print(f"[red]❌ Error: {e}[/red]")
        raise typer.Exit(code=1) from e
