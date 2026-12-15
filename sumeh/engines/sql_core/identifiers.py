"""
Safe SQL identifiers.

Table references supplied by callers are parsed into a sqlglot ``Table`` node
and rendered by sqlglot, never concatenated into SQL text. Anything that is not
a plain (optionally catalog/schema qualified) table reference is rejected.
"""

from typing import Optional

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

_PART_KEYS = ("this", "db", "catalog")

# Dialects where quoting does not change case semantics and is required for
# common names (BigQuery project ids contain dashes: my-project-123).
_ALWAYS_QUOTE = frozenset({"bigquery"})


def table_expr(name: str, dialect: Optional[str] = None) -> exp.Table:
    """
    Parse ``name`` into a ``Table`` node.

    Accepts ``table``, ``schema.table`` and ``catalog.schema.table``, where each
    part may already be quoted for the dialect (``"my table"``, `` `proj.ds.t` ``).

    Raises:
        ValueError: if ``name`` is empty, fails to parse, or is anything other
            than a plain table reference (extra tokens, subqueries, functions,
            aliases, comments, multiple statements).
    """
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Invalid table name: must be a non-empty string.")
    try:
        table = sqlglot.parse_one(name.strip(), into=exp.Table, dialect=dialect)
    except (SqlglotError, ValueError) as e:
        raise ValueError(
            f"Invalid table name {name!r}: not a plain table reference."
        ) from e

    if not isinstance(table, exp.Table) or not _is_plain(table):
        raise ValueError(f"Invalid table name {name!r}: not a plain table reference.")
    if dialect in _ALWAYS_QUOTE:
        for part in table.find_all(exp.Identifier):
            part.set("quoted", True)
    return table


def _is_plain(table: exp.Table) -> bool:
    if any(node.comments for node in table.walk()):
        return False
    if not isinstance(table.this, exp.Identifier):
        return False
    for key, value in table.args.items():
        if not value:
            continue
        if key not in _PART_KEYS or not isinstance(value, exp.Identifier):
            return False
    return True


def table_sql(name: str, dialect: Optional[str] = None) -> str:
    """
    Render ``name`` for ``dialect``. Unquoted parts stay unquoted (quoting
    would change case sensitivity); parts that were quoted stay quoted.
    BigQuery is the exception: every part is always backtick-quoted.
    """
    return table_expr(name, dialect).sql(dialect=dialect)


def count_query(name: str, dialect: Optional[str] = None) -> str:
    """``SELECT COUNT(*) FROM <table>`` built as an AST for ``dialect``."""
    query = exp.select(exp.Count(this=exp.Star())).from_(table_expr(name, dialect))
    return query.sql(dialect=dialect)
