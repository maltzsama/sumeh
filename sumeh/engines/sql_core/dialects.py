"""
Dialect adaptation for the SQL compiler.

The analyzers build dialect-neutral ASTs. The constructs whose rendering
differs between SQL engines, or between sqlglot versions, are rewritten here
into explicit per-dialect forms so the generated SQL is valid on the target
engine and byte-identical on every supported sqlglot release:

* filtered aggregates: ``FILTER (WHERE ...)`` only where the engine supports
  it, a conditional aggregate argument elsewhere;
* safe date parsing: the engine's own non-raising conversion;
* ``REGEXP_LIKE`` search semantics on Snowflake.
"""

from typing import Optional, cast

import sqlglot.expressions as exp

from sumeh.core.logic.dates import ISO_DATE_REGEX

# Engines with the SQL-standard ``agg(...) FILTER (WHERE ...)`` clause.
#   DuckDB      https://duckdb.org/docs/sql/query_syntax/filter
#   Trino       https://trino.io/docs/current/functions/aggregate.html
#   Athena      (Trino engine v3) same syntax as Trino
#   Databricks  https://docs.databricks.com/aws/en/sql/language-manual/functions/stddev_samp
FILTER_CLAUSE_DIALECTS = frozenset(
    {"duckdb", "trino", "athena", "databricks", "spark", "postgres"}
)

# Engines whose conditional is a function (BigQuery IF, Snowflake IFF); any
# other engine without FILTER (Redshift, Doris) gets a CASE WHEN expression.
_IF_FUNCTION = {"bigquery": "IF", "snowflake": "IFF"}

# Words Snowflake does not accept as an unquoted column reference. The words of
# the same page that are only restricted in SHOW commands or FROM clauses
# (DATABASE, SCHEMA, VIEW, LEFT, ...) are valid column names: quoting them would
# make them case-sensitive.
#   https://docs.snowflake.com/en/sql-reference/reserved-keywords
_RESERVED = frozenset(
    """
    ALL ALTER AND ANY AS BETWEEN BY CASE CAST CHECK COLUMN CONNECT CONSTRAINT
    CREATE CURRENT CURRENT_DATE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER
    DELETE DISTINCT DROP ELSE EXISTS FALSE FOLLOWING FOR FROM GRANT GROUP HAVING
    ILIKE IN INCREMENT INSERT INTERSECT INTO IS LIKE LOCALTIME LOCALTIMESTAMP
    MINUS NOT NULL OF ON OR ORDER QUALIFY REGEXP REVOKE RLIKE ROW ROWS SAMPLE
    SELECT SET SOME START TABLE TABLESAMPLE THEN TO TRIGGER TRUE TRY_CAST UNION
    UNIQUE UPDATE VALUES WHEN WHENEVER WHERE WINDOW WITH
    """.split()
)


# sqlglot quotes no reserved word on Snowflake, and which ones it quotes on the
# other engines depends on its version. Those engines ignore the case of column
# names even when quoted, so the same list is safe there.
_QUOTE_RESERVED_DIALECTS = frozenset(
    {"snowflake", "duckdb", "bigquery", "redshift", "athena", "trino", "doris"}
)


def _quote_reserved(expression: exp.Expression) -> exp.Expression:
    """Quote the columns of ``expression`` named like a reserved word."""
    expression = expression.copy()
    for column in expression.find_all(exp.Column):
        if column.name.upper() in _RESERVED:
            column.this.set("quoted", True)
    return expression


def _conditional(
    dialect: Optional[str], condition: exp.Expression, value: exp.Expression
) -> exp.Expression:
    """``value`` when ``condition`` holds, NULL otherwise."""
    function = _IF_FUNCTION.get(dialect or "")
    if function:
        return exp.Anonymous(
            this=function,
            expressions=[condition.copy(), value.copy(), exp.Null()],
        )
    return exp.Case(ifs=[exp.If(this=condition.copy(), true=value.copy())])


def _restrict(
    aggregate: exp.Expression, condition: exp.Expression, dialect: Optional[str]
) -> exp.Expression:
    if (dialect or "") in FILTER_CLAUSE_DIALECTS:
        if isinstance(aggregate, exp.Count) and isinstance(aggregate.this, exp.Star):
            aggregate = exp.Count(this=exp.Literal.number(1))
        return exp.Filter(this=aggregate, expression=exp.Where(this=condition.copy()))

    argument = aggregate.this
    if isinstance(argument, exp.Star):
        argument = exp.Literal.number(1)
    if isinstance(argument, exp.Distinct):
        # COUNT(DISTINCT x): restrict the distinct input
        inner = argument.expressions[0]
        argument = exp.Distinct(expressions=[_conditional(dialect, condition, inner)])
    else:
        argument = _conditional(dialect, condition, argument)
    restricted = aggregate.copy()
    restricted.set("this", argument)
    return restricted


def apply_filter(
    expression: exp.Expression, condition: exp.Expression, dialect: Optional[str]
) -> exp.Expression:
    """
    Restrict every aggregate in ``expression`` to rows matching ``condition``.

    Ratios such as ``COUNT(x) / COUNT(*)`` get the restriction on each
    aggregate. The ``FILTER`` clause is used only on engines that document it;
    elsewhere the condition moves inside the aggregate argument, which
    aggregates skip as NULL.
    """
    if isinstance(expression, exp.AggFunc):
        return _restrict(cast(exp.Expression, expression), condition, dialect)
    # Snapshot first: the loop rewrites the tree that find_all walks
    aggregates = list(expression.find_all(exp.AggFunc))
    for node in aggregates:
        node.replace(_restrict(cast(exp.Expression, node.copy()), condition, dialect))
    return expression


# ---------------------------------------------------------------------------
# Safe DATE parsing
# ---------------------------------------------------------------------------


def _text(value: exp.Expression) -> exp.Expression:
    return exp.Cast(this=value.copy(), to=exp.DataType.build("varchar"))


def _slice(text: exp.Expression, start: int, length: int) -> exp.Expression:
    return exp.Anonymous(
        this="SUBSTRING",
        expressions=[
            text.copy(),
            exp.Literal.number(start),
            exp.Literal.number(length),
        ],
    )


def _int_part(text: exp.Expression, start: int, length: int) -> exp.Expression:
    return exp.Cast(this=_slice(text, start, length), to=exp.DataType.build("int"))


def calendar_check(
    year: exp.Expression, month: exp.Expression, day: exp.Expression
) -> exp.Expression:
    """
    Boolean: year >= 1, month 1-12 and day within the month (leap years
    included), from integer expressions. Used by the ISO guard below and by
    ``validate_date_format`` with a custom format.
    """
    sql_int = exp.Literal.number

    def mod(num: exp.Expression, by: int) -> exp.Expression:
        return exp.paren(exp.Mod(this=num.copy(), expression=sql_int(by)))

    def eq(left: exp.Expression, right: int) -> exp.Expression:
        return exp.EQ(this=left, expression=sql_int(right))

    leap = exp.And(
        this=eq(mod(year, 4), 0),
        expression=exp.paren(
            exp.Or(
                this=exp.NEQ(this=mod(year, 100), expression=sql_int(0)),
                expression=eq(mod(year, 400), 0),
            )
        ),
    )
    last_day = exp.Case(
        ifs=[
            exp.If(
                this=exp.In(
                    this=month.copy(), expressions=[sql_int(n) for n in (4, 6, 9, 11)]
                ),
                true=sql_int(30),
            ),
            exp.If(
                this=eq(month.copy(), 2),
                true=exp.Case(
                    ifs=[exp.If(this=leap, true=sql_int(29))], default=sql_int(28)
                ),
            ),
        ],
        default=sql_int(31),
    )
    valid = exp.And(
        this=exp.And(
            this=exp.GTE(this=year.copy(), expression=sql_int(1)),
            expression=exp.Between(this=month.copy(), low=sql_int(1), high=sql_int(12)),
        ),
        expression=exp.Between(this=day.copy(), low=sql_int(1), high=last_day),
    )
    return valid


def _guarded_date(value: exp.Expression, parse) -> exp.Expression:
    """
    ISO date parse that never raises and never depends on session settings.

    ``parse`` receives the 10-character ``YYYY-MM-DD`` prefix and builds the
    engine's conversion. It runs only inside a CASE branch reached after the
    ISO regex and an explicit calendar check (month, day-of-month, leap year)
    hold, so the conversion only ever sees a valid ISO date. Anything else is
    NULL. Used where the engine has no safe cast (Redshift), where it exists
    only in recent releases (Doris 4.0+) or where the default parse accepts
    non-ISO text such as ``12/17/1980`` (Snowflake, ``DATE_INPUT_FORMAT=AUTO``).
    """
    text = exp.Trim(this=_text(value))
    valid = calendar_check(
        _int_part(text, 1, 4), _int_part(text, 6, 2), _int_part(text, 9, 2)
    )
    parsed = exp.Case(
        ifs=[
            exp.If(
                this=valid,
                true=parse(_slice(text, 1, 10)),
            )
        ]
    )
    looks_iso = exp.RegexpLike(
        this=text.copy(), expression=exp.Literal.string(ISO_DATE_REGEX)
    )
    return exp.Case(ifs=[exp.If(this=looks_iso, true=parsed)])


def _plain_date(prefix: exp.Expression) -> exp.Expression:
    return exp.Cast(this=prefix, to=exp.DataType.build("date"))


def _snowflake_date(prefix: exp.Expression) -> exp.Expression:
    # explicit format: no dependence on DATE_INPUT_FORMAT
    # https://docs.snowflake.com/en/sql-reference/functions/try_to_date
    return exp.Anonymous(
        this="TRY_TO_DATE", expressions=[prefix, exp.Literal.string("YYYY-MM-DD")]
    )


def _safe_date(node: exp.TryCast, dialect: str) -> exp.Expression:
    value = node.this
    if dialect == "snowflake":
        # TRY_CAST accepts strings only and TRY_TO_DATE without a format
        # follows DATE_INPUT_FORMAT (AUTO accepts 12/17/1980, 17-DEC-1980)
        return _guarded_date(value, _snowflake_date)
    if dialect in ("redshift", "doris"):
        # Redshift: no TRY_CAST (r_CAST_function); Doris: TRY_CAST is 4.0+ only
        return _guarded_date(value, _plain_date)
    return node


#: ``node.meta`` key set on nodes parsed from user-written SQL (``satisfies``).
#: ``adapt_for_dialect`` leaves their semantics to the engine.
USER_SQL_META = "sumeh_user_sql"


def adapt_for_dialect(
    expression: exp.Expression, dialect: Optional[str]
) -> exp.Expression:
    """
    Make the generated SQL valid and semantically identical on every dialect.

    * ``has_pattern`` means *search* (``re.search``). ``REGEXP_LIKE``/``RLIKE``
      are implicitly anchored on Snowflake, so there it becomes
      ``REGEXP_INSTR(col, pattern) > 0``. A regex written by the user inside
      ``satisfies`` keeps the engine's native semantics.
    * ``TRY_CAST(x AS DATE)`` becomes the engine's non-raising date parse
      (BigQuery ``SAFE_CAST`` and DuckDB/Trino/Athena/Databricks ``TRY_CAST``
      render natively).
    * ``STDDEV`` is always the sample estimator (``STDDEV_SAMP``).
    * A column named like a reserved word (``order``) is quoted.
    """
    if not dialect:
        return expression
    if dialect in _QUOTE_RESERVED_DIALECTS:
        expression = _quote_reserved(expression)

    def rewrite(node: exp.Expression) -> exp.Expression:
        if dialect == "snowflake" and isinstance(node, exp.RegexpLike):
            if node.meta.get(USER_SQL_META):
                return node
            instr = exp.RegexpInstr(
                this=node.this.copy(), expression=node.expression.copy()
            )
            return exp.GT(this=instr, expression=exp.Literal.number(0))
        if isinstance(node, exp.TryCast) and node.to.this == exp.DataType.Type.DATE:
            return _safe_date(node, dialect)
        return node

    adapted = expression.transform(rewrite)
    if dialect != "doris":
        return adapted

    # Second pass: a replaced node's children are not revisited by every
    # sqlglot release, so rewrite DATEDIFF once the casts are final.
    def doris_datediff(node: exp.Expression) -> exp.Expression:
        if isinstance(node, exp.DateDiff):
            # DATEDIFF(later, earlier) in days; sqlglot 30 renders TIMESTAMPDIFF
            # https://doris.apache.org/docs/sql-manual/sql-functions/scalar-functions/date-time-functions/datediff
            return exp.Anonymous(
                this="DATEDIFF",
                expressions=[node.this.copy(), node.expression.copy()],
            )
        return node

    return adapted.transform(doris_datediff)
