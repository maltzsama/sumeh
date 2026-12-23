"""
Fakes for SQL warehouse clients (no network).

``FakeDB`` decides what every query returns:
  - ``SELECT COUNT(*) FROM ...`` returns ``rows``
  - a validation query returns one ``pass_value`` per ``rule_N`` projection
  - any query for which ``fail_on(sql)`` is true raises ``QueryError``
"""

import re
from typing import Callable, List, Optional

from unittest.mock import patch

from sumeh.core.rules.rule_definition import RuleDefinition


class QueryError(Exception):
    pass


class FakeDB:
    def __init__(
        self,
        rows: int = 10,
        pass_value: Optional[float] = 1.0,
        fail_on: Optional[Callable[[str], bool]] = None,
        fail_count: bool = False,
    ):
        self.rows = rows
        self.pass_value = pass_value
        self.fail_on = fail_on
        self.fail_count = fail_count
        self.queries: List[str] = []

    def run(self, sql: str) -> tuple:
        self.queries.append(sql)
        if "COUNT(*) FROM" in sql and "rule_0" not in sql:
            if self.fail_count:
                raise QueryError("Table not found")
            return (self.rows,)
        if self.fail_on and self.fail_on(sql):
            raise QueryError(f"boom: {sql[:30]}")
        n = len(re.findall(r"AS\s+rule_\d+", sql, flags=re.IGNORECASE))
        return tuple(self.pass_value for _ in range(n))


# --- DB-API style (snowflake, redshift, trino, doris) -----------------------


class FakeCursor:
    def __init__(self, db: FakeDB):
        self.db = db
        self._row: Optional[tuple] = None

    def execute(self, sql: str):
        self._row = self.db.run(sql)

    def fetchone(self):
        return self._row


class FakeConnection:
    def __init__(self, db: FakeDB):
        self.db = db

    def cursor(self):
        return FakeCursor(self.db)


# --- BigQuery ---------------------------------------------------------------


class FakeBQRow:
    def __init__(self, values: tuple):
        self._values = values

    def __getitem__(self, index):
        return self._values[index]

    def values(self):
        return self._values


class FakeBQJob:
    def __init__(self, rows):
        self._rows = rows

    def result(self):
        return self._rows


class FakeBQClient:
    def __init__(self, db: FakeDB):
        self.db = db

    def get_table(self, table_id):
        if self.db.fail_count:
            raise QueryError("Not found")

        class _T:
            num_rows = self.db.rows

        return _T()

    def query(self, sql: str):
        return FakeBQJob([FakeBQRow(self.db.run(sql))])


# --- Athena -----------------------------------------------------------------


class FakeAthenaClient:
    def __init__(self, db: FakeDB):
        self.db = db
        self._results = {}
        self._failed = {}
        self._n = 0

    def start_query_execution(self, QueryString, **kwargs):
        self._n += 1
        qid = f"q{self._n}"
        try:
            self._results[qid] = self.db.run(QueryString)
        except QueryError as e:
            self._failed[qid] = str(e)
        return {"QueryExecutionId": qid}

    def get_query_execution(self, QueryExecutionId):
        if QueryExecutionId in self._failed:
            return {
                "QueryExecution": {
                    "Status": {
                        "State": "FAILED",
                        "StateChangeReason": self._failed[QueryExecutionId],
                    }
                }
            }
        return {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}

    def get_query_results(self, QueryExecutionId):
        row = self._results[QueryExecutionId]
        return {
            "ResultSet": {
                "Rows": [
                    {"Data": [{"VarCharValue": "h"} for _ in row]},
                    {
                        "Data": [
                            {} if v is None else {"VarCharValue": str(v)} for v in row
                        ]
                    },
                ]
            }
        }


ENGINES = ["bigquery", "snowflake", "redshift", "athena", "trino", "doris"]


def run_engine(module: str, rules: List[RuleDefinition], db: Optional[FakeDB] = None):
    """Run ``<module>.validate`` against a fake client. Returns (db, report)."""
    db = db or FakeDB()
    if module == "bigquery":
        from sumeh.engines.bigquery import engine as eng

        # The client is faked, so the optional google-cloud-bigquery import
        # guard is bypassed.
        with patch.object(eng, "bigquery", object()):
            report = eng.validate("proj.ds.t", rules, client=FakeBQClient(db))
    elif module == "athena":
        from sumeh.engines.athena import engine as eng

        report = eng.validate(
            "default.t",
            rules,
            client=FakeAthenaClient(db),
            s3_output_location="s3://x/",
            poll_interval=0,
        )
    else:
        import importlib

        eng = importlib.import_module(f"sumeh.engines.{module}.engine")
        report = eng.validate("db.t", rules, FakeConnection(db))
    return db, report
