"""The driver's reading of SQL text checked against SQLite itself, through the standard
library's ``sqlite3``: how many parameters a statement takes, whether it uses named
variables, and whether it returns rows.
"""

from __future__ import annotations

import random
import re
import sqlite3
import warnings
from dataclasses import dataclass

import pytest

from dqlitedbapi import _sql
from dqlitedbapi.exceptions import ProgrammingError

SCHEMA = """
CREATE TABLE t (v);
CREATE TABLE u (id INTEGER PRIMARY KEY, name, "returning");
CREATE VIEW w AS SELECT v FROM t;
"""


def prepare(db: sqlite3.Connection, sql: str, params: tuple[None, ...] = ()) -> None:
    """Prepare ``sql`` without running it: EXPLAIN it, unless it is itself an EXPLAIN."""
    try:
        db.execute("EXPLAIN " + sql, params)
    except sqlite3.OperationalError as exc:
        if 'near "EXPLAIN"' not in str(exc):
            raise
        db.execute(sql, params)


@dataclass
class Facts:
    parameters: int
    named: bool
    has_result_set: bool | None
    """``cursor.description`` is set; ``None`` if the statement was not run."""


def sqlite_facts(sql: str, setup: tuple[str, ...] = ()) -> Facts | None:
    """What SQLite makes of ``sql``; ``None`` if it does not prepare as one statement."""
    db = sqlite3.connect(":memory:", isolation_level=None)
    db.executescript(SCHEMA)
    for statement in setup:
        db.execute(statement)
    parameters = 0
    named = False
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        try:
            prepare(db, sql)
        except sqlite3.ProgrammingError as exc:
            uses = re.search(r"uses (\d+)", str(exc))
            if uses is None:
                return None
            parameters = int(uses[1])
            try:
                prepare(db, sql, (None,) * parameters)
            except (DeprecationWarning, sqlite3.ProgrammingError):
                named = True  # a named variable bound from a sequence
        except sqlite3.Error:
            return None
    if named:
        return Facts(parameters, named, None)
    return Facts(parameters, named, db.execute(sql, (None,) * parameters).description is not None)


def ours(sql: str) -> tuple[int | None, _sql.Statement]:
    """``(parameter count, statement)``; the count is ``None`` if named variables are refused."""
    statement = _sql.classify(sql)
    try:
        return _sql.placeholder_count(statement), statement
    except ProgrammingError as exc:
        assert "named placeholders" in str(exc)
        return None, statement


IN_TRANSACTION = ("BEGIN", "SAVEPOINT a")

# (sql, statements to run first). Each prepares in SQLite against SCHEMA.
STATEMENTS: list[tuple[str, tuple[str, ...]]] = [
    (sql, ())
    for sql in [
        # numbered and anonymous parameters
        "SELECT ?",
        "SELECT ?3",
        "SELECT ?1, ?1",
        "SELECT ?, ?1",
        "SELECT ?2, ?",
        "SELECT ?1, ?, ?5, ?",
        "SELECT ?+?, ?-?",
        "SELECT ?1a",
        "SELECT ?32766",
        "INSERT INTO t VALUES (?)",
        "INSERT INTO u (name) VALUES (?), (?), (?2)",
        "UPDATE u SET name = ? WHERE id = ?",
        # named variables, in every form SQLite accepts
        "SELECT :x",
        "SELECT @x",
        "SELECT $x",
        "SELECT #x",
        "SELECT :x, ?",
        "SELECT ?, :x, ?",
        "SELECT :1",
        "SELECT $1",
        "SELECT @1",
        "SELECT :x, :x, :y",
        "SELECT $a::b, $c(d)",
        "SELECT :\u00e9",
        "SELECT v=:a FROM t",
        "INSERT INTO t VALUES (:x)",
        # things that only look like parameters
        "SELECT a$b FROM (SELECT 1 AS a$b)",
        'SELECT \':x\', "@y" FROM (SELECT 1 AS "@y")',
        "SELECT '?', [?], `?`, x'3F' FROM (SELECT 1 AS [?], 2 AS `?`) -- ? :x",
        "SELECT 1 /* ? :x */ + ? /* unterminated ? :x",
        "SELECT 'it''s ?', ? -- ?\n, ?",
        "SELECT '$a' || ? -> '$.b' FROM (SELECT '{}' AS j)",
        "SELECT 1 AS a\ufeff$b, 2 AS c\u00a0d",
        "SELECT 0x1F + .5 + 1.e3 + 1e+5 + ?",
        # CTEs
        "WITH c AS (SELECT 1) SELECT * FROM c",
        "WITH c\nAS (SELECT 1) SELECT * FROM c",
        "WITH replace AS (SELECT 1) SELECT * FROM replace",
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT x FROM c LIMIT 2",
        "WITH c AS (SELECT 1) VALUES (1)",
        "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
        "WITH c\nAS (SELECT 1) INSERT INTO t SELECT * FROM c",
        "WITH c\tAS\t(SELECT 1) INSERT INTO t SELECT * FROM c",
        "WITH c AS\n(SELECT 1) INSERT INTO t SELECT * FROM c",
        "WITH c /* x */AS (SELECT 1) INSERT INTO t SELECT * FROM c",
        "WITH c(x)\nAS (SELECT 1), d AS\n(SELECT 2) INSERT INTO t SELECT * FROM c",
        "WITH c(x)\nAS (SELECT ?)\nINSERT INTO t SELECT x FROM c",
        "WITH c(x)AS(SELECT 1) INSERT INTO t SELECT x FROM c",
        "WITH c(x)AS(SELECT 1 AS y) INSERT INTO t SELECT x FROM c",
        "WITH c(x)AS(SELECT 1)INSERT INTO t SELECT x FROM c",
        'WITH "my cte" AS (SELECT 1) INSERT INTO t SELECT * FROM "my cte"',
        "WITH [my cte] AS (SELECT 1) INSERT INTO t SELECT * FROM [my cte]",
        "WITH c AS MATERIALIZED (SELECT 1) INSERT INTO t SELECT * FROM c",
        "WITH c AS NOT MATERIALIZED (SELECT 1) INSERT INTO t SELECT * FROM c",
        "WITH c AS (WITH e AS (SELECT 1) SELECT * FROM e) INSERT INTO t SELECT * FROM c",
        "WITH c AS (SELECT ') AS (' AS x) INSERT INTO t SELECT * FROM c",
        "WITH c AS (SELECT 1), d AS (SELECT 2) REPLACE INTO t SELECT * FROM c",
        "WITH c AS (SELECT 1) UPDATE t SET v = (SELECT * FROM c)",
        "WITH c AS (SELECT 1) DELETE FROM t WHERE v IN c",
        "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c RETURNING v",
        "WITH c AS (SELECT 1) DELETE FROM t RETURNING *",
        "WITH/**/c/**/AS/**/(/**/SELECT/**/1/**/)/**/INSERT/**/INTO t SELECT * FROM c",
        "WITH \ufeffc AS (SELECT 1) INSERT INTO t SELECT * FROM c",
        # rows or no rows
        "SELECT 1",
        "  -- lead\n  select 1",
        "VALUES (1)",
        "EXPLAIN SELECT 1",
        "EXPLAIN QUERY PLAN SELECT 1",
        "EXPLAIN INSERT INTO t VALUES (1)",
        "PRAGMA table_info(t)",
        "PRAGMA user_version",
        "PRAGMA user_version = 5",
        "PRAGMA foreign_keys = ON",
        "INSERT INTO t VALUES (1)",
        "INSERT INTO t VALUES ('RETURNING')",
        "INSERT INTO t VALUES (1) RETURNING v",
        "INSERT INTO t VALUES (1)RETURNING(v)",
        "insert into t values (1) returning *",
        "INSERT INTO t VALUES (1) /* c */RETURNING/* c */v",
        "UPDATE u SET name = 'select' WHERE id = 1",
        "UPDATE t SET v = 1\nRETURNING\tv",
        "DELETE FROM t\nRETURNING *",
        "REPLACE INTO t VALUES (1) RETURNING *",
        'INSERT INTO u ("returning") VALUES (1)',
        "CREATE TABLE z (id INTEGER)",
        'CREATE TABLE z ("returning")',
        "CREATE INDEX i ON t (v)",
        "CREATE VIEW w2 AS SELECT 1",
        "CREATE TRIGGER r AFTER INSERT ON t BEGIN UPDATE t SET v = 1; DELETE FROM u; END",
        "ALTER TABLE t ADD COLUMN w",
        "DROP TABLE t",
        "ANALYZE",
        "REINDEX",
        "VACUUM",
        "ATTACH ':memory:' AS other",
        "BEGIN",
        "begin transaction;",
        "/* c */ BEGIN IMMEDIATE -- x",
        "SAVEPOINT sp",
    ]
] + [
    ("COMMIT", IN_TRANSACTION),
    ("END TRANSACTION", IN_TRANSACTION),
    ("ROLLBACK", IN_TRANSACTION),
    ("ROLLBACK TO a", IN_TRANSACTION),
    ("RELEASE a", IN_TRANSACTION),
    ("DETACH other", ("ATTACH ':memory:' AS other",)),
]

# Sent down the query path although they return no rows: the safe direction.
QUERY_PATH_WITHOUT_ROWS = {
    "PRAGMA user_version = 5",
    "PRAGMA foreign_keys = ON",
}


@pytest.mark.parametrize(("sql", "setup"), STATEMENTS)
def test_statement_agrees_with_sqlite(sql: str, setup: tuple[str, ...]) -> None:
    facts = sqlite_facts(sql, setup)
    assert facts is not None, "SQLite does not prepare this statement"
    count, statement = ours(sql)

    if facts.named:
        assert count is None
        return
    assert count == facts.parameters

    assert facts.has_result_set is not None
    if facts.has_result_set:
        assert statement.returns_rows, "a row-returning statement must never go down the exec path"
    elif sql not in QUERY_PATH_WITHOUT_ROWS:
        assert not statement.returns_rows


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT ?0",
        "SELECT ?9999999999",
        "SELECT #1",
        "SELECT $",
        "SELECT ? ?",
        "SELECT $a(b c)",
        "(SELECT 1)",
        "WITH c AS (SELECT 1",
        "WITH c AS (SELECT 1)) INSERT INTO t VALUES (1)",
        "WITH c AS (SELECT 1) (INSERT INTO t VALUES (1))",
        "INSERT\ufeffINTO t VALUES (1)",
        "FROBNICATE t",
    ],
)
def test_statement_sqlite_refuses_goes_down_the_query_path_or_is_refused(sql: str) -> None:
    assert sqlite_facts(sql) is None
    count, statement = ours(sql)
    assert count is None or statement.returns_rows or sql.startswith("SELECT")


ATOMS = [
    "?",
    "?",
    "?1",
    "?3",
    "?12",
    "'?'",
    "':a'",
    "'it''s ?'",
    "'$b -- '",
    "'/* ?'",
    "x'3F'",
    "1",
    "1.5e3",
    ".5",
    "0x1F",
    "NULL",
    '"q?"',
    "[b:x]",
    "`c$d`",
    "a$b",
    "e_1",
]
NAMED_ATOMS = [":a", "@b", "$c", "#d", ":1", "$1", "@1", "$a::b", "$a(b)", ":\u00e9", ":a"]
COLUMNS = '(SELECT 1 AS "q?", 2 AS [b:x], 3 AS `c$d`, 4 AS a$b, 5 AS e_1)'
GAPS = ["", " ", "\n", "\t", " \ufeff", "/* ? :x */", " -- ? $y\n", "/**/", " /* '?' */ "]
OPERATORS = [",", ",", "+", "||", "*", "=", "IS", "AND"]
ENDINGS = ["", ";", " -- ? :z", " /* ? :z */", " /* unterminated ? :z", "\n;\n"]


def random_select(rng: random.Random) -> str:
    atoms = ATOMS + NAMED_ATOMS if rng.random() < 0.3 else ATOMS
    parts = [rng.choice(atoms)]
    for _ in range(rng.randint(0, 8)):
        operator = rng.choice(OPERATORS)
        gap = rng.choice(GAPS)
        if operator.isalpha():
            operator = f" {operator} "
        parts += [gap, operator, rng.choice(GAPS), rng.choice(atoms)]
    return f"SELECT{rng.choice(GAPS) or ' '}{''.join(parts)} FROM {COLUMNS}{rng.choice(ENDINGS)}"


def test_generated_selects_agree_with_sqlite() -> None:
    rng = random.Random(20261212)
    named = 0
    for _ in range(1500):
        sql = random_select(rng)
        facts = sqlite_facts(sql)
        assert facts is not None, sql
        count, statement = ours(sql)
        assert statement.returns_rows, sql
        assert count == (None if facts.named else facts.parameters), sql
        named += facts.named
    assert 100 < named < 1400
