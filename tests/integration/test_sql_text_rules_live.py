"""Placeholder counting, named-placeholder refusal, CTE classification and routing,
end to end against a cluster."""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import pytest

import dqlitedbapi
from dqlitedbapi import OperationalError, ProgrammingError


@pytest.fixture
def conn(cluster_address: str) -> Iterator[dqlitedbapi.Connection]:
    database = f"sql_text_rules_{uuid.uuid4().hex[:12]}"
    with dqlitedbapi.connect(cluster_address, database=database) as connection:
        connection.execute("CREATE TABLE rules_t (id INTEGER PRIMARY KEY, v)")
        yield connection


def values(conn: dqlitedbapi.Connection) -> list[object]:
    return [row[0] for row in conn.execute("SELECT v FROM rules_t ORDER BY id").fetchall()]


@pytest.mark.integration
def test_numbered_placeholders(conn: dqlitedbapi.Connection) -> None:
    assert conn.execute("SELECT ?1, ?1", (7,)).fetchall() == [(7, 7)]
    assert conn.execute("SELECT ?2, ?, ?1", (1, 2, 3)).fetchall() == [(2, 3, 1)]
    with pytest.raises(ProgrammingError, match="uses 3, and there are 1 supplied"):
        conn.execute("SELECT ?3", (7,))


@pytest.mark.integration
@pytest.mark.parametrize("name", [":x", ":1", "$1", "@1", "#x"])
def test_named_placeholders_insert_nothing(conn: dqlitedbapi.Connection, name: str) -> None:
    sql = f"INSERT INTO rules_t (v) VALUES ({name})"
    with pytest.raises(ProgrammingError, match="named placeholders"):
        conn.execute(sql)
    with pytest.raises(ProgrammingError, match="named placeholders"):
        conn.execute(sql, (1,))
    with pytest.raises(ProgrammingError, match="named placeholders"):
        conn.executemany(sql, [(), ()])
    with pytest.raises(ProgrammingError, match="named placeholders"):
        conn.executemany(sql, [(1,), (2,)])
    assert values(conn) == []


@pytest.mark.integration
@pytest.mark.parametrize(
    "sql",
    [
        "WITH c(x)\nAS (SELECT ?)\nINSERT INTO rules_t (v) SELECT x FROM c",
        "WITH c(x)AS(SELECT ?) INSERT INTO rules_t (v) SELECT x FROM c",
        "WITH c(x)AS(SELECT ? AS y)INSERT INTO rules_t (v) SELECT x FROM c",
        'WITH "my cte" AS (SELECT ?) INSERT INTO rules_t (v) SELECT * FROM "my cte"',
        "WITH c AS MATERIALIZED (SELECT ?) INSERT INTO rules_t (v) SELECT * FROM c",
        "WITH c AS (WITH e AS (SELECT ?) SELECT * FROM e) INSERT INTO rules_t (v) SELECT * FROM c",
        "WITH replace AS (SELECT ?) INSERT INTO rules_t (v) SELECT * FROM replace",
    ],
)
def test_cte_insert_whatever_the_spelling(conn: dqlitedbapi.Connection, sql: str) -> None:
    cur = conn.execute(sql, (1,))
    assert (cur.rowcount, cur.lastrowid, cur.description) == (1, 1, None)
    cur = conn.executemany(sql, [(2,), (3,)])
    assert cur.rowcount == 2
    assert values(conn) == [1, 2, 3]


@pytest.mark.integration
def test_cte_named_like_a_verb_is_still_a_query(conn: dqlitedbapi.Connection) -> None:
    cur = conn.execute("WITH replace AS (SELECT 1 AS n)\nSELECT n FROM replace")
    assert cur.fetchall() == [(1,)]


@pytest.mark.integration
def test_returning_without_white_space_returns_rows(conn: dqlitedbapi.Connection) -> None:
    cur = conn.execute("INSERT INTO rules_t (v) VALUES (?)RETURNING(v)", (5,))
    assert cur.fetchall() == [(5,)]
    cur = conn.execute("DELETE FROM rules_t\nRETURNING/* c */v")
    assert cur.fetchall() == [(5,)]


@pytest.mark.integration
def test_unrecognised_statement_fails_cleanly_and_leaves_the_database_writable(
    conn: dqlitedbapi.Connection,
) -> None:
    for sql in ("FROBNICATE rules_t", "INSERT\ufeffINTO rules_t (v) VALUES (1)", "(SELECT 1)"):
        with pytest.raises(OperationalError, match="syntax error"):
            conn.execute(sql)
    conn.execute("INSERT INTO rules_t (v) VALUES (1)")
    assert values(conn) == [1]


@pytest.mark.integration
def test_commented_bare_begin_and_trigger_body(conn: dqlitedbapi.Connection) -> None:
    conn.execute("/* c */ BEGIN -- c")
    assert conn.in_transaction
    conn.execute(
        "CREATE TRIGGER rules_r AFTER INSERT ON rules_t BEGIN "
        "UPDATE rules_t SET v = CASE WHEN v THEN v + 1 ELSE 0 END WHERE id = NEW.id; END"
    )
    conn.execute("INSERT INTO rules_t (v) VALUES (1)")
    conn.commit()
    assert values(conn) == [2]
