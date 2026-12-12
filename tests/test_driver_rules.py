"""Driver-level rules that need no cluster: statement classification, BEGIN rewriting,
the busy-retry curve, error translation, and the sync surface's thread confinement."""

from __future__ import annotations

import threading

import pytest

import dqliteclient.exceptions as client_exc
import dqlitedbapi
from dqlitedbapi import _busy, _sql
from dqlitedbapi.exceptions import (
    AmbiguousCommitError,
    DataError,
    IntegrityError,
    InterfaceError,
    OperationalError,
    ProgrammingError,
    is_no_transaction_error,
    translate,
)
from dqlitewire import SQLITE_BUSY, SQLITE_CONSTRAINT


class TestClassify:
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT 1",
            "  -- lead\n  select 1",
            "(SELECT 1)",
            "VALUES (1)",
            "PRAGMA table_info(t)",
            "EXPLAIN SELECT 1",
            "WITH c AS (SELECT 1) SELECT * FROM c",
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT x FROM c",
            "INSERT INTO t VALUES (1) RETURNING id",
            "DELETE FROM t\nRETURNING *",
        ],
    )
    def test_row_returning(self, sql: str) -> None:
        assert _sql.classify(sql).returns_rows

    @pytest.mark.parametrize(
        "sql",
        [
            "INSERT INTO t VALUES ('RETURNING')",
            "UPDATE t SET name = 'select' WHERE id = 1",
            "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
            "CREATE TABLE t (id INTEGER)",
            "BEGIN",
        ],
    )
    def test_not_row_returning(self, sql: str) -> None:
        assert not _sql.classify(sql).returns_rows

    @pytest.mark.parametrize(
        "sql",
        [
            "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
            "WITH c\nAS (SELECT 1) INSERT INTO t SELECT * FROM c",
            "WITH c\tAS\t(SELECT 1) INSERT INTO t SELECT * FROM c",
            "WITH c AS\n(SELECT 1) INSERT INTO t SELECT * FROM c",
            "WITH c /* x */AS (SELECT 1) INSERT INTO t SELECT * FROM c",
            "WITH c(x)\nAS (SELECT 1), d AS\n(SELECT 2) INSERT INTO t SELECT * FROM c",
            "WITH c(x)AS(SELECT 1) INSERT INTO t SELECT x FROM c",
            "WITH c(x)AS(SELECT 1 AS y) INSERT INTO t SELECT x FROM c",
            "WITH c(x)AS(SELECT 1)INSERT INTO t SELECT x FROM c",
            'WITH "my cte" AS (SELECT 1) INSERT INTO t SELECT * FROM "my cte"',
            "WITH [my cte] AS (SELECT 1) INSERT INTO t SELECT * FROM [my cte]",
            "WITH c AS MATERIALIZED (SELECT 1) INSERT INTO t SELECT * FROM c",
            "WITH c AS NOT MATERIALIZED (SELECT 1) INSERT INTO t SELECT * FROM c",
            "WITH c AS (WITH e AS (SELECT 1) SELECT * FROM e) INSERT INTO t SELECT * FROM c",
            "WITH c AS (SELECT ') AS (' AS x) INSERT INTO t SELECT * FROM c",
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) INSERT INTO t "
            "SELECT x FROM c",
            "WITH \ufeffc AS (SELECT 1) INSERT INTO t SELECT * FROM c",
            "WITH/**/c/**/AS/**/(/**/SELECT/**/1/**/)/**/INSERT/**/INTO t SELECT * FROM c",
        ],
    )
    def test_cte_prefix_skipped_whatever_the_spelling(self, sql: str) -> None:
        stmt = _sql.classify(sql)
        assert (stmt.keyword, stmt.is_insert, stmt.returns_rows) == ("INSERT", True, False)

    @pytest.mark.parametrize(
        ("sql", "keyword", "returns_rows"),
        [
            ("WITH replace AS (SELECT 1) SELECT * FROM replace", "SELECT", True),
            ("WITH c\nAS (SELECT 1) SELECT * FROM c", "SELECT", True),
            ("WITH c AS (SELECT 1) VALUES (1)", "VALUES", True),
            ("WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c RETURNING x", "INSERT", True),
            ("WITH c AS (SELECT 1) UPDATE t SET a = 1", "UPDATE", False),
            ("WITH c AS (SELECT 1) DELETE FROM t", "DELETE", False),
            ("WITH c AS (SELECT 1) REPLACE INTO t SELECT * FROM c", "REPLACE", False),
            ("WITH insert_ AS (SELECT 1), delete_ AS (SELECT 2) SELECT 1", "SELECT", True),
        ],
    )
    def test_cte_main_verb(self, sql: str, keyword: str, returns_rows: bool) -> None:
        stmt = _sql.classify(sql)
        assert (stmt.keyword, stmt.returns_rows) == (keyword, returns_rows)

    def test_dml_flags(self) -> None:
        stmt = _sql.classify("WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c")
        assert stmt.is_dml and stmt.is_insert and not stmt.is_pragma
        assert _sql.classify("REPLACE INTO t VALUES (1)").is_insert
        assert _sql.classify("UPDATE t SET a = 1").is_dml
        assert not _sql.classify("UPDATE t SET a = 1").is_insert
        assert _sql.classify("PRAGMA foreign_keys = ON").is_pragma
        assert _sql.classify("SAVEPOINT sp").is_tx_control


class TestRoutingInvariant:
    """An uncertain statement goes down the query path, never the exec path: the server
    runs a write sent as a query, but a row-returning statement sent as an exec fails and
    can leave the database write-locked."""

    @pytest.mark.parametrize(
        "sql",
        [
            "FROBNICATE t",
            "SELEC 1",
            '"t"',
            "?",
            "42",
            "'INSERT INTO t VALUES (1)'",
            "\u0131nsert into t values (1)",
            "INSERT\ufeffINTO t VALUES (1)",
            "x'00'",
            ")",
            "/* INSERT */ TABLE t",
        ],
    )
    def test_unclassifiable_or_unknown_leading_keyword(self, sql: str) -> None:
        assert _sql.classify(sql).returns_rows

    @pytest.mark.parametrize(
        "sql",
        [
            "INSERT INTO t VALUES (1) RETURNING id",
            "insert into t values (1) returning *",
            "INSERT INTO t VALUES (1)RETURNING(id)",
            "INSERT INTO t VALUES (1) /* c */RETURNING/* c */id",
            "UPDATE t SET a = 1\nRETURNING\ta",
            "DELETE FROM t RETURNING *",
            "REPLACE INTO t VALUES (1) RETURNING *",
            "WITH c AS (SELECT 1) DELETE FROM t RETURNING *",
            "INSERT INTO t (returning) VALUES (1)",
        ],
    )
    def test_returning(self, sql: str) -> None:
        assert _sql.classify(sql).returns_rows

    @pytest.mark.parametrize(
        "sql",
        [
            "WITH",
            "WITH c AS (SELECT 1)",
            "WITH c AS (SELECT 1",
            "WITH c AS SELECT 1 INSERT INTO t VALUES (1)",
            "WITH c AS (SELECT 1)) INSERT INTO t VALUES (1)",
            "WITH c AS (SELECT 1) FROBNICATE",
            "WITH c AS (SELECT 1) (INSERT INTO t VALUES (1))",
            'WITH c AS (SELECT 1) "insert" INTO t VALUES (1)',
            "WITH c AS (SELECT 1), INSERT INTO t VALUES (1)",
        ],
    )
    def test_cte_that_cannot_be_resolved(self, sql: str) -> None:
        stmt = _sql.classify(sql)
        assert stmt.returns_rows and stmt.keyword == "WITH" and not stmt.is_dml

    @pytest.mark.parametrize("sql", ["PRAGMA foreign_keys = ON", "EXPLAIN DELETE FROM t"])
    def test_statements_that_may_return_rows(self, sql: str) -> None:
        assert _sql.classify(sql).returns_rows

    def test_exec_only_for_a_known_verb_without_returning(self) -> None:
        for verb in sorted(_sql._NEVER_RETURNS_ROWS):
            assert not _sql.classify(f"{verb} x").returns_rows
        assert {"SELECT", "VALUES", "PRAGMA", "EXPLAIN", "WITH"}.isdisjoint(
            _sql._NEVER_RETURNS_ROWS
        )


class TestOneStatement:
    @pytest.mark.parametrize("sql", ["", "   ", "-- only a comment", "/* c */", ";", " ; -- x\n;"])
    def test_empty(self, sql: str) -> None:
        with pytest.raises(ProgrammingError, match="empty statement"):
            _sql.classify(sql)

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT 1; SELECT 2",
            "SELECT 1;SELECT 2;",
            "BEGIN; COMMIT",
            "SELECT ';'; SELECT 2",
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN DELETE FROM u; END; SELECT 1",
        ],
    )
    def test_multi_statement(self, sql: str) -> None:
        with pytest.raises(ProgrammingError, match="one statement"):
            _sql.classify(sql)

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT 1; -- done",
            "SELECT 1;;",
            "SELECT ';'",
            'SELECT 1 AS ";"',
            "SELECT 1 /* ; */",
            "SELECT 1 -- ; SELECT 2",
        ],
    )
    def test_trailing_semicolon_and_comment_allowed(self, sql: str) -> None:
        assert _sql.classify(sql).keyword == "SELECT"

    def test_trigger_body_is_one_statement(self) -> None:
        sql = "CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = 1; DELETE FROM u; END"
        assert _sql.classify(sql).keyword == "CREATE"

    def test_nul_rejected(self) -> None:
        with pytest.raises(ProgrammingError, match="null character"):
            _sql.classify("SELECT '\x00'")

    def test_non_str_rejected(self) -> None:
        with pytest.raises(ProgrammingError, match="str"):
            _sql.classify(b"SELECT 1")


def _placeholder_count(sql: str) -> int:
    return _sql.placeholder_count(_sql.classify(sql))


class TestPlaceholders:
    def test_literal_question_marks_ignored(self) -> None:
        assert _placeholder_count("SELECT '?', \"?\", ? -- ?\n, ?") == 2

    def test_huge_variable_number_is_refused(self) -> None:
        with pytest.raises(ProgrammingError, match="variable number too large"):
            _placeholder_count("SELECT ?" + "9" * 5000)

    def test_count_mismatch(self) -> None:
        with pytest.raises(ProgrammingError, match="Incorrect number of bindings"):
            _sql.check_placeholder_count(_placeholder_count("SELECT ?, ?"), (1,))

    @pytest.mark.parametrize(
        ("sql", "count"),
        [
            ("SELECT ?3", 3),
            ("SELECT ?1, ?1", 1),
            ("SELECT ?, ?1", 1),
            ("SELECT ?2, ?", 3),
            ("SELECT ?1, ?, ?5, ?", 6),
            ("SELECT a$b, ':x', \"@y\" FROM t", 0),
            ("SELECT [?], `?`, '?''?', x'3F' /* ? */", 0),
            ("SELECT 1 /* unterminated ?", 0),
            ("SELECT ?+?, ?-?", 4),
        ],
    )
    def test_numbered_placeholders_count_as_sqlite_does(self, sql: str, count: int) -> None:
        # SQLite binds what it is given and leaves the rest NULL, so a miscount is a silent NULL.
        assert _placeholder_count(sql) == count

    @pytest.mark.parametrize(
        ("sql", "name"),
        [
            ("INSERT INTO t VALUES (:x)", ":x"),
            ("SELECT @a, $b", "@a"),
            ("SELECT :name", ":name"),
            ("SELECT :1", ":1"),
            ("SELECT $1", "$1"),
            ("SELECT @1", "@1"),
            ("SELECT #x", "#x"),
            ("SELECT ?, :x", ":x"),
            ("SELECT x=:a", ":a"),
            ("SELECT :\u00e9", ":\u00e9"),
            ("SELECT $a::b(c)", "$a::b(c)"),
        ],
    )
    def test_named_placeholders_rejected(self, sql: str, name: str) -> None:
        with pytest.raises(ProgrammingError, match="named placeholders") as caught:
            _placeholder_count(sql)
        assert f"({name})" in str(caught.value)


class TestRewriteBegin:
    @pytest.mark.parametrize(
        ("mode", "expected"),
        [
            ("immediate", "BEGIN IMMEDIATE"),
            ("exclusive", "BEGIN EXCLUSIVE"),
            ("deferred", "begin transaction;"),
            ("read_only", "begin transaction;"),
        ],
    )
    def test_bare_begin(self, mode: str, expected: str) -> None:
        sql = "begin transaction;"
        assert _sql.rewrite_begin(sql, _sql.classify(sql), mode) == expected

    @pytest.mark.parametrize(
        "sql", ["BEGIN", "/* c */ BEGIN", "BEGIN -- x", "\ufeffbegin\n/* c */transaction ;"]
    )
    def test_bare_begin_whatever_the_comments(self, sql: str) -> None:
        assert _sql.rewrite_begin(sql, _sql.classify(sql), "immediate") == "BEGIN IMMEDIATE"

    @pytest.mark.parametrize(
        "sql",
        ["BEGIN DEFERRED", "BEGIN IMMEDIATE", "BEGIN EXCLUSIVE", "BEGIN TRANSACTION x", '"BEGIN"'],
    )
    def test_explicit_qualifier_untouched(self, sql: str) -> None:
        assert _sql.rewrite_begin(sql, _sql.classify(sql), "immediate") == sql


def _busy_timeout_pragma(sql: str) -> tuple[bool, int | None]:
    return _sql.busy_timeout_pragma(_sql.classify(sql))


class TestBusyTimeoutPragma:
    @pytest.mark.parametrize("sql", ["PRAGMA busy_timeout", "/* c */ pragma BUSY_TIMEOUT -- x"])
    def test_getter(self, sql: str) -> None:
        assert _busy_timeout_pragma(sql) == (True, None)

    @pytest.mark.parametrize(
        "sql",
        [
            "PRAGMA busy_timeout = 250",
            "pragma busy_timeout(250);",
            "PRAGMA busy_timeout=250",
            "PRAGMA /* c */ busy_timeout /* c */ = /* c */ 250",
        ],
    )
    def test_setter(self, sql: str) -> None:
        assert _busy_timeout_pragma(sql) == (True, 250)

    @pytest.mark.parametrize("value", ["-1", "0", str(2**31), "9" * 5000, "-" + "9" * 5000])
    def test_out_of_range_collapses_to_zero(self, value: str) -> None:
        assert _busy_timeout_pragma(f"PRAGMA busy_timeout = {value}") == (True, 0)

    @pytest.mark.parametrize(
        "sql",
        [
            "PRAGMA foreign_keys",
            "PRAGMA",
            "PRAGMA main.busy_timeout",
            'PRAGMA "busy_timeout"',
            "PRAGMA busy_timeout = ?",
            "PRAGMA busy_timeout = 1.5",
            "PRAGMA busy_timeout = '250'",
            "PRAGMA busy_timeout = 250 250",
            "PRAGMA busy_timeout(250",
            "PRAGMA busy_timeout =",
            "SELECT busy_timeout",
        ],
    )
    def test_other_pragma(self, sql: str) -> None:
        assert _busy_timeout_pragma(sql) == (False, None)


class TestBusyCurve:
    def test_follows_sqlite_delays_until_budget(self) -> None:
        delays = []
        attempt = 0
        while (delay := _busy.next_delay_ms(attempt, 100)) is not None:
            delays.append(delay)
            attempt += 1
        assert delays == [1, 2, 5, 10, 15, 20, 25, 22]
        assert sum(delays) == 100

    def test_zero_budget_never_retries(self) -> None:
        assert _busy.next_delay_ms(0, 0) is None

    def test_is_busy(self) -> None:
        assert _busy.is_busy(OperationalError("busy", code=SQLITE_BUSY))
        assert not _busy.is_busy(OperationalError("other", code=1))
        assert not _busy.is_busy(InterfaceError("x", code=SQLITE_BUSY))


class TestTranslate:
    def test_constraint_becomes_integrity_error(self) -> None:
        exc = client_exc.OperationalError(
            "dup", SQLITE_CONSTRAINT | (6 << 8), raw_message="dup raw"
        )
        mapped = translate(exc)
        assert isinstance(mapped, IntegrityError)
        assert mapped.code == exc.code and mapped.raw_message == "dup raw"

    def test_connection_error_keeps_code(self) -> None:
        mapped = translate(client_exc.DqliteConnectionError("gone", code=10250))
        assert type(mapped) is OperationalError and mapped.code == 10250

    def test_ambiguous_commit_keeps_its_class_and_code(self) -> None:
        exc = client_exc.AmbiguousCommitError("in doubt", 10506, raw_message="leadership lost")
        mapped = translate(exc)
        assert type(mapped) is AmbiguousCommitError
        assert (mapped.code, str(mapped), mapped.raw_message) == (
            10506,
            "in doubt",
            "leadership lost",
        )

    def test_ambiguous_connection_error_is_ambiguous_with_no_code(self) -> None:
        exc = client_exc.AmbiguousConnectionError("connection lost before the reply")
        assert isinstance(exc, client_exc.DqliteConnectionError)
        mapped = translate(exc)
        assert type(mapped) is AmbiguousCommitError
        assert mapped.code is None and mapped.sqlite_errorname is None
        assert not _busy.is_busy(mapped)
        assert not is_no_transaction_error(mapped)
        assert repr(mapped) == "AmbiguousCommitError('connection lost before the reply')"

    def test_policy_rejection_is_interface_error_with_prefix(self) -> None:
        mapped = translate(client_exc.ClusterPolicyError("denied"))
        assert isinstance(mapped, InterfaceError)
        assert str(mapped).startswith(dqlitedbapi.CLUSTER_POLICY_REJECTION_PREFIX)

    def test_data_error(self) -> None:
        assert isinstance(translate(client_exc.DataError("bad")), DataError)

    def test_foreign_exception_untouched(self) -> None:
        assert translate(KeyError("x")) is None


class TestSyncThreadConfinement:
    def test_other_thread_rejected_by_default(self) -> None:
        conn = dqlitedbapi.connect("127.0.0.1:1")
        caught: list[BaseException] = []

        def worker() -> None:
            try:
                conn.cursor()
            except BaseException as exc:  # noqa: BLE001
                caught.append(exc)

        t = threading.Thread(target=worker)
        t.start()
        t.join()
        conn.close()
        assert len(caught) == 1 and isinstance(caught[0], ProgrammingError)

    def test_check_same_thread_false_allows_other_threads(self) -> None:
        conn = dqlitedbapi.connect("127.0.0.1:1", check_same_thread=False)
        result: list[object] = []

        def worker() -> None:
            result.append(conn.cursor())

        t = threading.Thread(target=worker)
        t.start()
        t.join()
        conn.close()
        assert len(result) == 1

    def test_force_close_from_other_thread_is_allowed(self) -> None:
        conn = dqlitedbapi.connect("127.0.0.1:1")
        t = threading.Thread(target=conn.force_close_transport)
        t.start()
        t.join()
        assert conn.closed
        with pytest.raises(InterfaceError):
            conn.cursor()


class TestConstructorValidation:
    @pytest.mark.parametrize(
        "kwargs",
        [
            {"timeout": 0},
            {"timeout": True},
            {"close_timeout": -1.0},
            {"busy_timeout": -1},
            {"busy_timeout": "5"},
            {"max_total_rows": 0},
            {"session_mode": "fast"},
            {"database": " padded"},
            {"check_same_thread": 1},
        ],
    )
    def test_bad_argument_is_programming_error(self, kwargs: dict[str, object]) -> None:
        with pytest.raises(ProgrammingError):
            dqlitedbapi.connect("127.0.0.1:1", **kwargs)  # type: ignore[arg-type]

    def test_unknown_stdlib_kwarg_is_not_supported(self) -> None:
        with pytest.raises(dqlitedbapi.NotSupportedError, match="detect_types"):
            dqlitedbapi.connect("127.0.0.1:1", detect_types=1)
