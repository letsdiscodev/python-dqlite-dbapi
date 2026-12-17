"""A write whose outcome is in doubt surfaces as AmbiguousCommitError; other failures stay plain.

The client decides which requests are in doubt, so these tests run the real
``dqliteclient.DqliteConnection`` over a scripted protocol object.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

import pytest

import dqliteclient.exceptions as client_exc
import dqlitedbapi
from dqliteclient import DqliteConnection
from dqlitedbapi.aio import AsyncConnection
from dqlitedbapi.exceptions import (
    AMBIGUOUS_COMMIT_CODES,
    AmbiguousCommitError,
    OperationalError,
)
from dqlitewire import LEADER_ERROR_CODES, SQLITE_ERROR, ValueType

IN_DOUBT_CODES = sorted(AMBIGUOUS_COMMIT_CODES)
NOT_LEADER = min(LEADER_ERROR_CODES - AMBIGUOUS_COMMIT_CODES)
INT = int(ValueType.INTEGER)


class FakeProtocol:
    """Stands in for ``DqliteProtocol``: records statements and raises the queued errors.

    ``errors`` is consumed one entry per request, ``None`` meaning success; ``fail_on``
    is keyed by the exact SQL text.
    """

    def __init__(self) -> None:
        self.is_alive = True
        self.sent: list[str] = []
        self.errors: list[BaseException | None] = []
        self.fail_on: dict[str, BaseException] = {}

    def _request(self, sql: str) -> None:
        self.sent.append(sql)
        if sql in self.fail_on:
            raise self.fail_on.pop(sql)
        if self.errors and (error := self.errors.pop(0)) is not None:
            raise error

    async def exec_sql(self, db_id: int, sql: str, params: Any) -> tuple[int, int]:
        self._request(sql)
        return (0, 1)

    async def query_sql_typed(
        self, db_id: int, sql: str, params: Any
    ) -> tuple[list[str], list[int], list[list[int]], list[list[Any]]]:
        self._request(sql)
        return (["x"], [INT], [[INT]], [[1]])

    def close(self) -> None:
        self.is_alive = False

    async def wait_closed(self) -> None:
        pass


def leadership_lost(code: int = IN_DOUBT_CODES[0]) -> client_exc.OperationalError:
    return client_exc.OperationalError("leadership lost", code)


def lost_reply() -> client_exc.DqliteConnectionError:
    return client_exc.DqliteConnectionError("Read failed: connection reset")


FAILURES: dict[str, Callable[[], BaseException]] = {
    "leadership-lost": leadership_lost,
    "lost-reply": lost_reply,
}


def real_client(proto: FakeProtocol) -> DqliteConnection:
    client = DqliteConnection("localhost:19001")
    client._protocol = proto  # type: ignore[assignment]
    client._db_id = 0
    client._state.connected = True
    return client


@pytest.fixture
def proto() -> FakeProtocol:
    return FakeProtocol()


@pytest.fixture
def aconn(proto: FakeProtocol) -> AsyncConnection:
    conn = AsyncConnection("localhost:19001", busy_timeout=0.05)
    conn._client = real_client(proto)
    return conn


@pytest.fixture
def conn(proto: FakeProtocol) -> Iterator[dqlitedbapi.Connection]:
    connection = dqlitedbapi.connect("localhost:19001", busy_timeout=0.05)
    connection._async._client = real_client(proto)
    yield connection
    connection.close()


class TestLeadershipLost:
    @pytest.mark.parametrize("code", IN_DOUBT_CODES)
    @pytest.mark.parametrize(
        "sql",
        [
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET v = 1",
            "DELETE FROM t",
            "REPLACE INTO t VALUES (1)",
            "INSERT INTO t VALUES (1) RETURNING id",
            "CREATE TABLE u (id INTEGER)",
        ],
    )
    async def test_on_autocommit_write_is_ambiguous(
        self, aconn: AsyncConnection, proto: FakeProtocol, sql: str, code: int
    ) -> None:
        original = leadership_lost(code)
        proto.errors.append(original)
        with pytest.raises(AmbiguousCommitError) as info:
            await aconn.execute(sql)
        assert info.value.code == code
        assert info.value.raw_message == "leadership lost"
        cause = info.value.__cause__
        assert isinstance(cause, client_exc.AmbiguousCommitError)
        assert cause.__cause__ is original

    @pytest.mark.parametrize("code", IN_DOUBT_CODES)
    @pytest.mark.parametrize("via_statement", [False, True])
    async def test_on_commit_is_ambiguous(
        self, aconn: AsyncConnection, proto: FakeProtocol, via_statement: bool, code: int
    ) -> None:
        await aconn.execute("BEGIN")
        proto.errors.append(leadership_lost(code))
        with pytest.raises(AmbiguousCommitError) as info:
            if via_statement:
                await aconn.execute("COMMIT")
            else:
                await aconn.commit()
        assert info.value.code == code

    @pytest.mark.parametrize("code", IN_DOUBT_CODES)
    async def test_on_release_is_ambiguous(
        self, aconn: AsyncConnection, proto: FakeProtocol, code: int
    ) -> None:
        await aconn.execute("SAVEPOINT a")
        proto.errors.append(leadership_lost(code))
        with pytest.raises(AmbiguousCommitError):
            await aconn.execute("RELEASE a")

    async def test_on_a_read_is_a_plain_failure(
        self, aconn: AsyncConnection, proto: FakeProtocol
    ) -> None:
        proto.errors.append(leadership_lost())
        with pytest.raises(OperationalError) as info:
            await aconn.execute("SELECT 1")
        assert type(info.value) is OperationalError

    @pytest.mark.parametrize("via_statement", [False, True])
    async def test_not_leader_is_a_plain_failure(
        self, aconn: AsyncConnection, proto: FakeProtocol, via_statement: bool
    ) -> None:
        if not via_statement:
            await aconn.execute("BEGIN")
        proto.errors.append(client_exc.OperationalError("not leader", NOT_LEADER))
        with pytest.raises(OperationalError) as info:
            if via_statement:
                await aconn.execute("INSERT INTO t VALUES (1)")
            else:
                await aconn.commit()
        assert type(info.value) is OperationalError
        assert info.value.code == NOT_LEADER


class TestLostReply:
    @pytest.mark.parametrize(
        "lost",
        [
            client_exc.DqliteConnectionError("Server read timed out"),
            client_exc.ProtocolError("bad frame"),
        ],
    )
    async def test_on_autocommit_write_is_ambiguous(
        self, aconn: AsyncConnection, proto: FakeProtocol, lost: BaseException
    ) -> None:
        proto.errors.append(lost)
        with pytest.raises(AmbiguousCommitError, match=str(lost)) as info:
            await aconn.execute("INSERT INTO t VALUES (1)")
        assert info.value.code is None
        assert info.value.sqlite_errorname is None
        cause = info.value.__cause__
        assert isinstance(cause, client_exc.AmbiguousConnectionError)
        assert cause.__cause__ is lost
        assert aconn.invalidated

    @pytest.mark.parametrize("via_statement", [False, True])
    async def test_on_commit_is_ambiguous(
        self, aconn: AsyncConnection, proto: FakeProtocol, via_statement: bool
    ) -> None:
        await aconn.execute("BEGIN")
        proto.errors.append(lost_reply())
        with pytest.raises(AmbiguousCommitError) as info:
            if via_statement:
                await aconn.execute("COMMIT")
            else:
                await aconn.commit()
        assert info.value.code is None
        assert aconn.invalidated

    @pytest.mark.parametrize(
        "sql",
        [
            "PRAGMA user_version = 42",
            "pragma main.application_id=7",
            "PRAGMA user_version(42)",
            'PRAGMA "main".user_version = 5',
            "PRAGMA [main].user_version=5",
        ],
    )
    async def test_on_autocommit_pragma_with_a_value_is_ambiguous(
        self, aconn: AsyncConnection, proto: FakeProtocol, sql: str
    ) -> None:
        proto.errors.append(lost_reply())
        with pytest.raises(AmbiguousCommitError):
            await aconn.execute(sql)

    async def test_pragma_that_only_reads_and_is_not_listed_is_over_reported(
        self, aconn: AsyncConnection, proto: FakeProtocol
    ) -> None:
        proto.errors.append(lost_reply())
        with pytest.raises(AmbiguousCommitError):
            await aconn.execute("PRAGMA integrity_check(10)")

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT 1",
            "PRAGMA user_version",
            "WITH c\nAS (SELECT 1) SELECT * FROM c",
            "PRAGMA table_info(t)",
            "PRAGMA foreign_keys = ON",
            "PRAGMA query_only = 1",
        ],
    )
    async def test_on_a_read_is_a_plain_failure(
        self, aconn: AsyncConnection, proto: FakeProtocol, sql: str
    ) -> None:
        proto.errors.append(lost_reply())
        with pytest.raises(OperationalError) as info:
            await aconn.execute(sql)
        assert type(info.value) is OperationalError
        assert aconn.invalidated

    async def test_on_rollback_is_a_plain_failure(
        self, aconn: AsyncConnection, proto: FakeProtocol
    ) -> None:
        await aconn.execute("BEGIN")
        proto.errors.append(lost_reply())
        with pytest.raises(OperationalError) as info:
            await aconn.rollback()
        assert type(info.value) is OperationalError

    async def test_session_already_closed_before_sending_is_a_plain_failure(
        self, aconn: AsyncConnection, proto: FakeProtocol
    ) -> None:
        proto.is_alive = False
        with pytest.raises(OperationalError, match="Not connected") as info:
            await aconn.execute("INSERT INTO t VALUES (1)")
        assert type(info.value) is OperationalError
        assert proto.sent == []


class TestTransactionScope:
    @pytest.mark.parametrize("failure", FAILURES)
    async def test_write_inside_begin_is_a_plain_failure(
        self, aconn: AsyncConnection, proto: FakeProtocol, failure: str
    ) -> None:
        await aconn.execute("BEGIN")
        proto.errors.append(FAILURES[failure]())
        with pytest.raises(OperationalError) as info:
            await aconn.execute("INSERT INTO t VALUES (1)")
        assert type(info.value) is OperationalError

    @pytest.mark.parametrize("failure", FAILURES)
    async def test_write_after_a_released_savepoint_is_ambiguous(
        self, aconn: AsyncConnection, proto: FakeProtocol, failure: str
    ) -> None:
        await aconn.execute("SAVEPOINT a")
        await aconn.execute("RELEASE a")
        assert aconn.in_transaction
        proto.errors.append(FAILURES[failure]())
        with pytest.raises(AmbiguousCommitError):
            await aconn.execute("INSERT INTO t VALUES (1)")

    @pytest.mark.parametrize("failure", FAILURES)
    async def test_transaction_block_commit_is_ambiguous(
        self, aconn: AsyncConnection, proto: FakeProtocol, failure: str
    ) -> None:
        proto.fail_on["COMMIT"] = FAILURES[failure]()
        with pytest.raises(AmbiguousCommitError):
            async with aconn.transaction():
                await aconn.execute("INSERT INTO t VALUES (1)")
        assert proto.sent == ["BEGIN IMMEDIATE", "INSERT INTO t VALUES (1)", "COMMIT"]
        if not aconn.closed:
            async with aconn.transaction():
                pass

    @pytest.mark.parametrize("failure", FAILURES)
    async def test_connection_context_manager_commit_is_ambiguous(
        self, aconn: AsyncConnection, proto: FakeProtocol, failure: str
    ) -> None:
        proto.fail_on["COMMIT"] = FAILURES[failure]()
        with pytest.raises(AmbiguousCommitError):
            async with aconn:
                await aconn.execute("BEGIN")
                await aconn.execute("INSERT INTO t VALUES (1)")

    @pytest.mark.parametrize("verb", ["commit", "rollback"])
    async def test_commit_and_rollback_after_a_released_savepoint_are_silent(
        self, aconn: AsyncConnection, proto: FakeProtocol, verb: str
    ) -> None:
        """The client cannot tell whether a transaction is open, so the driver asks the
        server; "no transaction is active" means there was nothing to end."""
        await aconn.execute("SAVEPOINT a")
        await aconn.execute("RELEASE a")
        proto.errors.append(
            client_exc.OperationalError(f"cannot {verb} - no transaction is active", SQLITE_ERROR)
        )
        await getattr(aconn, verb)()
        assert proto.sent[-1] == verb.upper()
        assert not aconn.in_transaction
        await getattr(aconn, verb)()
        assert proto.sent[-1] == verb.upper() and len(proto.sent) == 3


class TestExecutemany:
    @pytest.mark.parametrize("failure", FAILURES)
    async def test_later_iteration_in_doubt_reports_the_completed_ones(
        self, aconn: AsyncConnection, proto: FakeProtocol, failure: str
    ) -> None:
        cur = aconn.cursor()
        proto.errors += [None, FAILURES[failure]()]
        with pytest.raises(AmbiguousCommitError):
            await cur.executemany("INSERT INTO t VALUES (?)", [(1,), (2,), (3,)])
        assert cur.completed_iterations == 1
        assert cur.rowcount == -1
        assert len(proto.sent) == 2

    async def test_later_iteration_inside_begin_is_a_plain_failure(
        self, aconn: AsyncConnection, proto: FakeProtocol
    ) -> None:
        cur = aconn.cursor()
        await cur.execute("BEGIN")
        proto.errors += [None, lost_reply()]
        with pytest.raises(OperationalError) as info:
            await cur.executemany("INSERT INTO t VALUES (?)", [(1,), (2,)])
        assert type(info.value) is OperationalError
        assert cur.completed_iterations == 1


class TestSyncSurface:
    @pytest.mark.parametrize("failure", FAILURES)
    def test_autocommit_write_is_ambiguous(
        self, conn: dqlitedbapi.Connection, proto: FakeProtocol, failure: str
    ) -> None:
        proto.errors.append(FAILURES[failure]())
        with pytest.raises(AmbiguousCommitError):
            conn.cursor().execute("INSERT INTO t VALUES (1)")

    @pytest.mark.parametrize("failure", FAILURES)
    def test_commit_is_ambiguous(
        self, conn: dqlitedbapi.Connection, proto: FakeProtocol, failure: str
    ) -> None:
        conn.execute("BEGIN")
        conn.execute("INSERT INTO t VALUES (1)")
        proto.errors.append(FAILURES[failure]())
        with pytest.raises(AmbiguousCommitError):
            conn.commit()

    def test_transaction_block_commit_is_ambiguous(
        self, conn: dqlitedbapi.Connection, proto: FakeProtocol
    ) -> None:
        proto.fail_on["COMMIT"] = lost_reply()
        with pytest.raises(AmbiguousCommitError), conn.transaction():
            conn.execute("INSERT INTO t VALUES (1)")
        assert conn.invalidated

    def test_connection_context_manager_commit_is_ambiguous(
        self, conn: dqlitedbapi.Connection, proto: FakeProtocol
    ) -> None:
        proto.fail_on["COMMIT"] = leadership_lost()
        with pytest.raises(AmbiguousCommitError), conn:
            conn.execute("BEGIN")

    def test_executemany_later_iteration_reports_the_completed_ones(
        self, conn: dqlitedbapi.Connection, proto: FakeProtocol
    ) -> None:
        cur = conn.cursor()
        proto.errors += [None, lost_reply()]
        with pytest.raises(AmbiguousCommitError):
            cur.executemany("INSERT INTO t VALUES (?)", [(1,), (2,)])
        assert cur.completed_iterations == 1

    def test_write_inside_begin_is_a_plain_failure(
        self, conn: dqlitedbapi.Connection, proto: FakeProtocol
    ) -> None:
        conn.execute("BEGIN")
        proto.errors.append(lost_reply())
        with pytest.raises(OperationalError) as info:
            conn.execute("INSERT INTO t VALUES (1)")
        assert type(info.value) is OperationalError
