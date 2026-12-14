"""``Error.connection_lost``: set where the error is made, read by sqlalchemy-dqlite."""

from __future__ import annotations

import asyncio
import pickle

import pytest

import dqliteclient.exceptions as client_exc
import dqlitedbapi
from dqlitedbapi import aio
from dqlitedbapi import exceptions as dbapi_exc
from dqlitedbapi.exceptions import translate
from dqlitewire import LEADER_ERROR_CODES, SQLITE_CORRUPT

_LEADER_CODE = next(iter(LEADER_ERROR_CODES))


@pytest.mark.parametrize(
    ("client_error", "lost"),
    [
        (client_exc.DqliteConnectionError("Connection closed by server"), True),
        (client_exc.DqliteConnectionError("Not connected"), True),
        (client_exc.ClusterError("Could not find leader"), True),
        (client_exc.ProtocolError("bad frame"), True),
        (client_exc.ClusterPolicyError("rejected"), False),
        (OSError("reset"), True),
        (TimeoutError("Connection to h:1 timed out"), True),
        (client_exc.OperationalError("not leader", _LEADER_CODE), True),
        (client_exc.AmbiguousCommitError("leadership lost", _LEADER_CODE), True),
        (client_exc.AmbiguousConnectionError("lost before the reply"), True),
        (client_exc.OperationalError("server is shutting down", 1), True),
        (client_exc.OperationalError("operation canceled", 1), True),
        (client_exc.OperationalError("no connection to remote server", 1), True),
        (client_exc.OperationalError("database disk image is malformed", SQLITE_CORRUPT), True),
        (client_exc.OperationalError("no such savepoint: sa_savepoint_1", 1), False),
        (client_exc.OperationalError("no such table: timed out", 1), False),
        (client_exc.OperationalError("UNIQUE constraint failed: t.id", 19), False),
        (client_exc.OperationalError("database is locked", 5), False),
        (client_exc.DataError("cannot encode"), False),
        (client_exc.InterfaceError("Connection is closed (id=1)"), True),
        (client_exc.InterfaceError("Connection used after fork; reconstruct it"), True),
        (client_exc.InterfaceError("DqliteConnection is bound to a different event loop"), True),
        (client_exc.InterfaceError("Cannot perform operation: another operation is"), False),
        (client_exc.InterfaceError("Nested transactions are not supported"), False),
        (client_exc.DqliteError("something new"), False),
    ],
)
def test_translate_sets_connection_lost(client_error: BaseException, lost: bool) -> None:
    mapped = translate(client_error)
    assert mapped is not None
    assert mapped.connection_lost is lost


def test_errors_made_by_hand_are_not_lost_unless_said() -> None:
    assert dbapi_exc.OperationalError("query timed out waiting for t").connection_lost is False
    assert dbapi_exc.OperationalError("x", code=_LEADER_CODE).connection_lost is False
    assert dbapi_exc.InterfaceError("x", connection_lost=True).connection_lost is True
    assert dbapi_exc.AmbiguousCommitError("x").connection_lost is True


def test_connection_lost_survives_pickling() -> None:
    error = dbapi_exc.OperationalError("gone", connection_lost=True)
    assert pickle.loads(pickle.dumps(error)).connection_lost is True


def test_closed_connection_errors_are_lost() -> None:
    async def scenario() -> None:
        connection = aio.AsyncConnection("localhost:19001")
        cursor = connection.cursor()
        await connection.close()
        with pytest.raises(dbapi_exc.InterfaceError) as closed:
            await connection.commit()
        assert closed.value.connection_lost is True
        with pytest.raises(dbapi_exc.InterfaceError) as cursor_closed:
            await cursor.execute("SELECT 1")
        assert cursor_closed.value.connection_lost is True

    asyncio.run(scenario())


def test_closed_cursor_on_an_open_connection_is_not_lost() -> None:
    async def scenario() -> None:
        connection = aio.AsyncConnection("localhost:19001")
        cursor = connection.cursor()
        cursor.close()
        with pytest.raises(dbapi_exc.InterfaceError) as closed:
            await cursor.execute("SELECT 1")
        assert closed.value.connection_lost is False
        await connection.close()

    asyncio.run(scenario())


def test_connection_used_from_another_loop_is_lost() -> None:
    connection = aio.AsyncConnection("localhost:19001")

    async def bind() -> None:
        connection._get_lock()

    asyncio.run(bind())
    with pytest.raises(dbapi_exc.InterfaceError, match="different event loop") as wrong_loop:
        asyncio.run(bind())
    assert wrong_loop.value.connection_lost is True


def test_failed_connect_is_lost() -> None:
    connection = dqlitedbapi.connect("127.0.0.1:1", timeout=2.0)
    try:
        with pytest.raises(dbapi_exc.OperationalError, match="Failed to connect") as failed:
            connection.connect()
        assert failed.value.connection_lost is True
    finally:
        connection.close()
