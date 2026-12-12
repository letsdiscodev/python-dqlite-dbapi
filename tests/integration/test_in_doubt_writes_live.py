"""Live: a write whose reply is lost raises AmbiguousCommitError when it may have been applied.

The loss is simulated for one connection by a ``dial_func`` whose reader stops delivering
the server's replies; the cluster itself is not disturbed. Each test uses its own database.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Iterator

import pytest

import dqliteclient.exceptions as client_exc
import dqlitedbapi
from dqlitedbapi.aio import AsyncConnection, aconnect
from dqlitedbapi.exceptions import AmbiguousCommitError, OperationalError

pytestmark = pytest.mark.integration


class ReplyDroppingDialer:
    def __init__(self) -> None:
        self.drop_replies = False

    async def __call__(self, address: str) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        host, _, port = address.rpartition(":")
        reader, writer = await asyncio.open_connection(host, int(port))
        return _Reader(reader, self), writer  # type: ignore[return-value]


class _Reader:
    def __init__(self, reader: asyncio.StreamReader, dialer: ReplyDroppingDialer) -> None:
        self._reader = reader
        self._dialer = dialer

    async def read(self, n: int) -> bytes:
        if self._dialer.drop_replies:
            await asyncio.Event().wait()  # until the driver's read deadline
        return await self._reader.read(n)

    def at_eof(self) -> bool:
        return self._reader.at_eof()


class Scene:
    def __init__(self, address: str) -> None:
        self.address = address
        self.database = "in_doubt_" + uuid.uuid4().hex
        self.dialer = ReplyDroppingDialer()
        self._observer = dqlitedbapi.connect(address, database=self.database, busy_timeout=20)

    def create_table(self) -> None:
        self._observer.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")

    def rows(self) -> list[int]:
        """Ids in ``t``, read over a separate connection."""
        return [row[0] for row in self._observer.execute("SELECT id FROM t").fetchall()]

    def close(self) -> None:
        self._observer.execute("DROP TABLE IF EXISTS t")
        self._observer.close()

    async def aconnect(self) -> AsyncConnection:
        return await aconnect(
            self.address, database=self.database, timeout=1.5, dial_func=self.dialer
        )

    def connect(self) -> dqlitedbapi.Connection:
        return dqlitedbapi.connect(
            self.address, database=self.database, timeout=1.5, dial_func=self.dialer
        )


@pytest.fixture
def scene(cluster_address: str) -> Iterator[Scene]:
    scene = Scene(cluster_address)
    try:
        scene.create_table()
        yield scene
    finally:
        scene.close()


def assert_lost_session(exc: AmbiguousCommitError) -> None:
    assert exc.code is None
    assert isinstance(exc.__cause__, client_exc.AmbiguousConnectionError)


async def test_async_autocommit_write_whose_reply_is_lost_is_ambiguous_and_applied(
    scene: Scene,
) -> None:
    conn = await scene.aconnect()
    try:
        scene.dialer.drop_replies = True
        with pytest.raises(AmbiguousCommitError) as info:
            await conn.execute("INSERT INTO t VALUES (42)")
        assert_lost_session(info.value)
        assert conn.invalidated
    finally:
        await conn.close()
    assert scene.rows() == [42]


async def test_async_commit_whose_reply_is_lost_is_ambiguous_and_applied(scene: Scene) -> None:
    conn = await scene.aconnect()
    try:
        await conn.execute("BEGIN")
        await conn.execute("INSERT INTO t VALUES (7)")
        scene.dialer.drop_replies = True
        with pytest.raises(AmbiguousCommitError) as info:
            await conn.commit()
        assert_lost_session(info.value)
    finally:
        await conn.close()
    assert scene.rows() == [7]


async def test_async_write_inside_a_transaction_whose_reply_is_lost_is_plain_and_not_applied(
    scene: Scene,
) -> None:
    """The server's transaction ends with the session."""
    conn = await scene.aconnect()
    try:
        await conn.execute("BEGIN")
        scene.dialer.drop_replies = True
        with pytest.raises(OperationalError) as info:
            await conn.execute("INSERT INTO t VALUES (3)")
        assert type(info.value) is OperationalError
    finally:
        await conn.close()
    assert scene.rows() == []


def test_sync_autocommit_write_whose_reply_is_lost_is_ambiguous_and_applied(scene: Scene) -> None:
    conn = scene.connect()
    try:
        conn.connect()
        scene.dialer.drop_replies = True
        with pytest.raises(AmbiguousCommitError) as info:
            conn.execute("INSERT INTO t VALUES (42)")
        assert_lost_session(info.value)
        assert conn.invalidated
    finally:
        conn.close()
    assert scene.rows() == [42]


def test_sync_commit_whose_reply_is_lost_is_ambiguous_and_applied(scene: Scene) -> None:
    conn = scene.connect()
    try:
        with pytest.raises(AmbiguousCommitError) as info, conn:
            conn.execute("BEGIN")
            conn.execute("INSERT INTO t VALUES (7)")
            scene.dialer.drop_replies = True
        assert_lost_session(info.value)
    finally:
        conn.close()
    assert scene.rows() == [7]
