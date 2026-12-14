"""Live: a write whose reply is lost raises AmbiguousCommitError when it may have been applied.

The loss is simulated for one connection by the testlib's fault proxy, given as its
``dial_func``; the cluster itself is not disturbed. Each test uses its own database.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import TYPE_CHECKING

import pytest

import dqliteclient.exceptions as client_exc
import dqlitedbapi
from dqlitedbapi.aio import AsyncConnection, aconnect
from dqlitedbapi.exceptions import AMBIGUOUS_COMMIT_CODES, AmbiguousCommitError, OperationalError

if TYPE_CHECKING:
    from dqlitetestlib import FaultProxy  # type: ignore[import-not-found]

pytestmark = pytest.mark.integration

LEADERSHIP_LOST = 10506  # SQLITE_IOERR_LEADERSHIP_LOST


class Scene:
    def __init__(self, address: str, proxy: FaultProxy) -> None:
        self.address = address
        self.proxy = proxy
        self.database = "in_doubt_" + uuid.uuid4().hex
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
            self.address, database=self.database, timeout=1.5, dial_func=self.proxy.dial
        )

    def connect(self) -> dqlitedbapi.Connection:
        return dqlitedbapi.connect(
            self.address, database=self.database, timeout=1.5, dial_func=self.proxy.dial
        )


@pytest.fixture
def scene(cluster_address: str, fault_proxy: FaultProxy) -> Iterator[Scene]:
    scene = Scene(cluster_address, fault_proxy)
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
        scene.proxy.drop_replies = True
        with pytest.raises(AmbiguousCommitError) as info:
            await conn.execute("INSERT INTO t VALUES (42)")
        assert_lost_session(info.value)
        assert conn.invalidated
    finally:
        await conn.close()
    assert scene.rows() == [42]


async def test_async_write_answered_by_a_connection_reset_is_ambiguous_and_applied(
    scene: Scene,
) -> None:
    conn = await scene.aconnect()
    try:
        scene.proxy.reset_on_next_reply()
        with pytest.raises(AmbiguousCommitError) as info:
            await conn.execute("INSERT INTO t VALUES (43)")
        assert_lost_session(info.value)
    finally:
        await conn.close()
    assert scene.rows() == [43]


async def test_async_write_whose_reply_is_cut_short_is_ambiguous_and_applied(scene: Scene) -> None:
    conn = await scene.aconnect()
    try:
        scene.proxy.truncate_next_reply(5)
        with pytest.raises(AmbiguousCommitError) as info:
            await conn.execute("INSERT INTO t VALUES (44)")
        assert_lost_session(info.value)
    finally:
        await conn.close()
    assert scene.rows() == [44]


async def test_async_write_answered_with_leadership_lost_is_ambiguous_and_applied(
    scene: Scene,
) -> None:
    """The proxy swaps the leader's success reply for the failure a leader sends when it
    steps down after replicating the write. ``test_leadership_lost_live`` gets that failure
    from a real step-down."""
    conn = await scene.aconnect()
    try:
        scene.proxy.fail_next_reply(LEADERSHIP_LOST, "leadership lost")
        with pytest.raises(AmbiguousCommitError) as info:
            await conn.execute("INSERT INTO t VALUES (45)")
        assert info.value.code == LEADERSHIP_LOST
        assert LEADERSHIP_LOST in AMBIGUOUS_COMMIT_CODES
    finally:
        await conn.close()
    assert scene.rows() == [45]


async def test_async_commit_whose_reply_is_lost_is_ambiguous_and_applied(scene: Scene) -> None:
    conn = await scene.aconnect()
    try:
        await conn.execute("BEGIN")
        await conn.execute("INSERT INTO t VALUES (7)")
        scene.proxy.drop_replies = True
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
        scene.proxy.drop_replies = True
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
        scene.proxy.drop_replies = True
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
            scene.proxy.drop_replies = True
        assert_lost_session(info.value)
    finally:
        conn.close()
    assert scene.rows() == [7]


def test_sync_commit_answered_with_leadership_lost_is_ambiguous_and_applied(scene: Scene) -> None:
    conn = scene.connect()
    try:
        conn.execute("BEGIN")
        conn.execute("INSERT INTO t VALUES (8)")
        scene.proxy.fail_next_reply(LEADERSHIP_LOST, "leadership lost")
        with pytest.raises(AmbiguousCommitError) as info:
            conn.commit()
        assert info.value.code == LEADERSHIP_LOST
    finally:
        conn.close()
    assert scene.rows() == [8]
