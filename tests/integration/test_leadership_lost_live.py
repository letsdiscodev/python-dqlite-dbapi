"""Live, opt-in: a write is replicated, then its leader steps down before confirming it.

Runs on the testlib's netfault cluster, where the leader can be made deaf to its followers.
Skipped unless ``DQLITE_NETFAULT=1``.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING

import pytest

from dqlitedbapi.aio import aconnect
from dqlitedbapi.exceptions import AMBIGUOUS_COMMIT_CODES, AmbiguousCommitError, Error

if TYPE_CHECKING:
    from dqlitetestlib import NetfaultCluster  # type: ignore[import-not-found]

pytestmark = pytest.mark.integration


async def test_autocommit_write_when_the_leader_steps_down_is_ambiguous_and_applied(
    netfault_cluster: NetfaultCluster,
) -> None:
    database = "leadership_lost_" + uuid.uuid4().hex
    leader = await netfault_cluster.control.find_leader()
    # Stepping down takes about two election timeouts; the read timeout must not fire first.
    conn = await aconnect(leader, database=database, timeout=60)
    try:
        await conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        async with netfault_cluster.isolate_from_followers(leader):
            with pytest.raises(AmbiguousCommitError) as info:
                await conn.execute("INSERT INTO t VALUES (42)")
    finally:
        await conn.close()
    assert info.value.code in AMBIGUOUS_COMMIT_CODES  # leadership lost, not a lost session

    # The followers received the entry, so whichever is elected commits it.
    assert await _rows(netfault_cluster.addresses, database) == [(42,)]


async def _rows(addresses: list[str], database: str) -> list[tuple[int, ...]]:
    last: Exception | None = None
    for address in addresses * 40:  # until a new leader is elected
        try:
            conn = await aconnect(address, database=database, timeout=5)
            try:
                cursor = await conn.execute("SELECT id FROM t")
                return list(await cursor.fetchall())
            finally:
                await conn.close()
        except (Error, OSError) as exc:
            last = exc
            await asyncio.sleep(0.5)
    raise AssertionError(f"could not read the table back: {last!r}")
