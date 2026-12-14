# Architecture

This page records the design decisions behind `dqlite-dbapi`. The user-facing
behaviour they produce is documented in [Transactions](transactions.md) and
[Differences from `sqlite3`](differences-from-sqlite3.md).

## Layering

```
dqlitedbapi          sync PEP 249 surface: Connection, Cursor
    │  one daemon thread + asyncio loop per Connection
dqlitedbapi.aio      async surface: AsyncConnection, AsyncCursor  ← all driver logic
    │
dqliteclient         DqliteConnection (wire session), ClusterClient (leader discovery)
```

All driver logic lives in `dqlitedbapi.aio`. The sync package is a thin
adapter: a sync `Connection` owns one `AsyncConnection` and one background
thread running an asyncio event loop; every sync method submits the matching
coroutine to that loop and blocks on the result. Fetch methods never hop to
the loop: results are fully buffered at execute time, so the sync cursor reads
the buffer directly.

Modules:

| Module | Responsibility |
| --- | --- |
| `aio/connection.py` | `AsyncConnection`: lifecycle, transactions, session mode, operation lock |
| `aio/cursor.py` | `AsyncCursor`: execute / executemany, result buffering, description |
| `connection.py`, `cursor.py` | sync adapters over the async classes |
| `_module.py` | module-level PEP 249 constants (`apilevel`, `paramstyle`, `sqlite_version_info`) |
| `_stubs.py` | stdlib `sqlite3` methods with no dqlite counterpart, raising `NotSupportedError` |
| `_loop.py` | the background loop thread used by the sync adapter |
| `_sql.py` | statement classification (query or exec path, DML verbs, parameter count, BEGIN rewrite, PRAGMA intercept) |
| `_busy.py` | `SQLITE_BUSY` retry curve |
| `exceptions.py` | PEP 249 hierarchy and the client-error to dbapi-error mapping |
| `types.py`, `row.py` | type objects, constructors, adapters, datetime codecs, `Row` |

SQL text is read in one place: the lexer in `dqliteclient.sql`, which follows
SQLite's tokenizer and which the client also uses for its own transaction
tracking (see "SQL lexer" in the client's `docs/architecture.md`). Each
statement is tokenized once, in `_sql.classify`, and every rule below is
applied to that token list; `_sql.py` holds only the rules the driver adds on
top. `tests/test_sql_differential.py` checks them against the standard
library's `sqlite3`.

## Connection lifecycle

- Constructing a connection validates its arguments and does no I/O.
- The first operation (or an explicit `connect()` / `aconnect()`) resolves
  the cluster leader from the seed address through `ClusterClient`, opens the
  wire session against the leader, and applies the session mode.
- **An invalidated connection is a closed connection.** When the underlying
  wire session is lost (transport error, leader change, cancellation or
  interrupt during an operation), `closed` becomes `True`, `invalidated`
  becomes `True`, and every further operation raises `InterfaceError`. The
  driver never reconnects silently: a reconnect would drop transaction state
  the caller believes is still open. Pools (SQLAlchemy's included) discard the
  connection and open a fresh one.
- `close()` is idempotent and does not roll back (stdlib `sqlite3` parity).
- `force_close_transport()` is synchronous, thread-safe, never raises, and
  tears the socket down without waiting for an in-flight operation. It exists
  for pool `terminate` paths and for shutting down from a thread that is not
  the connection's owner.

## Threading and concurrency

### Sync surface

- `check_same_thread=True` (default): every method except
  `force_close_transport()` must be called from the thread that created the
  connection; other threads get `ProgrammingError`.
- `check_same_thread=False`: any thread may call the connection. Calls are
  serialised by a lock. Cursors are still single-thread objects, as in
  `sqlite3`: share the connection, give each thread its own cursor.
- **Interrupts close the connection.** A `KeyboardInterrupt` or `SystemExit`
  delivered while a call is blocked cancels the in-flight operation,
  force-closes the connection, and propagates. The driver must not be
  re-entered from a signal handler; that case is out of contract.
- The sync side imposes no deadline of its own. Every await in the async
  layer is already bounded by the client's per-RPC timeouts, so a blocked sync
  call ends when those fire or when `force_close_transport()` is called from
  another thread.

### Async surface

- An `AsyncConnection` binds to the event loop it first runs on. Using it
  from another loop raises `InterfaceError`; it cannot be shared across
  `asyncio.run()` calls or threads.
- One operation at a time: an `asyncio.Lock` serialises execute, commit and
  rollback across tasks on the same loop. Waiting tasks queue rather than
  fail. A cursor is a single-task object.
- Cancellation during a wire round-trip invalidates the connection (see
  above), because the server-side effect of the interrupted statement is
  unknown.

## Statements

- One statement per `execute()`; a second statement after `;` raises
  `ProgrammingError` before any network round-trip. `CREATE TRIGGER` bodies
  are understood, so their inner `;` do not count.
- Empty, comment-only, and NUL-containing SQL raise `ProgrammingError`.
- Parameters are counted as SQLite counts them: a `?` takes the next index,
  `?NNN` is index NNN, so `SELECT ?1, ?1` takes one parameter and `SELECT ?3`
  takes three. A count that does not match the supplied sequence raises
  `ProgrammingError` client-side. This check is the only one: the server binds
  what it is given and leaves the rest `NULL`.
- Named variables (`:name`, `@name`, `$name`, `#name`, and the same with a
  number, such as `:1` or `$1`) raise `ProgrammingError` in `execute()` and
  `executemany()` alike. The paramstyle is `qmark`, and a name sent to the
  server unbound would be a silent `NULL`.
- The statement's verb is its leading keyword, or for a `WITH` the verb of the
  statement after the CTEs, found by structure whatever the white space,
  quoting or CTE names.
- **Routing invariant: an uncertain statement goes down the query path, never
  the exec path.** The exec path is used only when the verb is known never to
  return rows (`INSERT`, `UPDATE`, `DELETE`, `REPLACE` without `RETURNING`;
  `CREATE`, `DROP`, `ALTER`; transaction control; `VACUUM`, `REINDEX`,
  `ANALYZE`, `ATTACH`, `DETACH`). Everything else goes down the query path:
  `SELECT`, `VALUES`, `PRAGMA`, `EXPLAIN`, DML with `RETURNING`, a `WITH`
  whose verb cannot be found, and any leading text the driver does not
  recognise. The two mistakes are not symmetric: the server runs a write sent
  as a query correctly (the reply simply has no columns, and `rowcount` stays
  -1), but a row-returning statement sent as an exec fails and can leave the
  database write-locked.
- The query path populates `description` and the row buffer. The exec path
  populates `rowcount` (INSERT/UPDATE/DELETE/REPLACE only, else -1) and
  `lastrowid` (INSERT/REPLACE only, sticky across other statements).
- `PRAGMA busy_timeout`, `PRAGMA busy_timeout = N` and
  `PRAGMA busy_timeout(N)` with an integer `N` are answered locally: the
  server rejects them, and the driver owns the busy budget. Any other spelling
  (a schema prefix, a quoted name, a non-integer value) is sent to the server.
- A bare `BEGIN` / `BEGIN TRANSACTION` is rewritten according to the session
  mode: `immediate` → `BEGIN IMMEDIATE`, `exclusive` → `BEGIN EXCLUSIVE`,
  `deferred` and `read_only` → unchanged. An explicit qualifier is never
  rewritten. Comments around either statement do not change this.
- Limits of reading SQL as text: the driver has a lexer, not a parser, so a
  statement SQLite would reject is still classified and sent, and the server
  reports the error. A `PRAGMA` always takes the query path, whether it reads
  or writes. What a statement does when it runs cannot be read from its text;
  see the known limit on `INSERT OR ROLLBACK`, `ON CONFLICT ROLLBACK` and
  `RAISE(ROLLBACK, ...)` in [Transactions](transactions.md).
- `SQLITE_BUSY` is retried on SQLite's default busy-callback curve until the
  connection's `busy_timeout` budget is spent. Each `executemany` iteration
  retries independently.
- `description` carries `(name, type_code, None, None, None, None, None)`;
  the type code is the wire `ValueType` of the first non-NULL cell in the
  column, or the `UNKNOWN` sentinel when there is none.
- `ISO8601` and `UNIXTIME` wire cells decode to `datetime` objects; every
  other cell is passed through as the wire primitive.

## Transactions

- Autocommit by default: no implicit `BEGIN`.
- `commit()` / `rollback()` are no-ops before the first connection and when
  the client's `in_transaction` is `False`. Otherwise the statement is sent,
  including when the client cannot tell whether a transaction is open; a
  server reply of "no transaction is active" is swallowed. Every other
  failure propagates.
- A `COMMIT`, a `RELEASE`, or a write not inside an explicit `BEGIN` (where
  it is its own commit) that fails with a leadership-lost code or loses the
  session before the reply raises `AmbiguousCommitError` (an
  `OperationalError`): the write may or may not have been applied. Inside a
  `BEGIN` a lost session takes the transaction with it, so a write there
  fails plainly. The client decides this in `DqliteConnection`; the driver
  has no rule of its own and only maps the exception type. See "Writes in
  doubt" in [transactions.md](transactions.md) for the cases that are
  over-reported and the known limits.
- `transaction()` is a context manager issuing `BEGIN` / `COMMIT` /
  `ROLLBACK`. Calling `commit()` or `rollback()` inside the block raises
  `InterfaceError`, because the block owns the boundaries.
- `with conn:` / `async with conn:` commit on success and roll back on
  exception; neither closes the connection.
- `session_mode` is read-only; `set_session_mode()` changes it, emitting
  `PRAGMA query_only` when crossing the `read_only` boundary. It may not be
  called inside a transaction.

## Errors

Client exceptions are translated at the boundary by `exceptions.translate`:

| Client exception | dbapi exception |
| --- | --- |
| `AmbiguousCommitError`, including `AmbiguousConnectionError` (checked first: the latter is also a `DqliteConnectionError`) | `AmbiguousCommitError`, with `code=None` for a lost session |
| `OperationalError` with code | class chosen from the SQLite primary code (constraint → `IntegrityError`, internal/nomem/notfound → `InternalError`, toobig → `DataError`, range/misuse → `InterfaceError`, corrupt/format/notadb → bare `DatabaseError`, dqlite parse/notfound → `ProgrammingError`, else `OperationalError`) |
| `DqliteConnectionError`, `ClusterError`, `ProtocolError` | `OperationalError` with `code=None` |
| `ClusterPolicyError` | `InterfaceError` prefixed `Cluster policy rejection` (never retried) |
| `DataError`, wire `EncodeError` | `DataError` |
| `InterfaceError` | `InterfaceError` |
| any other `DqliteError` | `DatabaseError` |

Every raised error keeps `code` and `raw_message` (the untruncated server
text). Connect-time failures are prefixed `Failed to connect: `.

Every error also carries `connection_lost`. It is true when the connection
cannot be used any more: the transport or the cluster failed, the server
replied with a leader-change or corruption code, the outcome of a write is in
doubt, or the connection is closed, invalidated, used after a fork or used
from another event loop. It is set where the error is made, so callers and
`sqlalchemy-dqlite` read it and do not have to match on message text.

## Contract with sqlalchemy-dqlite

The dialect relies on exactly this dbapi surface, beyond PEP 249 itself:

- module: `connect`, exception classes and their `connection_lost` attribute,
  `paramstyle`, `sqlite_version_info`;
- module: `SESSION_MODES`, `validate_session_mode`;
- connection: `cursor()`, `commit()`, `rollback()`, `close()`,
  `force_close_transport()`, `connect()` (async), `session_mode`,
  `default_session_mode`, `set_session_mode()`, `in_transaction`,
  `invalidated`, `closed`;
- cursor: `execute()`, `executemany()`, `fetchall()`, `description`,
  `rowcount`, `lastrowid`, `close()`;
- `types.format_utc_offset()` for the dialect's datetime processors.
