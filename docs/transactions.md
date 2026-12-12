# Transactions

## Autocommit by default

`dqlite-dbapi` does **not** issue an implicit `BEGIN` before your DML. Each
statement runs in the dqlite engine's autocommit mode unless you have
explicitly opened a transaction.

This differs from stdlib `sqlite3` and `psycopg`, which auto-`BEGIN` on the
first DML. It matches the dqlite C and Go reference clients, which have the
same opt-in contract. If you are porting code that relied on implicit
transactions, add explicit `BEGIN` calls to recover atomic multi-statement
semantics.

Note that **isolation is always SERIALIZABLE** regardless — every write
goes through Raft consensus and every read is serializable. Only the
*grouping* of statements into one transaction is opt-in.

## Grouping statements into a transaction

Issue an explicit `BEGIN` through a cursor, then `commit()` / `rollback()`
on the connection:

```python
cur = conn.cursor()
cur.execute("BEGIN")
cur.execute("INSERT INTO t VALUES (?)", (1,))
cur.execute("INSERT INTO t VALUES (?)", (2,))
conn.commit()       # or conn.rollback()
```

A bare `BEGIN` / `BEGIN TRANSACTION` is qualified according to the
connection's session mode; an explicit `DEFERRED` / `IMMEDIATE` /
`EXCLUSIVE` qualifier is always passed through unchanged. dqlite's Raft FSM
serializes the transaction across the cluster regardless of the qualifier, so
the qualifier changes only lock-acquisition timing on the leader, never
isolation.

| `session_mode` | bare `BEGIN` becomes | notes |
| --- | --- | --- |
| `immediate` (default) | `BEGIN IMMEDIATE` | takes the write lock up front, so a read-then-write cannot fail later with `SQLITE_BUSY_SNAPSHOT` |
| `deferred` | `BEGIN` | SQLite's default deferred transaction |
| `exclusive` | `BEGIN EXCLUSIVE` | |
| `read_only` | `BEGIN` | the connection runs with `PRAGMA query_only = 1`; writes raise `OperationalError` |

The mode is selected with the `session_mode` connect argument (or the
`DQLITE_SESSION_MODE` environment variable), read back through the
`session_mode` property, and changed at runtime with `set_session_mode()`,
which may not be called inside a transaction. `default_session_mode` is the
value given at construction.

The connection also works as a context manager (matching stdlib `sqlite3`):
the `with conn:` block commits on clean exit and rolls back on exception.
It does **not** close the connection — the connection stays reusable.

`conn.transaction()` (sync) / `async with conn.transaction():` wraps a block
in `BEGIN` / `COMMIT` / `ROLLBACK`. Calling `commit()` or `rollback()`
inside the block raises `InterfaceError`, because the block owns the
boundaries; use `SAVEPOINT` for nesting.

`in_transaction` is the client's local view, inferred from the statements
sent and the replies received, and it is conservative: it is `False` only
when no transaction is known to be open. `BEGIN` and `SAVEPOINT` set it and
`COMMIT` and `ROLLBACK` clear it. It stays `True` when the client cannot
tell: after releasing a savepoint opened outside a `BEGIN` (the engine is
back in autocommit if that was the outermost one), and after an error on
which SQLite may have rolled the transaction back on its own. The next
`commit()` or `rollback()` settles it: the driver sends the statement and
treats the server's "no transaction is active" reply as success.

Known limit: `INSERT OR ROLLBACK`, an `ON CONFLICT ROLLBACK` clause and
`RAISE(ROLLBACK, ...)` in a trigger roll the transaction back when a
constraint fails. Whether they fire is decided when the statement runs, not by
its text, so `in_transaction` stays `True` after such an error until the next
`commit()` or `rollback()`.

## `commit()` / `rollback()` details

- Calling `commit()` / `rollback()` before any query has run is a silent
  no-op (the driver won't open a TCP connection just to send a COMMIT).
- Calling them with no active transaction (e.g. right after DDL) is also a
  silent success, matching stdlib `sqlite3`. Nothing is sent when
  `in_transaction` is `False`.
- **Commit failures propagate.** Silent swallowing would risk hiding data
  loss, so a failing commit raises.

## `isolation_level`

The `Connection.isolation_level` attribute exists for pre-3.12 stdlib
parity. The setter accepts `None` and the legacy qualifier values (`""`,
`"DEFERRED"`, `"IMMEDIATE"`, `"EXCLUSIVE"`, case-insensitive) as no-ops; the
getter returns the last value set (default `None`). Any other value —
including `"SERIALIZABLE"` and `"AUTOCOMMIT"` — raises `ProgrammingError`,
because the qualifier cannot change dqlite's single serialized isolation
level.

## Writes in doubt

A write can be applied even though the caller gets an error: the leader
reports leadership lost (result code 10506, or 8458 from older servers), or
the connection breaks after the request may have been sent and before the
reply comes back. For a `COMMIT` / `END`, a `RELEASE`, or a write that is not
inside an explicit `BEGIN` (in autocommit each write is its own commit), the
driver then raises `AmbiguousCommitError` (an `OperationalError` subclass, so
`except OperationalError` still catches it). Raft may already have replicated
the entry. Use idempotent DML (`INSERT OR REPLACE`, `UPDATE` on a unique key)
or an out-of-band state check before retrying.

| Request | Failure | Raised |
| --- | --- | --- |
| `COMMIT` / `END`, `RELEASE`, or a write not inside an explicit `BEGIN` | leadership lost | `AmbiguousCommitError` with the server's `code` |
| same | connection lost before the reply | `AmbiguousCommitError` with `code` `None` |
| a write inside an explicit `BEGIN`, a `ROLLBACK`, or a read | either | plain `OperationalError` |
| any | not-leader rejection, bad parameter, connection already closed before sending | unchanged |

Leadership lost is reported both after the entry was submitted and, in
autocommit, by the check the server runs before the statement; the two are
indistinguishable to the client, so both are treated as in doubt. A plain
not-leader rejection is a clean failure (the write did not apply) and raises a
plain `OperationalError`, and so does a write inside a `BEGIN` whose session
is lost: the transaction goes with it.

`code` is the server's result code for leadership lost and `None` when the
connection was lost, so check it for `None` before comparing or decoding it.
After a lost connection the connection object is invalidated; open a new one.
In `executemany`, `completed_iterations` counts the iterations that finished
before the one in doubt.

The rule lives in the client (`dqliteclient.DqliteConnection`), which knows
the transaction state at the time the request was sent; the driver only maps
the client's exception to its own class, with the client's exception as the
`__cause__`. See "Writes in doubt" in the client's `docs/architecture.md` for
the exact classification.

The rule errs on the side of reporting. `AmbiguousCommitError` is also raised
in these cases, where nothing can have been applied:

- a `PRAGMA` that takes an argument but only reads (`PRAGMA table_info(t)`)
  or only changes the session (`PRAGMA foreign_keys = ON`);
- a `WITH` in which the statement after the CTEs cannot be found, which
  SQLite would reject;
- a `RELEASE` of an inner savepoint, a write after a `SAVEPOINT` opened
  outside a `BEGIN`, and a `commit()` sent while `in_transaction` is `True`
  only because the client cannot tell (see above);
- a failure while sending, when no complete request reached the server.

Known limits, where an applied write can still surface as a plain error:

- A caller-side timeout or cancellation around a write (`asyncio.timeout`,
  task cancellation) surfaces as `TimeoutError` or `CancelledError` and
  invalidates the connection.
- Result code 10 with the text "leader exec failed" is the server's catch-all
  for Raft failures, some of which happen after the entry was sent to the
  followers. It stays a plain `OperationalError`.

## With SQLAlchemy

If you use [sqlalchemy-dqlite](https://github.com/letsdiscodev/sqlalchemy-dqlite),
the dialect emits `BEGIN` for every `engine.begin()` / `connection.begin()`
block — you don't manage `BEGIN` yourself. The autocommit-by-default
behavior above applies only to direct dbapi users.
