"""Statement classification and the driver's SQL rewrites."""

import os
from collections.abc import Sequence, Sized
from dataclasses import dataclass, field
from typing import Any, Final

from dqliteclient.sql import keyword, main_verb, statements, variables
from dqlitedbapi.exceptions import ProgrammingError

SESSION_MODES: Final[frozenset[str]] = frozenset(
    {"immediate", "deferred", "exclusive", "read_only"}
)

_DML: Final[frozenset[str]] = frozenset({"INSERT", "UPDATE", "DELETE", "REPLACE"})
_TX_CONTROL: Final[frozenset[str]] = frozenset(
    {"BEGIN", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE"}
)
# Routing invariant: a statement goes down the exec path only if its verb is listed here and
# it has no RETURNING. Anything else, recognised or not, goes down the query path: the server
# runs a write sent as a query correctly, but a row-returning statement sent as an exec fails
# and can leave the database write-locked.
_NEVER_RETURNS_ROWS: Final[frozenset[str]] = (
    _DML
    | _TX_CONTROL
    | {"CREATE", "DROP", "ALTER", "VACUUM", "REINDEX", "ANALYZE", "ATTACH", "DETACH"}
)
_INT32_MAX: Final[int] = 2**31 - 1
# int() refuses very long digit strings with a ValueError; nothing this long is in range.
_MAX_DIGITS: Final[int] = 18


@dataclass(frozen=True, slots=True)
class Statement:
    keyword: str
    """Leading keyword after comments and any CTE prefix, upper-cased; ``"WITH"`` if the
    statement after the CTEs cannot be found, ``""`` if there is no leading keyword."""
    returns_rows: bool
    is_dml: bool
    is_insert: bool
    is_pragma: bool
    is_tx_control: bool
    tokens: Sequence[str] = field(repr=False, compare=False)


def classify(operation: object) -> Statement:
    """Tokenize ``operation`` once and describe it; refuse anything but one statement."""
    if not isinstance(operation, str):
        raise ProgrammingError(
            f"operation must be a str SQL statement, got {type(operation).__name__}"
        )
    if "\x00" in operation:
        raise ProgrammingError("the query contains a null character")
    found = statements(operation)
    if not found:
        raise ProgrammingError("empty statement")
    if len(found) > 1:
        raise ProgrammingError("You can only execute one statement at a time.")
    tokens = found[0]
    verb = main_verb(tokens)
    is_dml = verb in _DML
    return Statement(
        keyword=verb,
        # str.upper can also turn a non-ASCII word into RETURNING; that errs towards a query.
        returns_rows=verb not in _NEVER_RETURNS_ROWS
        or (is_dml and "RETURNING" in map(str.upper, set(tokens))),
        is_dml=is_dml,
        is_insert=verb in ("INSERT", "REPLACE"),
        is_pragma=verb == "PRAGMA",
        is_tx_control=verb in _TX_CONTROL,
        tokens=tokens,
    )


def validate_parameters(params: object) -> None:
    """Reject parameter containers that are not an ordered, sized sequence."""
    if params is None:
        return
    if isinstance(params, str | bytes | bytearray | memoryview):
        raise ProgrammingError(
            f"parameters must be a sequence of values, not {type(params).__name__!r}; "
            "did you mean a one-element tuple like (value,)?"
        )
    if isinstance(params, dict) or hasattr(params, "keys"):
        raise ProgrammingError(
            "qmark paramstyle requires a sequence; got a mapping. "
            "Use a list or tuple matching the ? placeholders positionally."
        )
    if isinstance(params, set | frozenset):
        raise ProgrammingError(
            "qmark paramstyle requires an ordered sequence; got a set. "
            "Use a list or tuple matching the ? placeholders positionally."
        )
    if not isinstance(params, Sized):
        raise ProgrammingError(
            f"qmark paramstyle requires a sized sequence (tuple/list); got "
            f"{type(params).__name__!r}. Materialise iterators into a list first."
        )


def placeholder_count(statement: Statement) -> int:
    """Parameters SQLite expects: ``?`` takes the next index, ``?NNN`` is index NNN.
    Raises for a named variable, which the qmark paramstyle cannot bind."""
    tokens = statement.tokens
    if not variables(set(tokens) - {"?"}):
        return tokens.count("?")
    count = 0
    for variable in variables(tokens):
        if variable[0] != "?":
            raise ProgrammingError(
                f"named placeholders ({variable}) are not supported; use ? (paramstyle qmark)"
            )
        if len(variable) > _MAX_DIGITS:
            raise ProgrammingError(f"variable number too large: {variable[:_MAX_DIGITS]}...")
        count = max(count, int(variable[1:])) if len(variable) > 1 else count + 1
    return count


def check_placeholder_count(expected: int, params: Sequence[Any] | None) -> None:
    supplied = 0 if params is None else len(params)
    if expected != supplied:
        raise ProgrammingError(
            f"Incorrect number of bindings supplied. The current statement uses "
            f"{expected}, and there are {supplied} supplied."
        )


def validate_executemany_sequence(seq: object) -> None:
    if seq is None:
        raise ProgrammingError("executemany() seq_of_parameters must be an iterable, not None")
    if isinstance(seq, str | bytes | bytearray | memoryview | set | frozenset) or type(seq) is dict:
        raise ProgrammingError(
            f"executemany seq_of_parameters must be an iterable of parameter sets "
            f"(e.g. a list of tuples), not {type(seq).__name__}"
        )


def rewrite_begin(sql: str, statement: Statement, session_mode: str) -> str:
    """Qualify a bare ``BEGIN`` according to the session mode."""
    words = [keyword(token) for token in statement.tokens[:3]]
    if words not in (["BEGIN"], ["BEGIN", "TRANSACTION"]):
        return sql
    if session_mode == "immediate":
        return "BEGIN IMMEDIATE"
    if session_mode == "exclusive":
        return "BEGIN EXCLUSIVE"
    return sql


def busy_timeout_pragma(statement: Statement) -> tuple[bool, int | None]:
    """``(matched, new_ms)`` for ``PRAGMA busy_timeout [= N | (N)]``; ``new_ms`` is
    ``None`` for the getter form. Out-of-int32 values collapse to 0 as in SQLite."""
    tokens = statement.tokens
    if not statement.is_pragma or len(tokens) < 2 or keyword(tokens[1]) != "BUSY_TIMEOUT":
        return False, None
    match tokens[2:]:
        case []:
            return True, None
        case ["=", *number] | ["(", *number, ")"]:
            digits = number[-1] if number else ""
            if number[:-1] in ([], ["-"]) and digits.isascii() and digits.isdigit():
                n = int("".join(number)) if len(digits) <= _MAX_DIGITS else 0
                return True, n if 0 < n <= _INT32_MAX else 0
    return False, None


def validate_session_mode(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError(f"session_mode must be a str, got {type(value).__name__}")
    mode = value.lower()
    if mode not in SESSION_MODES:
        raise ValueError(
            f"Invalid session_mode {value!r}; valid values are {sorted(SESSION_MODES)}"
        )
    return mode


def default_session_mode() -> str:
    """``DQLITE_SESSION_MODE`` from the environment, else ``"immediate"``."""
    raw = os.environ.get("DQLITE_SESSION_MODE", "").strip()
    return validate_session_mode(raw) if raw else "immediate"
