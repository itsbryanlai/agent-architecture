"""Refuse to start on a database that is behind the code.

``scripts/migrate.py`` records each migration it applies in ``schema_migrations``, and
``init_db.sql`` records the ones a new install contains. The worker, the gateway and the
console check it at start-up, so a process never runs against a table or column that a
migration it has not had would add. A release starts every service at once while the
worker's pre-deploy command migrates, so the gateway and the console call
``wait_for_current_schema``; the worker and the commands a person runs call
``require_current_schema``, which refuses at once.

``python -m agentos.schema_version`` is the read-only check for a hosted status run:
it connects with ``AGENTOS_DATABASE_URL`` (the app role), prints
``schema current (latest <NNN>)`` and exits 0, or prints the missing migration numbers
and exits 1. It prints no URL and no password.

A new migration adds its number to ``EXPECTED_VERSIONS``; a test in ``tests/pg`` fails
when the list and ``scripts/migrations`` disagree.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import time
from collections.abc import Awaitable, Callable, Iterator

import psycopg
from psycopg_pool import AsyncConnectionPool, PoolTimeout

EXPECTED_VERSIONS = (
    "000",
    "001",
    "002",
    "003",
    "004",
    "005",
    "006",
    "007",
    "008",
    "009",
    "010",
    "011",
    "012",
    "013",
    "014",
    "015",
    "016",
    "017",
    "018",
    "019",
    "020",
    "021",
    "022",
    "023",
    "024",
    "025",
    "026",
    "027",
    "028",
    "029",
    "030",
    "031",
    "032",
    "033",
    "034",
    "035",
    "036",
    "037",
    "038",
    "039",
    "040",
    "041",
    "042",
    "043",
    "044",
    "045",
    "046",
    "047",
    "048",
    "049",
    "050",
    "051",
    "052",
    "053",
    "054",
    "055",
    "056",
    "057",
    "058",
    "059",
    "060",
    "061",
    "062",
    "063",
    "064",
    "065",
    "066",
)

MIGRATE_COMMAND = "uv run python scripts/migrate.py"
DATABASE_URL_VAR = "AGENTOS_DATABASE_URL"
# Under the 300-second health check, so a wait that fails ends in the refusal, not a timeout.
WAIT_LIMIT_SECONDS = 210
WAIT_POLL_SECONDS = 2
# The most one check may take, so that a silent database cannot stretch the limit.
WAIT_PROBE_SECONDS = 5

logger = logging.getLogger(__name__)


async def missing_versions(pool: AsyncConnectionPool) -> list[str]:
    """The expected migrations the database has not had, in order."""
    async with pool.connection() as conn:
        return await _missing_on(conn)


async def _missing_on(conn: psycopg.AsyncConnection) -> list[str]:
    cur = await conn.execute("SELECT to_regclass('public.schema_migrations') IS NOT NULL")
    row = await cur.fetchone()
    applied: set[str] = set()
    if row and row[0]:
        cur = await conn.execute("SELECT version FROM schema_migrations")
        applied = {version for (version,) in await cur.fetchall()}
    return [version for version in EXPECTED_VERSIONS if version not in applied]


async def require_current_schema(pool: AsyncConnectionPool) -> None:
    """Exit with a message naming the missing migrations when the database is behind."""
    missing = await missing_versions(pool)
    if missing:
        raise _behind(missing)


def _behind(missing: list[str]) -> SystemExit:
    return SystemExit(
        f"the database is behind the code: migration(s) {', '.join(missing)} not applied. "
        f"Run '{MIGRATE_COMMAND}' as the owner role (see the README), then start again."
    )


@contextlib.contextmanager
def _stop_at_once() -> Iterator[None]:
    """End the process on SIGTERM or SIGINT, then put the previous handlers back.

    uvicorn's handlers only mark a stop that it reads after start-up, so a wait inside
    start-up would ignore it. ``os._exit`` rather than the default action: a container's
    first process ignores a signal left at the default. Nothing is in flight to lose.
    """
    previous = {
        sig: signal.signal(sig, lambda number, _frame: os._exit(128 + number))
        for sig in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        yield
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


async def _probe(url: str) -> list[str]:
    """``missing_versions`` on a new connection, given up after a few seconds.

    Not through the pool: after failures it backs off for longer and longer before it
    reconnects, so a database that is back would not be seen in time.
    """
    async with asyncio.timeout(WAIT_PROBE_SECONDS):
        async with await psycopg.AsyncConnection.connect(
            url, connect_timeout=WAIT_PROBE_SECONDS
        ) as conn:
            return await _missing_on(conn)


async def wait_for_current_schema(
    url: str,
    *,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    """Return when the database at ``url`` is current, giving a running migration time.

    A database that does not answer counts as not ready yet. At the limit the last check
    decides which refusal. No message or log line carries the URL or the driver's text.
    Call it before opening the pool, so the pool starts against a database that answers.
    """
    started = clock()
    waiting = False
    with _stop_at_once():
        while True:
            expired = clock() - started >= WAIT_LIMIT_SECONDS
            try:
                missing = await _probe(url)
            except (psycopg.OperationalError, TimeoutError):
                missing = None
                reason = "the database did not answer"
            except psycopg.Error as err:
                raise SystemExit(
                    f"cannot check the schema on {DATABASE_URL_VAR}: {type(err).__name__}"
                ) from None
            else:
                if not missing:
                    break
                reason = f"migration(s) {', '.join(missing)} not applied"
            if expired:
                break
            if not waiting:
                logger.info("waiting up to %ss for the schema: %s", WAIT_LIMIT_SECONDS, reason)
                waiting = True
            await sleep(WAIT_POLL_SECONDS)
    if waiting:
        logger.info(
            "stopped waiting for the schema after %.0fs: %s",
            clock() - started,
            "current" if missing == [] else reason,
        )
    if missing is None:
        raise SystemExit(
            f"cannot check the schema: the database did not answer on {DATABASE_URL_VAR}"
        )
    if missing:
        raise _behind(missing)


async def check_schema(url: str) -> int:
    """Print the schema state of the database at ``url``: 0 when current, 1 when behind."""
    pool = AsyncConnectionPool(
        url, open=False, min_size=1, max_size=1, kwargs={"connect_timeout": 5}
    )
    await pool.open(wait=True, timeout=10)
    try:
        missing = await missing_versions(pool)
    finally:
        await pool.close()
    if missing:
        print(f"schema behind: migration(s) {', '.join(missing)} not applied")
        return 1
    print(f"schema current (latest {EXPECTED_VERSIONS[-1]})")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m agentos.schema_version",
        description="Check the database schema against the code's migrations, read-only.",
    )
    parser.parse_args(argv)
    url = os.environ.get(DATABASE_URL_VAR)
    if not url:
        print(f"{DATABASE_URL_VAR} is not set. Export the app role's URL in this shell.")
        return 2
    try:
        return asyncio.run(check_schema(url))
    except (psycopg.Error, PoolTimeout):
        # The exception text can echo the connection string; name the variable only.
        print(f"cannot check the schema: the database did not answer on {DATABASE_URL_VAR}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
