"""init_db.sql, the migrations, migrate.py and the start-up version check, against Postgres."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import traceback

import psycopg
import pytest

from agentos.models import AUDIT_KINDS
from agentos.schema_version import (
    EXPECTED_VERSIONS,
    missing_versions,
    require_current_schema,
    wait_for_current_schema,
)
from tests.pg import catalog
from tests.pg.conftest import BASE_SCHEMA, MIGRATIONS, Databases, TestDatabase, load_migrate


@pytest.fixture(scope="session")
def migrated(databases: Databases) -> TestDatabase:
    """The pre-migration schema, then every migration through migrate.py."""
    migrate = load_migrate()
    database = databases.create()
    database.execute_file(BASE_SCHEMA)
    with database.owner() as conn:
        migrate.migrate(conn, migrate.migration_files(), log=lambda _line: None)
    return database


def test_init_db_equals_the_migrations(db: TestDatabase, migrated: TestDatabase):
    """Fails if init_db.sql builds a different schema than the migrations do, or records other versions."""
    with db.owner() as a, migrated.owner() as b:
        assert catalog.difference(catalog.dump(a), catalog.dump(b)) == []


def test_every_migration_can_run_again(db: TestDatabase, migrated: TestDatabase):
    """Fails if rerunning the migrations in order over an empty database changes the schema."""
    with migrated.owner() as conn:
        before = catalog.dump(conn)
        for path in sorted(MIGRATIONS.glob("*.sql")):
            conn.execute(path.read_text())
        assert catalog.difference(before, catalog.dump(conn)) == []


def test_baseline_then_migrate_reaches_the_same_schema(databases: Databases, db: TestDatabase):
    """Fails if a database built through 015 by hand cannot be brought in with --baseline 015."""
    migrate = load_migrate()
    database = databases.create()
    database.execute_file(BASE_SCHEMA)
    with database.owner() as conn:
        for path in sorted(MIGRATIONS.glob("*.sql")):
            if path.name < "016":
                conn.execute(path.read_text())
        applied = migrate.migrate(
            conn, migrate.migration_files(), baseline="015", log=lambda _line: None
        )
        assert applied == [v for v in EXPECTED_VERSIONS if v > "015"]
        with db.owner() as reference:
            assert catalog.difference(catalog.dump(reference), catalog.dump(conn)) == []


def test_code_lists_the_migrations_and_audit_kinds_the_database_has(db: TestDatabase):
    """Fails if EXPECTED_VERSIONS or AUDIT_KINDS drifts from the migration files or audit_kinds."""
    with db.owner() as conn:
        kinds = {row[0] for row in conn.execute("SELECT kind FROM audit_kinds")}
    assert kinds == set(AUDIT_KINDS)
    assert EXPECTED_VERSIONS == tuple(sorted(load_migrate().migration_files()))


@pytest.mark.parametrize(
    ("break_it", "named"),
    [
        ("DELETE FROM schema_migrations WHERE version = '016'", ["016"]),
        ("DROP TABLE schema_migrations", list(EXPECTED_VERSIONS)),
        ("SELECT 1", []),
    ],
    ids=["one migration missing", "never migrated", "current"],
)
async def test_start_up_refuses_a_database_behind_the_code(
    databases: Databases, break_it: str, named: list[str]
):
    """Fails if a process starts on a database missing migrations, or refuses a current one."""
    database = databases.create(init=True)
    with database.owner() as conn:
        conn.execute(break_it)
    pool = database.pool()
    await pool.open()
    try:
        assert await missing_versions(pool) == named
        if named:
            with pytest.raises(SystemExit) as stopped:
                await require_current_schema(pool)
            assert all(version in str(stopped.value) for version in named)
        else:
            await require_current_schema(pool)
    finally:
        await pool.close()


class FakeTime:
    """A clock that only ``sleep`` moves; ``on_sleep`` runs what happens meanwhile."""

    def __init__(self, on_sleep=lambda: None) -> None:
        self.now = 0.0
        self.on_sleep = on_sleep

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.now += seconds
        self.on_sleep()


@pytest.mark.parametrize("arrives", [True, False], ids=["arrives during the wait", "never"])
async def test_start_up_waits_a_bounded_time_for_the_migration(databases: Databases, arrives: bool):
    """Fails if start-up refuses a migration that arrives during the wait, or waits past the health check."""
    database = databases.create(init=True)
    with database.owner() as conn:
        conn.execute("DELETE FROM schema_migrations WHERE version = '016'")

    def migrate_at_one_minute() -> None:
        if arrives and time.now == 60:
            with database.owner() as conn:
                conn.execute("INSERT INTO schema_migrations (version) VALUES ('016')")

    time = FakeTime(migrate_at_one_minute)
    waiting = wait_for_current_schema(database.app_url, clock=time.clock, sleep=time.sleep)
    if arrives:
        await waiting
        assert time.now == 60
    else:
        with pytest.raises(SystemExit, match="016"):
            await waiting
        assert 200 <= time.now <= 240


async def test_start_up_retries_a_database_that_does_not_answer(
    databases: Databases, monkeypatch: pytest.MonkeyPatch
):
    """Fails if a connection failure during the wait ends start-up."""
    database = databases.create(init=True)
    connect = psycopg.AsyncConnection.connect
    failures = [psycopg.OperationalError("connection refused"), TimeoutError()]

    async def restarting(*args, **kwargs):
        if failures:
            raise failures.pop(0)
        return await connect(*args, **kwargs)

    monkeypatch.setattr(psycopg.AsyncConnection, "connect", restarting)
    time = FakeTime()
    await wait_for_current_schema(database.app_url, clock=time.clock, sleep=time.sleep)
    assert not failures


# Nothing listens on port 1, so every check is refused at once.
UNANSWERED_URL = "postgresql://someone:hunter2@127.0.0.1:1/agentos"


async def test_start_up_gives_up_on_a_silent_database_without_naming_its_url():
    """Fails if the refusal for a database that never answers carries its URL or password."""
    time = FakeTime()
    with pytest.raises(SystemExit) as stopped:
        await wait_for_current_schema(UNANSWERED_URL, clock=time.clock, sleep=time.sleep)
    shown = "".join(traceback.format_exception(stopped.value))
    assert "did not answer" in shown
    assert "hunter2" not in shown and "127.0.0.1" not in shown


def test_a_stop_signal_ends_the_wait():
    """Fails if SIGTERM during the wait is left to the server's handler, which start-up never reads."""
    child = (
        "import asyncio, logging, signal\n"
        "from agentos.schema_version import wait_for_current_schema\n"
        "logging.basicConfig(level=logging.INFO)\n"
        "signal.signal(signal.SIGTERM, lambda *_: None)\n"
        f"asyncio.run(wait_for_current_schema({UNANSWERED_URL!r}))\n"
    )
    process = subprocess.Popen([sys.executable, "-c", child], stderr=subprocess.PIPE, text=True)
    try:
        assert "waiting" in process.stderr.readline()
        process.send_signal(signal.SIGTERM)
        assert process.wait(timeout=10) == 128 + signal.SIGTERM
    finally:
        process.kill()
        process.communicate()


async def test_migrate_creates_the_app_role_only_when_missing(databases: Databases):
    """Fails if migrate.py resets an existing role's password, or creates a role with none."""
    import psycopg

    migrate = load_migrate()
    role = f"agentos_app_t{os.getpid()}"
    database = databases.create()
    login = lambda password: psycopg.connect(
        database.owner_url, user=role, password=password, connect_timeout=3
    ).close()
    with database.owner() as conn:
        try:
            with pytest.raises(migrate.MigrateError, match="AGENTOS_APP_DB_PASSWORD"):
                migrate.ensure_app_role(conn, None, False, role=role)
            assert migrate.ensure_app_role(conn, "first-pw", False, role=role) == "created"
            assert migrate.ensure_app_role(conn, "other-pw", False, role=role) == "kept"
            login("first-pw")
            with pytest.raises(psycopg.OperationalError):
                login("other-pw")
            assert migrate.ensure_app_role(conn, "other-pw", True, role=role) == "password set"
            login("other-pw")
        finally:
            conn.execute(f'DROP ROLE IF EXISTS "{role}"')


def test_migrate_script_applies_everything_once_and_names_a_missing_url(
    databases: Databases, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
):
    """Fails if the script cannot build a database from the base schema, repeats work, or runs with no URL."""
    migrate = load_migrate()
    database = databases.create()
    database.execute_file(BASE_SCHEMA)

    monkeypatch.delenv("AGENTOS_OWNER_DATABASE_URL", raising=False)
    assert migrate.main([]) == 2
    assert "AGENTOS_OWNER_DATABASE_URL is not set" in capsys.readouterr().out

    monkeypatch.setenv("AGENTOS_OWNER_DATABASE_URL", database.owner_url)
    assert migrate.main([]) == 0
    assert f"applied {len(EXPECTED_VERSIONS)} migration(s)" in capsys.readouterr().out
    assert migrate.main([]) == 0
    assert "up to date" in capsys.readouterr().out
    with database.owner() as conn:
        versions = [row[0] for row in conn.execute("SELECT version FROM schema_migrations")]
    assert sorted(versions) == list(EXPECTED_VERSIONS)


@pytest.mark.parametrize("runs", [1, 2], ids=["empty database", "second run"])
def test_migrate_builds_an_empty_database_from_init_db(
    databases: Databases, db: TestDatabase, runs: int
):
    """Fails if migrate.py runs the migrations over an empty database or leaves schema_migrations empty."""
    migrate = load_migrate()
    database = databases.create()
    with database.owner() as conn:
        for _ in range(runs):
            applied = migrate.migrate(conn, migrate.migration_files(), log=lambda _line: None)
        assert applied == []
        versions = [
            row[0] for row in conn.execute("SELECT version FROM schema_migrations ORDER BY version")
        ]
        assert versions == list(EXPECTED_VERSIONS)
        with db.owner() as reference:
            assert catalog.difference(catalog.dump(reference), catalog.dump(conn)) == []


def test_migrate_waits_for_a_database_that_is_not_answering_then_gives_up(
    databases: Databases,
):
    """Fails if a refused connection is not tried again before the error stands, or a live one waits."""
    migrate = load_migrate()
    waits: list[float] = []
    lines: list[str] = []
    refused = "postgresql://nobody@127.0.0.1:1/none"

    with pytest.raises(psycopg.OperationalError):
        migrate.connect(refused, attempts=3, wait=7.0, sleep=waits.append, log=lines.append)
    assert waits == [7.0, 7.0]
    assert lines == [
        "the database is not answering yet; trying again (1/3)",
        "the database is not answering yet; trying again (2/3)",
    ]

    waits.clear()
    with migrate.connect(databases.create().owner_url, attempts=3, sleep=waits.append) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)
    assert waits == []
