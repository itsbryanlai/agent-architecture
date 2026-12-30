from decimal import Decimal

import pytest

from agentos.config import (
    DEFAULT_TEMPORAL_ADDRESS,
    AlertChannel,
    ConfigError,
    Settings,
    decisions_on,
    event_triggers_on,
    load_settings,
    partners_on,
    triggers_on,
)
from agentos.connectors.google_iam import GoogleError, accounts_from_settings


def test_generic_infra_vars_are_ignored(monkeypatch):
    """Fails if DATABASE_URL or TEMPORAL_ADDRESS, set for another project, redirects the platform."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://other:other@remote.example:5432/other")
    monkeypatch.setenv("TEMPORAL_ADDRESS", "remote.example:7233")
    monkeypatch.delenv("AGENTOS_DATABASE_URL", raising=False)
    monkeypatch.delenv("AGENTOS_TEMPORAL_ADDRESS", raising=False)

    settings = load_settings()

    assert settings.database_url is None
    assert settings.temporal_address == DEFAULT_TEMPORAL_ADDRESS


def test_a_missing_database_url_is_an_error_that_names_the_variable(monkeypatch):
    """Fails if a process can start with no database URL, or the error names another variable."""
    monkeypatch.delenv("AGENTOS_DATABASE_URL", raising=False)

    with pytest.raises(RuntimeError, match="AGENTOS_DATABASE_URL is not set"):
        load_settings().require("database_url")


def test_prefixed_infra_vars_are_read(monkeypatch):
    """Fails if the AGENTOS_-prefixed database and Temporal variables are not read."""
    monkeypatch.setenv("AGENTOS_DATABASE_URL", "postgresql://u:p@db.example:6543/agentos")
    monkeypatch.setenv("AGENTOS_TEMPORAL_ADDRESS", "temporal.example:7234")
    monkeypatch.setenv("AGENTOS_TEMPORAL_NAMESPACE", "agents-two")

    settings = load_settings()

    assert settings.require("database_url") == "postgresql://u:p@db.example:6543/agentos"
    assert settings.temporal_address == "temporal.example:7234"
    assert settings.temporal_namespace == "agents-two"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(None, "files"), ("env", "env"), ("files", "files"), ("db", "db"), ("bogus", None)],
    ids=["unset", "env", "files", "db", "unknown"],
)
def test_the_key_source_setting_is_read_and_an_unknown_source_is_refused(
    monkeypatch, raw, expected
):
    """Fails if AGENTOS_KEY_SOURCE is not read, defaults to variables, or accepts an unknown source."""
    if raw is None:
        monkeypatch.delenv("AGENTOS_KEY_SOURCE", raising=False)
    else:
        monkeypatch.setenv("AGENTOS_KEY_SOURCE", raw)
    if expected is None:
        with pytest.raises(ConfigError, match="AGENTOS_KEY_SOURCE"):
            load_settings()
    else:
        assert load_settings().key_source == expected


@pytest.mark.parametrize(
    ("project", "key", "outcome"),
    [
        (None, None, "unset"),
        ("p", None, "unset"),
        (None, "k", "unset"),
        ("p", "not-json", "invalid"),
    ],
    ids=["neither", "no-key", "no-project", "malformed-key"],
)
def test_drive_is_configured_only_with_both_google_settings(project, key, outcome):
    """Fails if Drive reads as configured with either Google setting unset, or a
    malformed deployment key is accepted past start-up."""
    if outcome == "unset":
        assert accounts_from_settings(project, key) is None
    else:
        with pytest.raises(GoogleError) as err:
            accounts_from_settings(project, key)
        assert err.value.code == "invalid_key"


@pytest.mark.parametrize(
    ("raw", "expected"), [("7.50", Decimal("7.50")), ("0", Decimal(0)), ("-1", None), ("ten", None)]
)
def test_the_setup_limits_are_read_and_a_bad_amount_is_refused(monkeypatch, raw, expected):
    """Fails if a setup limit is not read, or an amount that is no limit is accepted."""
    for name in ("AGENTOS_SETUP_ORG_LIMIT_USD", "AGENTOS_SETUP_PERSON_LIMIT_USD"):
        monkeypatch.setenv(name, raw)
    if expected is None:
        with pytest.raises(ConfigError, match="AGENTOS_SETUP_ORG_LIMIT_USD"):
            load_settings()
    else:
        settings = load_settings()
        assert (settings.setup_org_limit_usd, settings.setup_person_limit_usd) == (expected,) * 2


def test_the_trigger_settings_are_read(monkeypatch):
    """Fails if a limit of the work agents do by themselves is not read, or is read into
    another one, or a switch that is neither on nor off starts a process."""
    monkeypatch.setenv("AGENTOS_TRIGGERS", "1")
    monkeypatch.setenv("AGENTOS_TRIGGER_RUNS_A_DAY", "3")
    monkeypatch.setenv("AGENTOS_TRIGGER_LIMIT_USD", "0.5")
    monkeypatch.setenv("AGENTOS_TRIGGER_ORG_LIMIT_USD", "7")
    settings = load_settings()
    assert triggers_on(settings) and not triggers_on(Settings())
    assert settings.trigger_runs_a_day == 3
    assert (settings.trigger_limit_usd, settings.trigger_org_limit_usd) == (Decimal("0.5"), 7)
    with pytest.raises(ConfigError, match="AGENTOS_TRIGGERS"):
        triggers_on(Settings(triggers="yes"))


@pytest.mark.parametrize(
    ("works", "events", "expected"),
    [("1", "1", True), ("1", "", False), ("0", "1", False), ("1", "yes", "refused")],
)
def test_work_by_event_has_a_switch_of_its_own(monkeypatch, works, events, expected):
    """Fails if work that starts by an event is on without both switches, or a switch that is
    neither on nor off starts a process."""
    monkeypatch.setenv("AGENTOS_TRIGGERS", works)
    monkeypatch.setenv("AGENTOS_EVENT_TRIGGERS", events)
    if expected == "refused":
        with pytest.raises(ConfigError, match="AGENTOS_EVENT_TRIGGERS"):
            event_triggers_on(load_settings())
    else:
        assert event_triggers_on(load_settings()) is expected


@pytest.mark.parametrize(
    ("name", "is_on"), [("AGENTOS_PARTNERS", partners_on), ("AGENTOS_DECISIONS", decisions_on)]
)
@pytest.mark.parametrize(("typed", "expected"), [("1", True), ("", False), ("yes", "refused")])
def test_what_an_agent_may_be_let_do_has_a_switch(monkeypatch, name, is_on, typed, expected):
    """Fails if a switch is not read, or one that is neither on nor off starts a process."""
    monkeypatch.setenv(name, typed)
    if expected == "refused":
        with pytest.raises(ConfigError, match=name):
            is_on(load_settings())
    else:
        assert is_on(load_settings()) is expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("", None),
        ("t-t0123abcdef:C0123ABCDEF", AlertChannel("t-t0123abcdef", "C0123ABCDEF")),
        ("C0123ABCDEF", "refused"),
        ("t-t0123abcdef:#alerts", "refused"),
        ("t-t0123abcdef:", "refused"),
        ("T0123ABCDEF:C0123ABCDEF", "refused"),
    ],
)
def test_the_alert_channel_is_read_and_a_malformed_one_is_refused(monkeypatch, raw, expected):
    """Fails if the tenant and the channel are not read, or a channel name or a missing half is accepted."""
    monkeypatch.setenv("AGENTOS_ALERT_CHANNEL", raw)
    if expected == "refused":
        with pytest.raises(ConfigError, match="AGENTOS_ALERT_CHANNEL"):
            load_settings()
    else:
        assert load_settings().alert_channel == expected
