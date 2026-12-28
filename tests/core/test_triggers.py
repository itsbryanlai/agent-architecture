"""What a definition may say about work an agent does by itself."""

from datetime import UTC, date, datetime

import pytest
from temporalio.converter import DataConverter

from agentos.agent_store import InMemoryAgentStore
from agentos.config import (
    AgentVersion,
    ConfigError,
    agent_definition,
    parse_agent,
    parse_agents_config,
)
from agentos.triggers import TriggerSchedule
from tests.conftest import DB_ID, OTHER_DB_ID, TENANT, agents_dict
from tests.helpers.agents import helper_block
from tests.helpers.triggers import (
    ANSWER,
    CHANGED_ITEM,
    FORM,
    MONDAY,
    NEW_FILE,
    NEW_ITEM,
    block,
    by_event,
    entry,
    with_folder,
    with_form,
)


def stored(**over) -> dict:
    return entry(id="tr-0000000a", owner="U_ANA") | over


def event(**over) -> dict:
    return by_event(id="tr-0000000a", owner="U_ANA") | over


def on(**over) -> dict:
    return stored(schedule=MONDAY | over)


@pytest.mark.parametrize(
    ("given", "words"),
    [
        (on(), "every Monday at 09:00 (Asia/Singapore)"),
        (on(days=["fri", "mon"]), "every Monday and Friday at 09:00 (Asia/Singapore)"),
        (
            on(days=["wed", "mon", "sun"]),
            "every Monday, Wednesday and Sunday at 09:00 (Asia/Singapore)",
        ),
        (
            on(days=["mon", "tue", "wed", "thu", "fri"]),
            "every weekday at 09:00 (Asia/Singapore)",
        ),
        (
            on(days=["mon", "tue", "wed", "thu", "fri", "sat", "sun"], timezone="UTC"),
            "every day at 09:00 (UTC)",
        ),
        (on(time=630), "every Monday at 10:30 (Asia/Singapore)"),
        (on(time=540), "every Monday at 09:00 (Asia/Singapore)"),
        (on(time=0), "every Monday at 00:00 (Asia/Singapore)"),
        (on(time=1439), "every Monday at 23:59 (Asia/Singapore)"),
    ],
)
def test_a_schedule_is_read_and_survives_being_stored(given, words):
    """Fails if a time YAML turned into a number is lost, the days are not put in week order,
    or the stored definition reads back as another one."""
    agent = parse_agent("it-helper", block(given), 1)
    assert agent.triggers[0].schedule.words() == words
    assert parse_agent("it-helper", agent_definition(agent), 1) == agent


@pytest.mark.parametrize(
    ("triggers", "why"),
    [
        ("daily", "must be a list"),
        ([stored(id=f"tr-{n:08x}") for n in range(11)], "at most 10"),
        ([stored(), stored()], "more than once"),
        ([stored(id="tr-1")], "'id' must be"),
        ([stored(id=None)], "'id' must be"),
        ([stored(owner="C_IT")], "not a Slack user ID"),
        ([stored(owner=None)], "'owner' is missing"),
        ([stored(ask=" ")], "'ask' must be"),
        ([stored(ask="x" * 2001)], "'ask' must be"),
        ([stored(post_to="#it")], "not a Slack channel ID"),
        ([stored(post_to="U_ANA")], "not a Slack channel ID"),
        ([stored(until="2027")], "unknown field 'until'"),
        ([on(days=[])], "'days' must list"),
        ([on(days=["monday"])], "'days' must list"),
        ([on(days="mon")], "'days' must list"),
        ([on(time="9:00")], "'time' must be HH:MM"),
        ([on(time="24:00")], "'time' must be HH:MM"),
        ([on(time=1440)], "'time' must be HH:MM"),
        ([on(time=True)], "'time' must be HH:MM"),
        ([on(timezone="Mars/Base")], "there is no time zone"),
        ([on(timezone="../etc")], "there is no time zone"),
        ([on(timezone="")], "'timezone' must be"),
        ([event(schedule=MONDAY)], "either 'schedule' or 'when'"),
        ([{k: v for k, v in event().items() if k != "when"}], "either 'schedule' or 'when'"),
        ([event(when=NEW_ITEM | {"kind": "sheet_row"})], "'kind' must be one of notion_new"),
        ([event(when=NEW_ITEM | {"kind": ["notion_new"]})], "'kind' must be one of notion_new"),
        ([event(when=NEW_ITEM | {"source": 7})], "'source' must be"),
        ([event(when=NEW_ITEM | {"every": 5})], "unknown field 'every'"),
        ([event(when=NEW_ITEM | {"source": OTHER_DB_ID})], "needs that list"),
        ([event(when=CHANGED_ITEM | {"source": OTHER_DB_ID})], "needs that list"),
        ([event(when=ANSWER)], "someone answers a form needs that form"),
        ([event(when=ANSWER | {"source": DB_ID})], "needs that form"),
        ([event(when=NEW_FILE)], "a file comes into a folder needs that folder"),
    ],
)
def test_a_malformed_trigger_is_refused(triggers, why):
    """Fails if a trigger that can't run as written is accepted, or the refusal is about
    something else."""
    with pytest.raises(ConfigError, match="it-helper") as refused:
        parse_agent("it-helper", block() | {"triggers": triggers}, 1)
    assert why in str(refused.value)


@pytest.mark.parametrize(
    ("when", "words"),
    [
        (CHANGED_ITEM, "each time an item changes in IT requests"),
        (ANSWER, "each time someone answers Survey"),
        (NEW_FILE, "each time a file comes into Team folder"),
    ],
)
def test_each_kind_of_event_is_said_in_its_words_and_survives_being_stored(when, words):
    """Fails if work is told of as another kind, without the name of its form, or a form's ID is
    changed when it is stored, so that Google no longer knows it."""
    grants = with_form() | {"drive": with_folder()["drive"]}
    agent = parse_agent("it-helper", block(event(when=when), grants=grants), 1)
    assert agent.starts_words(agent.triggers[0], str) == words
    again = parse_agent("it-helper", agent_definition(agent), 1)
    assert again == agent
    if when is ANSWER:
        assert again.triggers[0].when.source == FORM


@pytest.mark.parametrize("written", [DB_ID, DB_ID.replace("-", "").upper()])
def test_work_that_starts_by_an_event_is_read_and_survives_being_stored(written):
    """Fails if the list's ID is one watch when it is written with hyphens and another without,
    or the stored definition reads back as another one."""
    agent = parse_agent("it-helper", block(event(when=NEW_ITEM | {"source": written})), 1)
    [trigger] = agent.triggers
    plain = parse_agent("it-helper", block(event()), 1).triggers[0]
    assert trigger.when is not None and trigger.when.sha256 == plain.when.sha256
    assert agent.starts_words(trigger, str) == "each time a new item comes into IT requests"
    assert parse_agent("it-helper", agent_definition(agent), 1) == agent


def test_a_time_zone_that_is_gone_leaves_the_stored_agent_readable():
    """Fails if one stored zone this machine doesn't know stops the tenant's agents from
    loading."""
    agent = parse_agent("it-helper", block(on(timezone="Mars/Base")), 1, strict=False)
    assert agent.triggers[0].schedule.timezone == "Mars/Base"


@pytest.mark.parametrize("empty", [{}, {"triggers": []}, {"triggers": None}])
async def test_a_definition_without_triggers_keeps_its_hash(empty):
    """Fails if an agent without triggers gets another hash or the field, which the release
    before can't read."""
    store = InMemoryAgentStore()
    record = await store.create_agent(TENANT, "it-helper", helper_block() | empty, "U_ANA")
    plain = await store.create_agent(TENANT, "other", helper_block(), "U_ANA")
    assert record.base_sha256 == plain.base_sha256
    assert "triggers" not in agent_definition(record.agent())


def test_the_agents_file_may_not_add_a_trigger():
    """Fails if the file, which is published with no review, can name any owner."""
    raw = agents_dict()
    raw["agents"]["it-helper"]["triggers"] = [stored()]
    with pytest.raises(ConfigError, match="in the console"):
        parse_agents_config(raw)


def test_only_a_changed_schedule_has_another_hash():
    """Fails if a run started for an old time can't tell that the time was changed."""
    base = TriggerSchedule(("mon",), "09:00", "UTC")
    others = [
        TriggerSchedule(("tue",), "09:00", "UTC"),
        TriggerSchedule(("mon",), "09:01", "UTC"),
        TriggerSchedule(("mon",), "09:00", "Asia/Singapore"),
    ]
    assert base.sha256 == TriggerSchedule(("mon",), "09:00", "UTC").sha256
    assert len({s.sha256 for s in [base, *others]}) == 4


@pytest.mark.parametrize(
    ("time", "zone", "started", "day"),
    [
        ("09:00", "Asia/Singapore", datetime(2026, 12, 28, 1, 0, tzinfo=UTC), date(2026, 12, 28)),
        # Caught up after midnight there: still the day before.
        ("23:50", "Asia/Singapore", datetime(2026, 12, 28, 16, 20, tzinfo=UTC), date(2026, 12, 28)),
        # Both times the clock shows 01:30 on the night it goes back.
        ("01:30", "America/New_York", datetime(2027, 11, 7, 5, 30, tzinfo=UTC), date(2027, 11, 7)),
        ("01:30", "America/New_York", datetime(2027, 11, 7, 6, 30, tzinfo=UTC), date(2027, 11, 7)),
        # 02:30 is skipped on 14 March.
        ("02:30", "America/New_York", datetime(2027, 3, 14, 12, 0, tzinfo=UTC), date(2027, 3, 13)),
    ],
)
def test_the_day_a_run_is_for(time, zone, started, day):
    """Fails if a late start counts for the next day, or the hour that daylight saving repeats
    counts as two days."""
    assert TriggerSchedule(("mon",), time, zone).nominal_date(started) == day


NIGHT = "America/New_York"  # its clocks skip 02:00 to 03:00 on 14 March 2027


@pytest.mark.parametrize(
    ("days", "time", "zone", "now", "due"),
    [
        # Today's time has passed: the week after, not the day after.
        (("mon",), "09:00", "UTC", datetime(2026, 12, 28, 9, 0), datetime(2027, 1, 4, 9, 0)),
        (("mon",), "09:00", "UTC", datetime(2026, 12, 28, 8, 59), datetime(2026, 12, 28, 9, 0)),
        # Monday there while it is still Sunday in UTC.
        (
            ("mon",),
            "07:00",
            "Asia/Singapore",
            datetime(2026, 12, 27, 22, 0),
            datetime(2026, 12, 27, 23, 0),
        ),
        # The same time on the clock is an hour earlier in UTC once the clocks change.
        (("sun",), "09:00", NIGHT, datetime(2027, 3, 13, 12, 0), datetime(2027, 3, 14, 13, 0)),
        # The time is skipped that Sunday, so it is due a week later.
        (("sun",), "02:30", NIGHT, datetime(2027, 3, 7, 8, 0), datetime(2027, 3, 21, 6, 30)),
        (("mon",), "09:00", "Mars/Base", datetime(2026, 12, 28, 9, 0), None),
    ],
    ids=["passed", "today", "another day there", "clocks change", "skipped", "unknown zone"],
)
def test_when_it_is_next_due(days, time, zone, now, due):
    """Fails if the next run is told for another day, another hour once the clocks change, or a
    day on which it doesn't run."""
    told = TriggerSchedule(days, time, zone).next_after(now.replace(tzinfo=UTC))
    assert told == (None if due is None else due.replace(tzinfo=UTC))


@pytest.mark.parametrize(
    ("days", "time", "zone", "skipped"),
    [
        (("sun",), "02:30", NIGHT, date(2027, 3, 14)),
        (("mon",), "02:30", NIGHT, None),
        (("sun",), "03:00", NIGHT, None),
        (("sun",), "02:30", "Asia/Singapore", None),
    ],
    ids=["skipped", "another day", "another time", "no daylight saving"],
)
def test_the_day_daylight_saving_skips(days, time, zone, skipped):
    """Fails if the page warns of a day that is not skipped, or misses the one that is."""
    now = datetime(2026, 12, 28, tzinfo=UTC)
    assert TriggerSchedule(days, time, zone).skipped_day(now) == skipped


@pytest.mark.parametrize("given", [stored(), event()], ids=["schedule", "event"])
async def test_a_task_gets_the_agent_with_its_work_back_from_temporal(given):
    """Fails if a change of an agent that does work by itself stops at its first step, because
    what starts that work can't be read from the task's history."""
    agent = parse_agent("it-helper", block(given, version=1))
    converter = DataConverter.default
    [back] = await converter.decode(await converter.encode([agent]), [AgentVersion])
    assert back.triggers == agent.triggers
