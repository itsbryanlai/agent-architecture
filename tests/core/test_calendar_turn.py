"""An agent that was given a calendar, through a whole turn."""

from datetime import UTC, datetime

import pytest

from agentos import ids
from agentos.config import parse_agents_config
from agentos.connector_health import SIGN_IN_LOST
from agentos.connectors.google_calendar import CalendarError, CalendarEvent
from agentos.connectors.google_iam import FakeGoogleAccounts
from agentos.google_connections import InMemoryCalendarConnectionStore
from agentos.models import LLMResponse, ToolCall
from tests.conftest import TENANT, agents_dict, eventually
from tests.helpers.agents import republish
from tests.helpers.conversation import CHANNEL, THREAD, inbound, start_conversation

TEAM = "team@acme.test"
GUEST = "dana@other.test"
TITLE = "Zebra merger talks"
DAY = {"from": "2027-01-01T09:00", "to": "2027-01-01T17:00"}
CALENDAR_TOOLS = {"find_free_times", "list_events"}


@pytest.fixture
def agents():
    raw = agents_dict()
    helper = raw["agents"]["it-helper"]
    helper["actions"] = ["search_items", "find_free_times", "list_events"]
    calendar = {"id": TEAM, "name": "Team", "time_zone": "Europe/Berlin"}
    helper["grants"]["calendar"] = {"calendars": [calendar]}
    return parse_agents_config(raw)


@pytest.fixture
async def h(harness):
    google, connections = FakeGoogleAccounts(), InMemoryCalendarConnectionStore()
    start, end = (datetime(2027, 1, 1, hour, tzinfo=UTC) for hour in (10, 11))
    event = CalendarEvent("e1", TITLE, start, end, "Europe/Berlin", guests=(GUEST,))
    google.add_calendar(TEAM, "Team", events=[event])
    # In Berlin the new year has already begun.
    harness.acts.clock = lambda: datetime(2026, 12, 31, 23, 30, tzinfo=UTC)
    # Long enough ago that Google knows the account everywhere.
    await connections.connect(TENANT, "agent@x.test", datetime(2026, 12, 1, tzinfo=UTC))
    harness.acts.google, harness.acts.calendar_connections = google, connections
    harness.google = google
    return harness


async def ask(h, tool: str = "list_events"):
    call = ToolCall("tu_1", tool, DAY)
    h.llm.queue(
        LLMResponse(text=None, tool_calls=[call], stop_reason="tool_use"),
        LLMResponse(text="Done", tool_calls=[], stop_reason="end_turn"),
    )
    handle = await start_conversation(h, inbound("Ev1", "what is on?"))
    await eventually(lambda: h.slack.updates())
    return handle, h.llm.calls[1]["messages"][2]["content"][0]


async def test_a_title_reaches_the_model_and_neither_temporal_nor_the_audit_log(h):
    """Fails if an event's title or a guest's address is kept in the workflow's history or an
    audit row."""
    handle, result = await ask(h)
    assert TITLE in result["content"] and not result["is_error"]
    stored = await h.history.load(TENANT, ids.conversation_id(TENANT, CHANNEL, THREAD))
    assert TITLE in stored[2]["content"][0]["content"]
    history = b"".join(e.SerializeToString() for e in (await handle.fetch_history()).events)
    for text in (TITLE, GUEST):
        assert text.encode() not in history
        assert text not in repr(h.audit.events)


@pytest.mark.parametrize(
    ("calendars", "actions", "today", "offered"),
    [
        (True, True, True, CALENDAR_TOOLS),
        (True, False, True, set()),
        (False, True, False, set()),
    ],
    ids=["given and chosen", "not chosen", "not given"],
)
async def test_the_day_and_the_tools_come_with_a_calendar(h, calendars, actions, today, offered):
    """Fails if the model has to guess what day it is where the calendar is, is offered a
    calendar action nobody chose or gave, or another agent's prompt changes every day."""

    def change(definition: dict) -> None:
        if not actions:
            definition["actions"] = ["search_items"]
        if not calendars:
            del definition["grants"]["calendar"]

    await republish(h.agent_store, "it-helper", change)
    await ask(h)
    call = h.llm.calls[0]
    line = "Today is Friday, 2027-01-01, in the time zone Europe/Berlin."
    assert (line in call["system"], "Today is" in call["system"]) == (today, today)
    assert CALENDAR_TOOLS & {t["name"] for t in call["tools"]} == offered


@pytest.mark.parametrize(
    ("error", "cause", "said"),
    [
        (CalendarError("not_found", status=404), None, "not available to me"),
        (CalendarError("reconnect_needed", status=401), SIGN_IN_LOST, "refused this account"),
    ],
    ids=["one calendar is gone", "the sign-in is gone"],
)
async def test_a_refused_read_is_told_and_only_a_lost_sign_in_breaks_the_connection(
    h, error, cause, said
):
    """Fails if a calendar that is no longer shared marks the whole connection broken, or the
    model is told of a Drive file, or gets free times that nobody read."""
    h.google.calendar_errors[TEAM] = error
    _, result = await ask(h, "find_free_times")
    assert result["is_error"] and said in result["content"]
    assert "Drive" not in result["content"] and "<free_times" not in result["content"]
    row = await h.acts.connector_health.get(TENANT, "calendar")
    assert (None if row is None else row.cause) == cause
