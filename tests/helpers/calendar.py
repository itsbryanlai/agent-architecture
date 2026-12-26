"""An agent that may change a calendar, and the changes it asks for."""

import json
import uuid
from dataclasses import replace
from datetime import UTC, datetime

from agentos import ids
from agentos.config import TASK_QUEUE, CalendarGrant
from agentos.connectors.calendar import CalendarConnector
from agentos.connectors.google_calendar import CalendarEvent
from agentos.connectors.google_iam import FakeGoogleAccounts
from agentos.drive_connections import SERVICE_ACCOUNT, USER
from agentos.google_connections import InMemoryCalendarConnectionStore
from agentos.models import LLMResponse, TaskSpec, ToolCall, TurnContext
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, TENANT, eventually
from tests.helpers.agents import republish
from tests.helpers.conversation import CHANNEL, THREAD, start_stored_conversation
from tests.helpers.tasks import NONCE

TEAM_CALENDAR = "team@acme.test"
BUILT_IN = "agent@x.iam.gserviceaccount.com"
OWN_USER = "it-helper@acme.test"
GUESTS = ["dana@other.test", "erin@acme.test"]
# In Berlin it is half past midnight on Friday, 1 January 2027.
NOW = datetime(2026, 12, 31, 23, 30, tzinfo=UTC)
WRITES = ("create_event", "invite_to_event", "move_event")
INPUTS = {
    "create_event": {
        "title": "Zebra merger talks",
        "start": "2027-01-11T10:00",
        "end": "2027-01-11T11:00",
        "place": "Room 4 <b>",
        "description": "Bring *numbers*",
    },
    "move_event": {"event": "ev-there", "start": "2027-01-12T14:00", "end": "2027-01-12T15:00"},
}
INPUTS["invite_to_event"] = INPUTS["create_event"] | {"guests": GUESTS}


def there(**more) -> CalendarEvent:
    """An event that is on the calendar already, with guests."""
    start, end = (datetime(2027, 1, 11, hour, tzinfo=UTC) for hour in (9, 10))
    url = "https://www.google.com/calendar/event?eid=there"
    guests = tuple(GUESTS)
    event = CalendarEvent(
        "ev-there", "Zebra review", start, end, "Europe/Berlin", url, guests, etag='"0"'
    )
    return replace(event, **more)


async def give_calendar(h, *events, own_user=True, role="writer") -> FakeGoogleAccounts:
    """Give it-helper the team's calendar, connected as its own Google user or as the built-in
    address, and every calendar action."""
    google = h.acts.google or FakeGoogleAccounts()
    google.add_calendar(TEAM_CALENDAR, "Team", role=role, events=list(events) or [there()])
    connections = InMemoryCalendarConnectionStore()
    address, kind = (OWN_USER, USER) if own_user else (BUILT_IN, SERVICE_ACCOUNT)
    await connections.connect(TENANT, address, datetime(2026, 12, 1, tzinfo=UTC), kind=kind)
    h.acts.google, h.acts.calendar_connections = google, connections
    h.acts.clock = lambda: NOW
    h.acts.visibility_interval = 0

    def change(definition: dict) -> None:
        calendar = {"id": TEAM_CALENDAR, "name": "Team", "time_zone": "Europe/Berlin"}
        definition["grants"]["calendar"] = {"calendars": [calendar]}
        definition["actions"] = [*definition.get("actions", []), "list_events", *WRITES]

    await republish(h.acts.agents, "it-helper", change)
    return google


def team_connector(google, address=OWN_USER) -> CalendarConnector:
    async def account():
        return address

    grant = CalendarGrant(TEAM_CALENDAR, "Team", "Europe/Berlin")
    return CalendarConnector(google, account, [grant])


async def event_spec(h, kind: str) -> tuple[TaskSpec, str]:
    """An approved change with its stored draft, and the ID of its task."""
    task_id = ids.task_id(TENANT, str(uuid.uuid4()))
    new_id = ids.calendar_event_id(TENANT, task_id)
    draft = await team_connector(h.acts.google).draft_event(kind, INPUTS[kind], new_id, NOW)
    await h.acts.content.put_draft(TENANT, task_id, 1, draft)
    ctx = TurnContext(TENANT, "it-helper", 1, ALICE, CHANNEL, THREAD, "channel")
    return TaskSpec(ctx, kind, {}, NONCE, tool=kind, draft_ref=task_id, revision=1), task_id


async def start_event_task(h, kind: str):
    spec, task_id = await event_spec(h, kind)
    return await h.client.start_workflow(TaskWorkflow.run, spec, id=task_id, task_queue=TASK_QUEUE)


async def ask_for(h, kind: str, tool_input: dict | None = None):
    """A turn in which the model asks for a change. Returns the conversation, once answered."""
    call = ToolCall("tu_1", kind, tool_input or INPUTS[kind])
    h.llm.queue(
        LLMResponse(text=None, tool_calls=[call], stop_reason="tool_use"),
        LLMResponse(text="Drafted.", tool_calls=[], stop_reason="end_turn"),
    )
    handle = await start_stored_conversation(h, "Ev1", "please do it")
    await eventually(lambda: len(h.llm.calls) == 2)
    return handle


def card_text(blocks: list[dict]) -> str:
    """Everything a card says, one block on each line."""
    said = []
    for block in blocks:
        if block["type"] == "section":
            said.append(block["text"]["text"])
        elif block["type"] == "context":
            said += [e["text"] for e in block["elements"]]
    return "\n".join(said)


def cards(h) -> list[dict]:
    return [p for p in h.slack.posts() if p["blocks"]]


def card_ref(card: dict) -> tuple[str, str]:
    """The task and the nonce a card's buttons carry."""
    actions = next(b for b in card["blocks"] if b["type"] == "actions")
    value = json.loads(actions["elements"][0]["value"])
    return value["task_id"], value["nonce"]
