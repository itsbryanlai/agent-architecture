"""The button and the form with which a person says what a decision changes."""

import secrets
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient
from slack_sdk.signature import SignatureVerifier

from agentos import ids
from agentos import rollout_store as rows
from agentos.config import Settings, TenantsConfig
from agentos.decision_thread import Thread
from agentos.decision_words import question
from agentos.finding import Change
from agentos.gateway.app import create_app
from agentos.rollout_store import InMemoryRolloutStore, Rollout
from agentos.slack_client import FakeSlack
from agentos.stores import InMemoryTaskLinkStore
from tests.conftest import ALICE, BOB, TEAM, TENANT
from tests.helpers.gateway import FakeTemporalClient, post_interaction

RUN = ids.rollout_id(TENANT, "abc")
THREAD = Thread(why="not_clear", draft=Change("the launch", "", "14 March"))
VALUES = {"what": "the launch", "old": " 7  March ", "new": "14 March"}
CLOSED = "This question is closed, so nothing was sent. Tag the agent again in the thread."
NOT_YOURS = "Only the person who asked can answer this."


class Gateway:
    """The gateway with one run of Alice that waits for its answer."""

    def __init__(self, agents):
        self.secret = secrets.token_hex(16)
        self.temporal, self.slack = FakeTemporalClient(), FakeSlack()
        self.rollouts = InMemoryRolloutStore()

        async def slack_for(tenant):
            return self.slack

        app = create_app(
            Settings(),
            TenantsConfig.of(agents),
            self.temporal,
            InMemoryTaskLinkStore(),
            SignatureVerifier(self.secret),
            slack_for=slack_for,
            rollouts=self.rollouts,
        )
        self.client = TestClient(app)
        self.content = app.state.deps.content

    def send(self, payload: dict):
        return post_interaction(self.client, self.secret, {"team": {"id": TEAM}} | payload)

    def click(self, user: str = ALICE) -> dict | None:
        """Press the button of the question as it was posted. Returns the form that opened."""
        actions = question(RUN, THREAD, "Alice").blocks[1]["elements"]
        self.send(
            {
                "type": "block_actions",
                "user": {"id": user},
                "trigger_id": "t1",
                "channel": {"id": "C_GENERAL"},
                "message": {"ts": "2.0", "thread_ts": "1.0"},
                "actions": actions,
            }
        )
        views = self.slack.views()
        return views[-1]["view"] if views else None

    def submit(self, form: dict, user: str = ALICE, **values) -> dict:
        """Send the form. Returns what is wrong, by field; nothing when it was taken."""
        typed = {name: {"value": {"value": v}} for name, v in (VALUES | values).items()}
        answer = self.send(
            {
                "type": "view_submission",
                "user": {"id": user},
                "view": form | {"state": {"values": typed}},
            }
        )
        return answer.json()["errors"] if answer.content else {}


@pytest.fixture
async def gateway(agents):
    gateway = Gateway(agents)
    now = datetime.now(UTC)
    run = Rollout(TENANT, RUN, "it-helper", now, now, rows.WAITING, ALICE, "C_GENERAL", "1.0")
    await gateway.rollouts.open(replace(run, thread=THREAD))
    return gateway


async def test_the_answer_reaches_the_run_as_a_reference(gateway):
    """Fails if the form does not start with what was understood, its words are signalled or
    lost, or the form sent again after a failure is refused or counts as another answer."""
    form = gateway.click()
    starts = {b["block_id"]: b["element"].get("initial_value", "") for b in form["blocks"]}
    assert starts == {"what": "the launch", "old": "", "new": "14 March"}
    gateway.temporal.fail_next_signal = TimeoutError("no answer")

    assert gateway.submit(form)
    assert gateway.submit(form) == {}

    [(workflow_id, name, answer_id)] = gateway.temporal.signals
    assert (workflow_id, name) == (RUN, "decision_given")
    assert len(gateway.content.inbound) == 1
    row = await gateway.content.get_inbound(TENANT, answer_id)
    assert (row["rollout_id"], row["user_id"]) == (RUN, ALICE)
    assert row["fields"] == {"what": "the launch", "old": "7 March", "new": "14 March"}


@pytest.mark.parametrize(
    ("user", "state", "told"),
    [(BOB, rows.WAITING, NOT_YOURS), (ALICE, rows.REPLACED, CLOSED)],
    ids=["somebody else", "closed"],
)
async def test_the_button_opens_nothing_where_no_answer_is_wanted(gateway, user, state, told):
    """Fails if somebody else, or a click on a question that is closed, gets the form or no
    word about it."""
    if state != rows.WAITING:
        await gateway.rollouts.end(TENANT, RUN, state)

    assert gateway.click(user) is None

    [note] = gateway.slack.ephemerals()
    assert (note["user_id"], note["text"], note["thread_ts"]) == (user, told, "1.0")


@pytest.mark.parametrize(
    ("change", "problems"),
    [
        ({"old": "  "}, {"old": "This can't be empty."}),
        ({"what": None}, {"what": "This can't be empty."}),
        ({"new": "7 march"}, {"new": "This is the same as before. Give the new value."}),
        ({"new": "x" * 201}, {"new": "Keep it to 200 characters or fewer."}),
        ({"user": BOB}, {"new": NOT_YOURS}),
        ({"state": rows.ENDED}, {"new": CLOSED}),
        ({"gone": True}, {"new": CLOSED}),
    ],
    ids=["blank", "missing", "no change", "too long", "somebody else", "run over", "run gone"],
)
async def test_an_answer_that_does_not_count_keeps_the_form_open(gateway, change, problems):
    """Fails if a form closes as if the list were coming when it is not, or without saying what
    is wrong."""
    form = gateway.click()
    if "state" in change:
        await gateway.rollouts.end(TENANT, RUN, change.pop("state"))
    if change.pop("gone", False):
        gateway.temporal.missing.add(RUN)

    assert gateway.submit(form, **change) == problems
    assert gateway.temporal.signals == []
