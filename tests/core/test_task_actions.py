"""Comments on items and the Edit button on the approval card."""

import dataclasses
import json
import secrets
import uuid
from urllib.parse import urlencode

import pytest
from fastapi.testclient import TestClient
from slack_sdk.signature import SignatureVerifier

from agentos import ids
from agentos.config import TASK_QUEUE, Settings, TenantsConfig
from agentos.gateway.app import create_app
from agentos.models import (
    ApprovalDecision,
    ApproverDecision,
    ConversationRef,
    DraftView,
    EditRequest,
    InboundMessage,
    LLMResponse,
    TaskSpec,
    ToolCall,
    TurnContext,
)
from agentos.slack_client import FakeSlack
from agentos.stores import InMemoryTaskLinkStore
from agentos.workflows.conversation import ConversationWorkflow
from agentos.workflows.task import MAX_EDITS, TaskWorkflow
from tests.conftest import ALICE, BOB, DB_ID, OTHER_DB_ID, TEAM, TENANT, eventually, title_prop
from tests.helpers.gateway import FakeHandle, FakeTemporalClient, signed_headers

NONCE = "nonce-1"


def ctx() -> TurnContext:
    return TurnContext(
        tenant_id=TENANT,
        agent_id="it-helper",
        agent_version=1,
        requester_user_id=ALICE,
        channel="C_GENERAL",
        thread_ts="1700000000.000100",
        channel_kind="channel",
    )


def comment_spec(item: str, comment: str = "Any update on this?") -> TaskSpec:
    return TaskSpec(ctx(), "add_comment", {"item": item, "comment": comment}, NONCE)


def create_spec() -> TaskSpec:
    payload = {"title": "New monitor", "details": "Mine flickers.", "database_id": DB_ID}
    return TaskSpec(ctx(), "create_item", payload, NONCE)


async def start(h, spec: TaskSpec):
    return await h.client.start_workflow(
        TaskWorkflow.run,
        spec,
        id=ids.task_id(TENANT, str(uuid.uuid4())),
        task_queue=TASK_QUEUE,
    )


async def wait_state(handle, expected: str):
    async def check():
        return await handle.query(TaskWorkflow.state) == expected

    await eventually(check, timeout=20)


async def draft(handle) -> DraftView:
    return await handle.query(TaskWorkflow.draft)


def cards(h):
    return [p for p in h.slack.posts() if p["blocks"]]


def thread_posts(h, needle: str):
    return [p for p in h.slack.posts() if p["thread_ts"] and needle in p["text"]]


def all_comment_text(h) -> list[str]:
    out = []
    for comments in h.notion.comments.values():
        for c in comments:
            out.append("".join(t["text"]["content"] for t in c["rich_text"]))
    return out


# --- Comment on items -----------------------------------------------------------


async def test_add_comment_offered_to_model(harness):
    h = harness
    h.llm.queue(LLMResponse(text="Hi", tool_calls=[], stop_reason="end_turn"))
    msg = InboundMessage("Ev1", ALICE, "hello", "C_GENERAL", "1700000000.000100", "channel")
    await h.client.start_workflow(
        ConversationWorkflow.run,
        ConversationRef(TENANT, "it-helper", "C_GENERAL", "1700000000.000100"),
        id=ids.conversation_id(TENANT, "C_GENERAL", "1700000000.000100"),
        task_queue=TASK_QUEUE,
        start_signal="message",
        start_signal_args=[msg],
    )
    await eventually(lambda: h.llm.calls)

    tool = next(t for t in h.llm.calls[0]["tools"] if t["name"] == "add_comment")
    assert set(tool["input_schema"]["properties"]) == {"item", "comment"}
    assert tool["input_schema"]["required"] == ["item", "comment"]


async def test_add_comment_tool_call_starts_task(harness):
    h = harness
    page = h.notion.add_page(DB_ID, {"Name": title_prop("Broken VPN")})
    h.llm.queue(
        LLMResponse(
            text=None,
            tool_calls=[
                ToolCall("tu_1", "add_comment", {"item": page["url"], "comment": "Still broken"})
            ],
            stop_reason="tool_use",
        ),
        LLMResponse(text="Drafted.", tool_calls=[], stop_reason="end_turn"),
    )
    msg = InboundMessage(
        "Ev2", ALICE, "comment please", "C_GENERAL", "1700000000.000100", "channel"
    )
    await h.client.start_workflow(
        ConversationWorkflow.run,
        ConversationRef(TENANT, "it-helper", "C_GENERAL", "1700000000.000100"),
        id=ids.conversation_id(TENANT, "C_GENERAL", "1700000000.000100"),
        task_queue=TASK_QUEUE,
        start_signal="message",
        start_signal_args=[msg],
    )
    await eventually(lambda: cards(h))

    result = h.llm.calls[1]["messages"][-1]["content"][0]
    assert "approval card" in result["content"]
    assert h.notion.comments == {}


async def test_comment_on_ungranted_item_fails_without_card(harness):
    h = harness
    page = h.notion.add_page(OTHER_DB_ID, {"Name": title_prop("Secret HR case")})
    handle = await start(h, comment_spec(page["id"]))

    assert await handle.result() == "failed"

    assert cards(h) == []
    assert len(thread_posts(h, "can't comment")) == 1
    assert h.notion.count("create_comment") == 0
    assert all_comment_text(h) == []


async def test_comment_card_shows_item_and_comment(harness):
    h = harness
    page = h.notion.add_page(DB_ID, {"Name": title_prop("Broken VPN")})
    handle = await start(h, comment_spec(page["url"], "Please prioritise this."))
    await wait_state(handle, "awaiting_approval")

    card = cards(h)[0]
    assert card["channel"] == f"D-{ALICE}"
    text = json.dumps(card["blocks"])
    assert "wants to comment on *Broken VPN*" in text
    assert "Please prioritise this." in text
    actions = next(b for b in card["blocks"] if b["type"] == "actions")
    assert [e["action_id"] for e in actions["elements"]] == [
        "task_approve",
        "task_edit",
        "task_cancel",
    ]
    assert h.notion.count("create_comment") == 0


async def test_comment_runs_once_after_lost_response(harness):
    h = harness
    page = h.notion.add_page(DB_ID, {"Name": title_prop("Broken VPN")})
    handle = await start(h, comment_spec(page["id"], "Please prioritise this."))
    await wait_state(handle, "awaiting_approval")
    h.notion.fail_after_write("comment")

    await handle.signal(TaskWorkflow.decision, ApprovalDecision(NONCE, ALICE, True))

    assert await handle.result() == "done"
    texts = all_comment_text(h)
    assert len(texts) == 1
    assert texts[0].startswith("Please prioritise this.")
    assert "ref " in texts[0] and "IT helper" in texts[0]
    assert len(thread_posts(h, "Commented on Broken VPN")) == 1
    assert [u["text"] for u in h.slack.updates()][-1] == "Commented: Broken VPN"


# --- Edit on the card ---------------------------------------------------------------


class QueryableHandle:
    def __init__(self, client, workflow_id):
        self._client, self.workflow_id = client, workflow_id

    async def query(self, name, result_type=None):
        assert name == "draft"
        return self._client.draft

    async def signal(self, name, arg):
        await FakeHandle(self._client, self.workflow_id).signal(name, arg)


class QueryableTemporal(FakeTemporalClient):
    def __init__(self, draft: DraftView):
        super().__init__()
        self.draft = draft

    def get_workflow_handle(self, workflow_id):
        return QueryableHandle(self, workflow_id)


TASK_ID = ids.task_id(TENANT, "abc")


def gateway(agents, draft: DraftView):
    sec = secrets.token_hex(16)
    temporal = QueryableTemporal(draft)
    slack = FakeSlack()

    async def slack_for(tenant):
        return slack

    app = create_app(
        Settings(),
        TenantsConfig.of(agents),
        temporal,
        InMemoryTaskLinkStore(),
        SignatureVerifier(sec),
        slack_for=slack_for,
    )
    return TestClient(app), sec, temporal, slack


def post_interaction(client, sec, payload: dict):
    body = urlencode({"payload": json.dumps(payload)}).encode()
    headers = signed_headers(sec, body, "application/x-www-form-urlencoded")
    return client.post("/slack/interactivity", content=body, headers=headers)


def an_edit_draft(editable: bool = True) -> DraftView:
    return DraftView(
        tool_name="create_item",
        fields={"title": "New monitor", "details": "Mine flickers."},
        nonce="n-current",
        requester_user_id=ALICE,
        editable=editable,
    )


def edit_click(clicker: str, nonce: str = "n-current") -> dict:
    return {
        "type": "block_actions",
        "team": {"id": TEAM},
        "user": {"id": clicker},
        "trigger_id": "trig-1",
        "actions": [
            {
                "action_id": "task_edit",
                "value": json.dumps({"task_id": TASK_ID, "nonce": nonce}),
            }
        ],
    }


def test_edit_click_opens_prefilled_modal(agents):
    client, sec, _, slack = gateway(agents, an_edit_draft())

    assert post_interaction(client, sec, edit_click(ALICE)).status_code == 200

    [opened] = slack.views()
    assert opened["trigger_id"] == "trig-1"
    view = opened["view"]
    assert view["callback_id"] == "task_edit"
    assert json.loads(view["private_metadata"]) == {"task_id": TASK_ID, "nonce": "n-current"}
    inputs = {b["block_id"]: b["element"] for b in view["blocks"]}
    assert inputs["title"]["initial_value"] == "New monitor"
    assert inputs["title"]["max_length"] == 150
    assert inputs["details"]["initial_value"] == "Mine flickers."
    assert inputs["details"]["max_length"] == 1900


@pytest.mark.parametrize(
    ("tool_name", "fields", "multiline"),
    [
        ("append_row", {"name": "alice", "title": "engineer"}, {"name": True, "title": True}),
        ("create_doc", {"title": "Offer for Bob", "name": "Bob"}, {"title": False, "name": True}),
        (
            "suggest_doc_edit",
            {"New text 1": "June", "New text 2": ""},
            dict.fromkeys(["New text 1", "New text 2"], True),
        ),
    ],
    ids=["append-columns", "create-title-and-blanks", "suggested-changes"],
)
def test_the_edit_form_inputs_are_multiline_except_a_create_title(
    agents, tool_name, fields, multiline
):
    """Fails if an append column's input is single-line (even one named title), or a
    create-from-template input other than the title is single-line."""
    draft = DraftView(
        tool_name=tool_name,
        fields=fields,
        nonce="n-current",
        requester_user_id=ALICE,
        editable=True,
    )
    client, sec, _, slack = gateway(agents, draft)

    assert post_interaction(client, sec, edit_click(ALICE)).status_code == 200

    [opened] = slack.views()
    inputs = {b["block_id"]: b["element"] for b in opened["view"]["blocks"]}
    assert {name: element["multiline"] for name, element in inputs.items()} == multiline


def test_edit_click_by_someone_else_is_ignored(agents):
    client, sec, _, slack = gateway(agents, an_edit_draft())

    assert post_interaction(client, sec, edit_click(BOB)).status_code == 200
    # An old card (stale nonce) and a draft that is no longer editable open nothing either.
    assert post_interaction(client, sec, edit_click(ALICE, nonce="n-old")).status_code == 200
    client2, sec2, _, slack2 = gateway(agents, an_edit_draft(editable=False))
    assert post_interaction(client2, sec2, edit_click(ALICE)).status_code == 200

    assert slack.views() == []
    assert slack2.views() == []


def submission(values: dict, user: str = ALICE) -> dict:
    return {
        "type": "view_submission",
        "team": {"id": TEAM},
        "user": {"id": user},
        "view": {
            "callback_id": "task_edit",
            "private_metadata": json.dumps({"task_id": TASK_ID, "nonce": "n-current"}),
            "state": {
                "values": {
                    k: {"value": {"type": "plain_text_input", "value": v}}
                    for k, v in values.items()
                }
            },
        },
    }


def test_empty_edit_returns_modal_errors(agents):
    client, sec, temporal, _ = gateway(agents, an_edit_draft())

    resp = post_interaction(client, sec, submission({"title": "   ", "details": "ok"}))

    assert resp.status_code == 200
    body = resp.json()
    assert body["response_action"] == "errors"
    assert list(body["errors"]) == ["title"]
    assert temporal.signals == []


def test_a_suggested_change_keeps_its_spaces_and_may_be_empty(agents):
    """Fails if saving a suggested change trims its new text or refuses an empty one."""
    draft = DraftView(
        tool_name="suggest_doc_edit",
        fields={"New text 1": "June", "New text 2": "x"},
        nonce="n-current",
        requester_user_id=ALICE,
        editable=True,
    )
    client, sec, temporal, _ = gateway(agents, draft)
    saved = {"New text 1": " July\n", "New text 2": None}

    assert post_interaction(client, sec, submission(saved)).content == b""

    [(_, _, request)] = temporal.signals
    assert request.fields == {"New text 1": " July\n", "New text 2": ""}


async def test_an_invalid_suggested_change_is_refused_under_its_own_field(agents):
    """Fails if an invalid Edit-form save is kept, or the error is not under New text 2."""
    draft = DraftView(
        tool_name="suggest_doc_edit",
        fields={},
        nonce="n-current",
        requester_user_id=ALICE,
        editable=True,
        revision=1,
    )
    client, sec, temporal, _ = gateway(agents, draft)
    await client.app.state.deps.content.put_draft(
        TENANT,
        TASK_ID,
        1,
        {"edits": [{"find": "May", "replace": "June"}, {"find": "Sam", "replace": "Ada"}]},
    )

    resp = post_interaction(
        client, sec, submission({"New text 1": "June", "New text 2": "Ada\u200b"})
    )

    assert resp.json() == {
        "response_action": "errors",
        "errors": {"New text 2": "New text 2 has a character that cannot be used. Leave it out."},
    }
    assert temporal.signals == []


@pytest.mark.parametrize(
    ("new", "error"),
    [
        (" 8 May ", None),
        ("8\u202e May", "a character that does not show"),
        ("1 May", "The new text is the same as the old text."),
    ],
    ids=["spaces kept", "hidden character", "nothing changed"],
)
async def test_a_new_text_for_a_slide_is_checked_when_it_is_saved(agents, new, error):
    """Fails if saving trims the new text, or keeps one the slide would not get as it is without
    saying so under the field."""
    draft = DraftView(
        tool_name="replace_slide_text",
        fields={},
        nonce="n-current",
        requester_user_id=ALICE,
        editable=True,
        revision=1,
    )
    client, sec, temporal, _ = gateway(agents, draft)
    content = client.app.state.deps.content
    await content.put_draft(TENANT, TASK_ID, 1, {"old_text": "1 May", "text": "7 May"})

    resp = post_interaction(client, sec, submission({"text": new}))

    if error is None:
        [(_, _, request)] = temporal.signals
        kept = await content.get_inbound(TENANT, request.edit_id)
        assert kept["fields"] == {"text": new}
    else:
        assert error in resp.json()["errors"]["text"]
        assert temporal.signals == []


def test_valid_edit_submission_signals_and_closes_modal(agents):
    client, sec, temporal, _ = gateway(agents, an_edit_draft())

    resp = post_interaction(client, sec, submission({"title": " Better ", "details": "Fine"}))

    assert resp.status_code == 200
    assert resp.content == b""
    assert temporal.signals == [
        (TASK_ID, "edit", EditRequest("n-current", ALICE, {"title": "Better", "details": "Fine"}))
    ]


@pytest.mark.parametrize(
    "draft,values,block",
    [
        (an_edit_draft(), {"title": "x" * 151, "details": "ok"}, "title"),
        # 600 characters, 2400 once escaped: over the card's room.
        (an_edit_draft(), {"title": "ok", "details": "<" * 600}, "details"),
        (
            dataclasses.replace(an_edit_draft(), nonce="n-new"),
            {"title": "a", "details": "b"},
            "title",
        ),
        (an_edit_draft(editable=False), {"title": "a", "details": "b"}, "title"),
    ],
    ids=["too-long", "too-long-escaped", "stale-nonce", "no-longer-editable"],
)
def test_edit_that_cannot_be_applied_keeps_the_modal_open(agents, draft, values, block):
    """Fails if a rejected edit closes the form without a message, or still signals the task."""
    client, sec, temporal, _ = gateway(agents, draft)

    body = post_interaction(client, sec, submission(values)).json()

    assert body["response_action"] == "errors"
    assert block in body["errors"]
    assert temporal.signals == []


# --- the approver's card ----------------------------------------------------------


def asked_draft(nonce: str = "n-approver") -> DraftView:
    return dataclasses.replace(an_edit_draft(), approver_nonce=nonce)


def approver_click(action_id: str, task_id: str = TASK_ID) -> dict:
    click = edit_click(BOB, nonce="n-approver")
    value = json.dumps({"task_id": task_id, "nonce": "n-approver"})
    click["actions"] = [{"action_id": action_id, "value": value}]
    return click


def decline_form(client, sec, slack, reason: str | None) -> dict:
    """The form a click on Decline opened, filled in by the same person."""
    assert post_interaction(client, sec, approver_click("approver_decline")).status_code == 200
    view = slack.views()[-1]["view"]
    return {
        "type": "view_submission",
        "team": {"id": TEAM},
        "user": {"id": BOB},
        "view": view | {"state": {"values": {"reason": {"value": {"value": reason}}}}},
    }


def test_an_approvers_yes_reaches_the_task_as_theirs(agents):
    """Fails if Approve on the approver's card is sent as the requester's decision, or as
    anybody's but the person Slack says clicked, or one of another tenant's task is sent."""
    client, sec, temporal, _ = gateway(agents, an_edit_draft())

    post_interaction(client, sec, approver_click("approver_approve", "other:task:abc"))
    post_interaction(client, sec, approver_click("approver_approve"))

    assert temporal.signals == [
        (TASK_ID, "approver_decision", ApproverDecision("n-approver", BOB, True))
    ]


async def test_a_decline_is_sent_with_a_reference_to_its_reason(agents):
    """Fails if the reason itself is signalled, is lost, or a form sent again after a failure
    is refused or counts as another reason."""
    client, sec, temporal, slack = gateway(agents, asked_draft())
    form = decline_form(client, sec, slack, " Too expensive ")
    temporal.fail_next_signal = TimeoutError("no answer")

    assert post_interaction(client, sec, form).json()["response_action"] == "errors"
    [kept] = client.app.state.deps.content.inbound
    assert post_interaction(client, sec, form).content == b""

    [(_, name, decision)] = temporal.signals
    assert name == "approver_decision"
    assert decision == ApproverDecision("n-approver", BOB, False, kept[1])
    row = await client.app.state.deps.content.get_inbound(TENANT, decision.reason_id)
    assert (row["task_id"], row["user_id"], row["text"]) == (TASK_ID, BOB, "Too expensive")


@pytest.mark.parametrize("reason", [None, "   ", "x" * 501], ids=["none", "blank", "too-long"])
def test_a_decline_needs_a_reason_that_fits(agents, reason):
    """Fails if a decline is sent without a reason, or with one longer than the form allows."""
    client, sec, temporal, slack = gateway(agents, asked_draft())

    answer = post_interaction(client, sec, decline_form(client, sec, slack, reason)).json()

    assert list(answer["errors"]) == ["reason"]
    assert temporal.signals == []


@pytest.mark.parametrize("now", ["n-newer", ""], ids=["somebody-else-asked", "answered"])
def test_a_decline_that_comes_too_late_says_so(agents, now):
    """Fails if a form for a request that no longer waits for this person closes as if it had
    declined it."""
    client, sec, temporal, slack = gateway(agents, asked_draft(now))

    answer = post_interaction(client, sec, decline_form(client, sec, slack, "Too late")).json()

    assert "nothing was sent" in answer["errors"]["reason"]
    assert temporal.signals == []
    assert client.app.state.deps.content.inbound == {}


async def test_edit_replaces_draft_and_requires_new_approval(harness):
    h = harness
    handle = await start(h, create_spec())
    await wait_state(handle, "awaiting_approval")
    before = await draft(handle)
    assert before.editable and before.nonce == NONCE

    await handle.signal(
        TaskWorkflow.edit, EditRequest(NONCE, ALICE, {"title": "Better monitor", "details": "New."})
    )
    after = await eventually(lambda: _changed(handle))

    assert after.nonce != NONCE
    assert after.fields == {"title": "Better monitor", "details": "New."}
    # The card was redrawn in place with the new nonce and the edit note.
    refreshed = await eventually(lambda: h.slack.updates())
    text = json.dumps(refreshed[-1]["blocks"], ensure_ascii=False)
    assert "Better monitor" in text and "Edited — review and approve again" in text
    assert after.nonce in text and NONCE not in text

    # A decision on the superseded nonce is refused: the task still waits, so
    # the edit that follows (the settle point) is still accepted.
    await handle.signal(TaskWorkflow.decision, ApprovalDecision(NONCE, ALICE, True))
    await handle.signal(
        TaskWorkflow.edit, EditRequest(after.nonce, ALICE, {"title": "Final", "details": "x"})
    )
    final = await eventually(lambda: _nonce_not(handle, after.nonce))
    assert await handle.query(TaskWorkflow.state) == "awaiting_approval"
    assert h.notion.count("create_page") == 0
    after = final

    await handle.signal(TaskWorkflow.decision, ApprovalDecision(after.nonce, ALICE, True))
    await wait_state(handle, "watching")
    [page] = h.notion.all_pages(DB_ID)
    assert page["properties"]["Name"]["title"][0]["plain_text"] == "Final"


async def _changed(handle):
    d = await draft(handle)
    return d if d.nonce != NONCE else None


async def test_bad_edits_are_ignored(harness):
    h = harness
    handle = await start(h, create_spec())
    await wait_state(handle, "awaiting_approval")

    await handle.signal(TaskWorkflow.edit, EditRequest(NONCE, BOB, {"title": "x", "details": "y"}))
    await handle.signal(
        TaskWorkflow.edit, EditRequest("old", ALICE, {"title": "x", "details": "y"})
    )
    await handle.signal(TaskWorkflow.edit, EditRequest(NONCE, ALICE, {"title": "x"}))
    await handle.signal(
        TaskWorkflow.edit, EditRequest(NONCE, ALICE, {"title": " ", "details": "y"})
    )
    await handle.signal(
        TaskWorkflow.edit, EditRequest(NONCE, ALICE, {"title": "t" * 151, "details": "y"})
    )
    # Settle point: an edit on the original nonce is accepted only if none of
    # the bad ones above was.
    await handle.signal(
        TaskWorkflow.edit, EditRequest(NONCE, ALICE, {"title": "Settled", "details": "y"})
    )
    d = await eventually(lambda: _nonce_not(handle, NONCE))
    assert d.fields == {"title": "Settled", "details": "y"}


async def test_edit_limit(harness):
    h = harness
    handle = await start(h, create_spec())
    await wait_state(handle, "awaiting_approval")

    nonce = NONCE
    for i in range(MAX_EDITS):
        await handle.signal(
            TaskWorkflow.edit, EditRequest(nonce, ALICE, {"title": f"T{i}", "details": "d"})
        )
        nonce = (await eventually(lambda n=nonce: _nonce_not(handle, n))).nonce

    last = await draft(handle)
    assert last.fields["title"] == f"T{MAX_EDITS - 1}"
    assert last.editable is False

    await handle.signal(
        TaskWorkflow.edit, EditRequest(nonce, ALICE, {"title": "too many", "details": "d"})
    )
    # Settle point: approve, then the filed page carries the last accepted edit.
    await handle.signal(TaskWorkflow.decision, ApprovalDecision(nonce, ALICE, True))
    await wait_state(handle, "watching")
    [page] = h.notion.all_pages(DB_ID)
    assert page["properties"]["Name"]["title"][0]["plain_text"] == f"T{MAX_EDITS - 1}"


async def _nonce_not(handle, nonce):
    d = await draft(handle)
    return d if d.nonce != nonce else None


@pytest.fixture(autouse=True)
def _quiet_workflow_logs(caplog):
    caplog.set_level("ERROR", logger="temporalio.workflow")
