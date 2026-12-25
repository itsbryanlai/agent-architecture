"""A Drive section-replace task: the tool's offer, the approved replacement and its revision
lock, the moved-Doc and republish refusals, the draft validation and the edit (D-50)."""

import json
import uuid
from datetime import UTC, datetime

import pytest
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos.activities import approval_card_blocks
from agentos.approval_policy import NO_APPROVAL
from agentos.audit import canonical_sha256
from agentos.config import TASK_QUEUE
from agentos.connectors.drive import (
    DOC_MOVED_TEXT,
    SECTION_SHAPE_CHANGED_TEXT,
    DriveReader,
    heading_matches,
    section_bounds,
)
from agentos.connectors.google_iam import DocEdit
from agentos.models import (
    ApprovalDecision,
    EditRequest,
    LLMResponse,
    TaskSpec,
    ToolCall,
    TurnContext,
)
from agentos.switches import AGENT
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, TENANT, eventually
from tests.helpers.agents import republish
from tests.helpers.conversation import CHANNEL, THREAD, start_stored_conversation
from tests.helpers.drive import (
    DRIVE_SECTION,
    SECTION_HEADING,
    add_section_doc,
    drive_account_email,
    grant_section,
    section_grant_block,
)

CONV = ids.conversation_id(TENANT, CHANNEL, THREAD)
NONCE = "nonce-section"
DOC_LINK = f"https://drive.google.com/file/d/{DRIVE_SECTION}"
NEW_TEXT = "The VPN is back up."


def ctx(version: int = 1) -> TurnContext:
    return TurnContext(TENANT, "it-helper", version, ALICE, CHANNEL, THREAD, "channel")


def cards(h):
    return [p for p in h.slack.posts() if p["blocks"]]


def thread_posts(h, needle: str):
    return [p for p in h.slack.posts() if p["thread_ts"] and needle in p["text"]]


async def start_replace_task(
    h,
    text: str = NEW_TEXT,
    heading: str = SECTION_HEADING,
    tool: str = "replace_section",
    view_only: bool = False,
) -> object:
    """A section-replace task as a turn starts it now: the draft stored, the spec a reference.

    The draft carries the resolved section (before text, read revision and content range) as
    the prepare step would have frozen it."""
    task_id = ids.task_id(TENANT, str(uuid.uuid4()))
    grant = section_grant_block()
    doc = await DriveReader(h.google, "agent@x.iam.gserviceaccount.com").read_doc(DRIVE_SECTION)
    _, _, before = section_bounds(doc, heading_matches(doc.paragraphs, heading)[0])
    await h.acts.content.put_draft(
        TENANT,
        task_id,
        1,
        {
            "section_id": DRIVE_SECTION,
            "doc_id": DRIVE_SECTION,
            "heading": heading,
            "text": text,
            "page_id": DRIVE_SECTION,
            "before": before,
            "revision_id": doc.revision_id,
            "item_title": grant["name"],
            "item_url": DOC_LINK,
        },
    )
    if view_only:
        # The share is lowered after the draft's read and before the task prepares it.
        h.google.viewer_only.add(DRIVE_SECTION)
    spec = TaskSpec(ctx(), "replace_section", {}, NONCE, tool=tool, draft_ref=task_id, revision=1)
    return await h.client.start_workflow(TaskWorkflow.run, spec, id=task_id, task_queue=TASK_QUEUE)


async def wait_state(handle, expected: str):
    async def check():
        return await handle.query(TaskWorkflow.state) == expected

    await eventually(check, timeout=20)


@pytest.mark.parametrize(
    ("grants", "offered"),
    [("section granted", True), ("drive folder only", False), ("notion only", False)],
)
async def test_the_section_tool_is_offered_only_to_an_agent_with_a_granted_section(
    dharness, grants, offered
):
    """Fails if the model is offered replace_section without a granted section, or an agent
    granted a section is not offered it with the section's heading listed."""
    h = dharness
    version = 1
    if grants == "section granted":
        version = await grant_section(h)
    elif grants == "notion only":
        record = await republish(
            h.agent_store, "it-helper", lambda d: d["grants"].pop("drive", None)
        )
        version = record.version
    h.llm.queue(LLMResponse(text="Hi", tool_calls=[], stop_reason="end_turn"))

    await ActivityEnvironment().run(h.acts.call_llm, ctx(version), f"{TENANT}:conv:C1:1.1")

    tools = {t["name"] for t in h.llm.calls[0]["tools"]}
    assert ("replace_section" in tools) is offered
    if offered:
        description = next(
            t["description"] for t in h.llm.calls[0]["tools"] if t["name"] == "replace_section"
        )
        assert "VPN guide" in description and "Status" in description


async def test_an_approved_replace_writes_the_section_and_the_card_previews_before_after(
    dharness,
):
    """Fails if an approved replace writes no section, writes it twice, removes the heading or
    the text under the next heading, or the card does not preview the Doc, the heading and the
    exact before and after text that is written."""
    h = dharness
    await grant_section(h)
    h.llm.queue(
        LLMResponse(
            text=None,
            tool_calls=[
                ToolCall("tu_1", "replace_section", {"section": DRIVE_SECTION, "text": NEW_TEXT})
            ],
            stop_reason="tool_use",
        ),
        LLMResponse(text="Drafted.", tool_calls=[], stop_reason="end_turn"),
    )
    await start_stored_conversation(h, "Ev1", "update the VPN status section")
    [card] = await eventually(lambda: cards(h))

    assert card["channel"] == f"D-{ALICE}"
    text = json.dumps(card["blocks"], ensure_ascii=False)
    assert f"wants to replace the section *{SECTION_HEADING}* in *<{DOC_LINK}|VPN guide>*" in text
    assert "Before\\n" in text and "The VPN is down." in text
    assert "New text\\n" in text and NEW_TEXT in text
    actions = next(b for b in card["blocks"] if b["type"] == "actions")
    value = json.loads(actions["elements"][0]["value"])
    handle = h.client.get_workflow_handle(value["task_id"])
    await wait_state(handle, "awaiting_approval")

    await handle.signal(TaskWorkflow.decision, ApprovalDecision(value["nonce"], ALICE, True))
    assert await handle.result() == "done"

    paras = h.google.docs[DRIVE_SECTION]["paragraphs"]
    assert [(p["text"], p["style"]) for p in paras] == [
        ("Status\n", "HEADING_1"),
        (NEW_TEXT + "\n", "NORMAL_TEXT"),
        ("Other\n", "HEADING_1"),
        ("Keep this.\n", "NORMAL_TEXT"),
    ]
    assert len(h.google.doc_replace_calls) == 1
    [told] = thread_posts(h, f"Replaced a section of VPN guide ({DOC_LINK}).")
    assert told["text"] == f"Replaced a section of VPN guide ({DOC_LINK})."
    task_events = [e for e in h.audit.events if e.task_id == value["task_id"]]
    assert [(e.kind, e.tool, e.target) for e in task_events] == [
        ("approval", "replace_section", DRIVE_SECTION),
        ("write", "replace_section", DRIVE_SECTION),
    ]
    assert task_events[1].outcome == "ok"


async def test_a_moved_doc_refuses_the_replace_with_nothing_written(dharness):
    """Fails if a Doc someone else edited between approval and the write still gets the section
    replaced, or the refusal does not tell the requester the document changed and to draft again."""
    h = dharness
    await grant_section(h)
    handle = await start_replace_task(h)
    await wait_state(handle, "awaiting_approval")
    # A collaborator edits the Doc: the read revision no longer holds, and the section's text
    # is not the approved text.
    h.google.set_doc_revision(DRIVE_SECTION, "9")
    h.google.docs[DRIVE_SECTION]["paragraphs"][1]["text"] = "Someone else changed this.\n"

    await handle.signal(TaskWorkflow.decision, ApprovalDecision(NONCE, ALICE, True))

    assert await handle.result() == "failed"
    # Nothing written: the collaborator's text and revision stand (the batchUpdate the revision
    # lock refused made no change).
    paras = h.google.docs[DRIVE_SECTION]["paragraphs"]
    assert paras[1]["text"] == "Someone else changed this.\n"
    assert h.google.docs[DRIVE_SECTION]["revision_id"] == "9"
    [told] = thread_posts(h, "I couldn't replace the section in 'VPN guide'")
    assert told["text"] == (
        "I couldn't replace the section in 'VPN guide': The document changed since you "
        "approved, so nothing was written. Ask me again and I'll draft it from the current text."
    )
    assert h.slack.updates()[-1]["text"] == (
        "Failed: The document changed since you approved, so nothing was written. Ask me "
        "again and I'll draft it from the current text.\nVPN guide"
    )


async def test_a_replace_whose_response_was_lost_before_the_share_was_lowered_is_not_confirmed(
    dharness,
):
    """Fails if a replace that landed is reported as failed because the Doc then became
    view-only."""
    h = dharness
    await grant_section(h)
    h.google.fail_after_write("replace")
    replace = h.google.replace_doc_section

    async def replace_then_lower_the_share(*args):
        try:
            return await replace(*args)
        finally:
            h.google.viewer_only.add(DRIVE_SECTION)

    h.google.replace_doc_section = replace_then_lower_the_share
    handle = await start_replace_task(h)
    await wait_state(handle, "awaiting_approval")

    await handle.signal(TaskWorkflow.decision, ApprovalDecision(NONCE, ALICE, True))

    assert await handle.result() == "failed"
    assert len(h.google.doc_replace_calls) == 1
    assert h.slack.updates()[-1]["text"] == "Not confirmed: VPN guide"


async def test_a_republished_heading_refuses_the_replace_with_nothing_written(dharness):
    """Fails if a definition republished with another heading between draft and approval still
    replaces the section, or the refusal does not tell the requester to ask the creator to
    republish."""
    h = dharness
    await grant_section(h)
    handle = await start_replace_task(h)
    await wait_state(handle, "awaiting_approval")
    await republish(
        h.agent_store,
        "it-helper",
        lambda d: d["grants"]["drive"].update(
            sections=[{**section_grant_block(), "heading": "Overview"}]
        ),
    )

    await handle.signal(TaskWorkflow.decision, ApprovalDecision(NONCE, ALICE, True))

    assert await handle.result() == "failed"
    assert h.google.doc_replace_calls == []
    [told] = thread_posts(h, "I couldn't replace the section in 'VPN guide'")
    assert SECTION_SHAPE_CHANGED_TEXT in told["text"]


@pytest.mark.parametrize(
    ("tool_input", "needle"),
    [
        ({"section": DRIVE_SECTION, "text": "   "}, "needs a non-empty 'text'"),
        ({"section": "  ", "text": NEW_TEXT}, "needs a non-empty 'section'"),
        ({"section": "drive-nope-0001", "text": NEW_TEXT}, "not been granted a section"),
        ({"section": DRIVE_SECTION, "text": "x" * 2001}, "the limit is 2000"),
        ({"section": DRIVE_SECTION, "text": "bad\x00char"}, "Google Docs removes"),
        ({"section": DRIVE_SECTION, "text": "private\uf8ffuse"}, "Google Docs removes"),
    ],
    ids=[
        "empty-text",
        "empty-section",
        "unknown-section",
        "text-too-long",
        "control-char",
        "private-use",
    ],
)
async def test_bad_section_input_refuses_the_draft_so_the_model_can_correct(
    dharness, tool_input, needle
):
    """Fails if a draft with an empty text or section, an ungranted section, an over-long
    text, or a character Google Docs strips still posts a card, instead of telling the model
    what to correct."""
    h = dharness
    await grant_section(h)
    h.llm.queue(
        LLMResponse(
            text=None,
            tool_calls=[ToolCall("tu_1", "replace_section", tool_input)],
            stop_reason="tool_use",
        ),
        LLMResponse(text="Let me fix that.", tool_calls=[], stop_reason="end_turn"),
    )

    await start_stored_conversation(h, "Ev1", "update the VPN status section")

    async def model_told():
        return len(h.llm.calls) >= 2 and needle in json.dumps(h.llm.calls[1]["messages"])

    await eventually(model_told, timeout=20)
    assert cards(h) == []
    assert h.google.doc_replace_calls == []


async def test_an_edited_replace_writes_the_edited_text_after_a_fresh_approval(dharness):
    """Fails if a section card cannot be edited, the edit changes the read revision, or the
    section writes the pre-edit text or runs without a fresh approval."""
    h = dharness
    await grant_section(h)
    handle = await start_replace_task(h)
    await wait_state(handle, "awaiting_approval")
    edit_id = ids.edit_event_id(uuid.uuid4().hex)
    await h.acts.content.put_inbound(
        TENANT,
        edit_id,
        {"kind": "edit", "task_id": handle.id, "fields": {"text": "The VPN is degraded."}},
        delivered=True,
    )

    await handle.signal(TaskWorkflow.edit, EditRequest(NONCE, ALICE, {}, edit_id))

    async def redrawn():
        updates = h.slack.updates()
        if updates and "The VPN is degraded." in json.dumps(updates[-1]["blocks"]):
            return updates[-1]
        return None

    card = await eventually(redrawn)
    text = json.dumps(card["blocks"], ensure_ascii=False)
    assert "Edited — review and approve again" in text
    # The edit keeps the same read revision: the before text is unchanged.
    assert "The VPN is down." in text
    actions = next(b for b in card["blocks"] if b["type"] == "actions")
    nonce = json.loads(actions["elements"][0]["value"])["nonce"]
    assert nonce != NONCE

    await handle.signal(TaskWorkflow.decision, ApprovalDecision(nonce, ALICE, True))
    assert await handle.result() == "done"

    paras = h.google.docs[DRIVE_SECTION]["paragraphs"]
    assert paras[1]["text"] == "The VPN is degraded.\n"
    assert paras[0]["text"] == "Status\n"
    assert len(h.google.doc_replace_calls) == 1


async def test_an_edit_keeps_the_read_revision_so_a_moved_doc_still_refuses(dharness):
    """Fails if an edit re-reads the Doc and refreshes the read revision, so a Doc a
    collaborator moved after the edit is written instead of refused: the write must still
    lock to the draft's old revision and refuse with nothing written."""
    h = dharness
    await grant_section(h)
    handle = await start_replace_task(h)
    await wait_state(handle, "awaiting_approval")
    edit_id = ids.edit_event_id(uuid.uuid4().hex)
    await h.acts.content.put_inbound(
        TENANT,
        edit_id,
        {"kind": "edit", "task_id": handle.id, "fields": {"text": "The VPN is degraded."}},
        delivered=True,
    )
    await handle.signal(TaskWorkflow.edit, EditRequest(NONCE, ALICE, {}, edit_id))

    async def redrawn():
        updates = h.slack.updates()
        if updates and "The VPN is degraded." in json.dumps(updates[-1]["blocks"]):
            return updates[-1]
        return None

    card = await eventually(redrawn)
    actions = next(b for b in card["blocks"] if b["type"] == "actions")
    nonce = json.loads(actions["elements"][0]["value"])["nonce"]
    # A collaborator moves the Doc after the edit: the revision the edit kept no longer holds,
    # and the section is not the approved text.
    h.google.set_doc_revision(DRIVE_SECTION, "9")
    h.google.docs[DRIVE_SECTION]["paragraphs"][1]["text"] = "Someone else changed this.\n"

    await handle.signal(TaskWorkflow.decision, ApprovalDecision(nonce, ALICE, True))

    assert await handle.result() == "failed"
    assert h.google.docs[DRIVE_SECTION]["paragraphs"][1]["text"] == "Someone else changed this.\n"
    assert h.google.docs[DRIVE_SECTION]["revision_id"] == "9"
    [told] = thread_posts(h, "I couldn't replace the section in 'VPN guide'")
    assert DOC_MOVED_TEXT in told["text"]


async def test_the_card_shows_the_whole_before_text_spread_over_blocks(dharness):
    """Fails if the card silently cuts a long before text instead of showing it whole, spread
    over section blocks that each fit Slack's 3000-character limit."""
    h = dharness
    await grant_section(h)
    long_text = "word " * 800  # 4000 characters: over one block, under the 5000 draft bound
    h.google.docs[DRIVE_SECTION]["paragraphs"][1]["text"] = long_text + "\n"
    await start_replace_task(h)
    [card] = await eventually(lambda: cards(h))

    texts = [b["text"]["text"] for b in card["blocks"] if b["type"] == "section" and "text" in b]
    new_idx = next(i for i, t in enumerate(texts) if t.startswith("New text\n"))
    before_blocks = texts[1:new_idx]  # texts[0] is the card's head
    assert len(before_blocks) >= 2
    assert all(len(t) <= 3000 for t in before_blocks)
    assert before_blocks[0].startswith("Before\n")
    joined = before_blocks[0][len("Before\n") :] + "".join(before_blocks[1:])
    assert long_text.strip() in joined
    assert joined.endswith("Restart the router.")


async def test_the_card_shows_the_before_and_new_text_exactly_as_typed(dharness):
    """Fails if the card shows either section text as Slack formatting, an emoji or an
    escaped entity, so the requester approves something other than what is written."""
    h = dharness
    await grant_section(h)
    typed_before = ":100: *x* <b> &lt;"
    typed_new = "~y~ `z` :100: <!channel> &amp;"
    h.google.docs[DRIVE_SECTION]["paragraphs"][1]["text"] = typed_before + "\n"
    await start_replace_task(h, typed_new)
    [card] = await eventually(lambda: cards(h))

    texts = [b["text"] for b in card["blocks"] if b["type"] == "section"][1:]
    assert texts == [
        {
            "type": "plain_text",
            "text": f"Before\n{typed_before}\nSteps\nRestart the router.",
            "emoji": False,
        },
        {"type": "plain_text", "text": f"New text\n{typed_new}", "emoji": False},
    ]


def test_a_section_card_of_hidden_characters_stays_within_slacks_limits():
    """Fails if marking hidden characters, which makes the text many times longer, pushes a
    section card past Slack's 50 blocks or 3000 characters, or drops part of either text."""
    tag = "\U000e0041"  # nine characters once marked
    shown = {
        "heading": SECTION_HEADING,
        "before": tag * 5000,  # the most a section may hold
        "text": tag * 2000,  # the most a draft may hold
        "item_title": "VPN guide",
        "item_url": DOC_LINK,
    }
    spec = TaskSpec(ctx(), "replace_section", {}, NONCE, tool="replace_section")

    blocks = approval_card_blocks(spec, "task-1", "IT helper", "", payload=shown)

    texts = [b["text"]["text"] for b in blocks if b["type"] == "section"][1:]
    assert len(blocks) <= 50
    assert all(len(t) <= 3000 for t in texts)
    marked = "[U+E0041]"
    assert "".join(texts) == f"Before\n{marked * 5000}New text\n{marked * 2000}"


def test_the_card_shows_each_horizontal_line_as_a_row_and_each_table_as_a_grid():
    """Fails if the approval card shows a section's horizontal line as a bare --- or its table
    as raw pipe rows, so the requester cannot tell what stays and which cells change."""
    shown = {
        "heading": SECTION_HEADING,
        "before": "Intro.\n---\n| Item | Qty |\n| Pens | 2 |",
        "text": "New intro.\n---\n| Item | Qty |\n| Pens | 5 |",
        "item_title": "VPN guide",
        "item_url": DOC_LINK,
    }
    spec = TaskSpec(ctx(), "replace_section", {}, NONCE, tool="replace_section")

    blocks = approval_card_blocks(spec, "task-1", "IT helper", "", payload=shown)

    texts = [b["text"]["text"] for b in blocks if b["type"] == "section"]
    assert "Before\nIntro.\n———\n│ Item │ Qty │\n│ Pens │ 2 │" in texts
    assert "New text\nNew intro.\n———\n│ Item │ Qty │\n│ Pens │ 5 │" in texts


def add_shaped_section(google) -> None:
    """The VPN guide's Status section with a horizontal line and a table in it."""
    add_section_doc(google)
    paragraphs = google.docs[DRIVE_SECTION]["paragraphs"]
    paragraphs[2:2] = [
        {"text": "\n", "style": "NORMAL_TEXT", "rule": True},
        {"kind": "table", "rows": [["Item", "Qty"], ["Pens", "2"]]},
        {"text": "After the table.\n", "style": "NORMAL_TEXT"},
    ]


SHAPED_VIEW = (
    "The VPN is down.\n---\n| Item | Qty |\n| Pens | 2 |\nAfter the table.\nSteps\n"
    "Restart the router."
)


@pytest.mark.parametrize(
    ("chosen", "section", "expected"),
    [
        (["replace_section"], DRIVE_SECTION, SHAPED_VIEW),
        (["comment_on_file"], DRIVE_SECTION, "This agent isn't set up to replace a section"),
        (["replace_section"], "drive-nope-0001", "not been granted a section"),
        (["suggest_edit"], DRIVE_SECTION, SHAPED_VIEW),
    ],
    ids=["chosen and granted", "replace not chosen", "section not granted", "suggest alone"],
)
async def test_the_section_read_shows_the_view_only_with_the_replace_action_and_the_grant(
    dharness, chosen, section, expected
):
    """Fails if read_section hides the --- lines and pipe-row tables the replace must keep, or
    answers an agent that may not replace sections or a section it was not granted."""
    h = dharness
    record = await republish(
        h.agent_store,
        "it-helper",
        lambda d: (
            d["grants"].setdefault("drive", {}).update(sections=[section_grant_block()]),
            d.update(actions=chosen),
        ),
    )
    add_shaped_section(h.google)
    call = ToolCall("tu_r", "read_section", {"section": section})

    await ActivityEnvironment().run(h.acts.run_read_tool, ctx(record.version), CONV, call, 1)

    text, is_error = (await h.tool_outputs.get_many(TENANT, CONV, ["tu_r"]))["tu_r"]
    assert is_error == (expected != SHAPED_VIEW)
    assert expected in text


@pytest.mark.parametrize(
    ("bad_text", "problem"),
    [
        (
            "New intro.\n| Item | Qty |\n| Pens | 5 |\nEnd.",
            "Keep the 1 horizontal line in 'Status'",
        ),
        (
            "New intro.\n---\n| Item | Qty |\n| Pens | 5 |\n| Ink | 1 |\nEnd.",
            "Keep the table in 'Status' at 2 rows and 2 columns",
        ),
    ],
    ids=["line dropped", "table row added"],
)
async def test_a_draft_that_breaks_the_sections_lines_or_tables_is_refused_before_any_card(
    dharness, bad_text, problem
):
    """Fails if a replacement dropping a line or reshaping a table posts a card (to fail only
    at approval) instead of telling the model in plain words, or the corrected draft gets none."""
    h = dharness
    await republish(
        h.agent_store,
        "it-helper",
        lambda d: d["grants"].setdefault("drive", {}).update(sections=[section_grant_block()]),
    )
    add_shaped_section(h.google)
    good = "New intro.\n---\n| Item | Qty |\n| Pens | 5 |\nEnd."
    h.llm.queue(
        LLMResponse(
            text=None,
            tool_calls=[
                ToolCall("tu_1", "replace_section", {"section": DRIVE_SECTION, "text": bad_text})
            ],
            stop_reason="tool_use",
        ),
        LLMResponse(
            text=None,
            tool_calls=[
                ToolCall("tu_2", "replace_section", {"section": DRIVE_SECTION, "text": good})
            ],
            stop_reason="tool_use",
        ),
        LLMResponse(text="Drafted.", tool_calls=[], stop_reason="end_turn"),
    )

    await start_stored_conversation(h, "Ev1", "update the VPN status section")

    await eventually(lambda: cards(h), timeout=20)
    assert problem in json.dumps(h.llm.calls[1]["messages"])
    assert len(cards(h)) == 1
    assert h.google.doc_replace_calls == []


# --- a suggested edit (D-54) -------------------------------------------------------------


async def test_an_approved_suggestion_leaves_the_text_and_stores_one_pending_suggestion(dharness):
    """Fails if an approved suggested edit changes the Doc's text, makes no suggestion or more
    than one, loses the suggestion ID from the task's result, or tells the thread the section
    was replaced instead of suggested with the Doc link."""
    h = dharness
    await republish(h.agent_store, "it-helper", lambda d: d.update(actions=["suggest_edit"]))
    await grant_section(h)
    reader = DriveReader(h.google, "agent@x.iam.gserviceaccount.com")
    plain_before = [p.text for p in (await reader.read_doc(DRIVE_SECTION)).paragraphs]
    handle = await start_replace_task(h, tool="suggest_edit")
    await wait_state(handle, "awaiting_approval")

    await handle.signal(TaskWorkflow.decision, ApprovalDecision(NONCE, ALICE, True))

    assert await handle.result() == "done"
    live = await reader.read_doc(DRIVE_SECTION, suggestions=True)
    [pending] = live.insertions
    assert pending.text == NEW_TEXT + "\n"
    assert [p.text for p in live.paragraphs] == plain_before
    assert len(h.google.doc_suggest_calls) == 1 and h.google.doc_replace_calls == []
    [told] = thread_posts(h, "Suggested an edit")
    assert told["text"] == (
        f"Suggested an edit to a section of VPN guide. Its owner accepts or rejects it in the Doc ({DOC_LINK})."
    )
    [_, write] = [e for e in h.audit.events if e.task_id == handle.id]
    assert (write.kind, write.tool, write.outcome) == ("write", "suggest_edit", "ok")
    assert write.output_sha256 == canonical_sha256(
        {"page_id": DRIVE_SECTION, "suggestion_id": pending.ids[0]}
    )


@pytest.mark.parametrize("policy", [NO_APPROVAL, None], ids=["policy-none", "default"])
async def test_a_suggestion_runs_without_a_card_only_when_the_admin_turned_approval_off(
    dharness, policy
):
    """Fails if policy none still shows a card, or the default policy skips it."""
    h = dharness
    await republish(h.agent_store, "it-helper", lambda d: d.update(actions=["suggest_edit"]))
    await grant_section(h)
    if policy is not None:
        await h.acts.policies.set(TENANT, "suggest_edit", policy)
    handle = await start_replace_task(h, tool="suggest_edit")

    if policy is None:
        await wait_state(handle, "awaiting_approval")
        assert len(cards(h)) == 1
        assert h.google.doc_suggest_calls == []
        return
    assert await handle.result() == "done"
    assert cards(h) == []
    assert len(h.google.doc_suggest_calls) == 1
    [told] = thread_posts(h, "without an approval card")
    assert told["text"] == (
        "Suggested an edit to a section of VPN guide without an approval card, as your admin "
        f"set. Its owner accepts or rejects it in the Doc ({DOC_LINK})."
    )
    [write] = [e for e in h.audit.events if e.task_id == handle.id]
    assert (write.kind, write.tool, write.outcome, write.approver_user_id) == (
        "write",
        "suggest_edit",
        "policy",
        None,
    )


NO_CARD_DOC = f"({DOC_LINK})"
NO_CARD_DONE = (
    "Suggested an edit to a section of VPN guide without an approval card, as your admin "
    f"set. Its owner accepts or rejects it in the Doc {NO_CARD_DOC}."
)


@pytest.mark.parametrize(
    ("case", "state", "line", "suggestions"),
    [
        ("agent off", "cancelled", "IT helper is turned off by an admin. Nothing was changed.", 0),
        (
            "doc moved",
            "failed",
            (
                "I couldn't suggest an edit in 'VPN guide': The document changed after the "
                "suggestion was drafted. Ask again to draft it from the current text."
            ),
            0,
        ),
        ("response lost", "done", NO_CARD_DONE, 1),
        (
            "accepted meanwhile",
            "done",
            f"The section of VPN guide already reads as approved, so nothing is left to suggest {NO_CARD_DOC}.",
            0,
        ),
        ("attempt overlaps", "done", NO_CARD_DONE, 1),
    ],
    ids=["agent-off", "doc-moved", "response-lost", "accepted-meanwhile", "attempt-overlaps"],
)
async def test_a_suggestion_with_no_card_ends_as_its_write_does(
    dharness, case, state, line, suggestions
):
    """Fails if a no-card suggestion writes after a stop, doubles one or misreports it."""
    h = dharness
    await republish(h.agent_store, "it-helper", lambda d: d.update(actions=["suggest_edit"]))
    await grant_section(h)
    await h.acts.policies.set(TENANT, "suggest_edit", NO_APPROVAL)
    if case in ("agent off", "doc moved"):
        # The change lands while the task reads the policy: after the turn's check and the
        # draft's read, before the write.
        read_policy = h.acts.policies.get

        async def get_then_change(tenant_id, tool):
            policy = await read_policy(tenant_id, tool)
            if case == "agent off":
                await h.switches.switch_off(
                    TENANT, AGENT, "it-helper", "U_ADMIN", datetime.now(UTC)
                )
            else:
                h.google.set_doc_revision(DRIVE_SECTION, "9")
                h.google.docs[DRIVE_SECTION]["paragraphs"][1]["text"] = "Someone else's text.\n"
            return policy

        h.acts.policies.get = get_then_change
    if case == "response lost":
        h.google.fail_after_write("suggest")
    if case == "accepted meanwhile":
        h.google.fail_after_write("suggest")
        first = h.google.suggest_doc_section

        async def suggest_then_accept(*args):
            try:
                return await first(*args)
            finally:
                h.google.accept_suggestions(DRIVE_SECTION)

        h.google.suggest_doc_section = suggest_then_accept
    hang = h.google.hang_after_write("suggest") if case == "attempt overlaps" else None

    handle = await start_replace_task(h, tool="suggest_edit")
    if hang is not None:
        await hang.reached.wait()
        hang.release()

    assert await handle.result() == state
    assert cards(h) == []
    # Settle point: the task has ended, so its one thread line is posted.
    [told] = [p for p in h.slack.posts() if p["thread_ts"]]
    assert told["text"] == line
    live = await DriveReader(h.google, "agent@x.iam.gserviceaccount.com").read_doc(
        DRIVE_SECTION, suggestions=True
    )
    assert len(live.insertions) == suggestions


async def test_a_suggest_edit_call_drafts_a_suggestion_card_and_tells_the_model_nothing_is_suggested(
    dharness,
):
    """Fails if a suggested edit's card says it replaces the section or that something is
    written, or the model is not told nothing is suggested until the requester clicks Submit."""
    h = dharness
    await republish(h.agent_store, "it-helper", lambda d: d.update(actions=["suggest_edit"]))
    await grant_section(h)
    h.llm.queue(
        LLMResponse(
            text=None,
            tool_calls=[
                ToolCall("tu_1", "suggest_edit", {"section": DRIVE_SECTION, "text": NEW_TEXT})
            ],
            stop_reason="tool_use",
        ),
        LLMResponse(text="Drafted.", tool_calls=[], stop_reason="end_turn"),
    )
    await start_stored_conversation(h, "Ev1", "suggest a VPN status edit")
    [card] = await eventually(lambda: cards(h))

    text = json.dumps(card["blocks"], ensure_ascii=False)
    assert (
        f"wants to suggest an edit to the section *{SECTION_HEADING}* in *<{DOC_LINK}|VPN guide>*"
        in text
    )
    assert "Before\\n" in text and "The VPN is down." in text and NEW_TEXT in text
    assert "Nothing is suggested until you click Submit." in text
    told_model = json.dumps(h.llm.calls[1]["messages"])
    assert "Drafted a suggested edit and sent" in told_model


VIEW_ONLY = (
    "The agent can only view this document. Ask its owner to share it with {} as Commenter or "
    "Editor."
)


async def test_a_viewer_is_told_to_share_the_doc_and_the_turn_still_answers(dharness):
    """Fails if a suggested edit to a Doc the agent can only view fails the turn, posts a card,
    or does not tell the model whom to share the Doc with."""
    h = dharness
    await republish(h.agent_store, "it-helper", lambda d: d.update(actions=["suggest_edit"]))
    await grant_section(h)
    h.google.viewer_only.add(DRIVE_SECTION)
    h.llm.queue(
        LLMResponse(
            text=None,
            tool_calls=[
                ToolCall("tu_1", "suggest_edit", {"section": DRIVE_SECTION, "text": NEW_TEXT})
            ],
            stop_reason="tool_use",
        ),
        LLMResponse(text="Ask the owner.", tool_calls=[], stop_reason="end_turn"),
    )

    await start_stored_conversation(h, "Ev1", "suggest a VPN status edit")
    await eventually(lambda: h.slack.updates(), timeout=20)

    [result] = h.llm.calls[1]["messages"][-1]["content"]
    assert result["content"] == VIEW_ONLY.format(drive_account_email(h.google))
    assert result["is_error"] is True
    assert h.slack.updates()[-1]["text"] == "Ask the owner."
    assert cards(h) == []


@pytest.mark.parametrize(
    ("tool", "line"),
    [
        ("suggest_edit", "I can't suggest an edit there. " + VIEW_ONLY),
        (
            "replace_section",
            (
                "I can't change it. The agent can only view this document. Ask its owner to share "
                "it with {} as Editor (Commenter for suggestions only)."
            ),
        ),
    ],
)
async def test_a_task_on_a_doc_it_can_only_view_posts_how_to_share_it(dharness, tool, line):
    """Fails if a task whose Doc became view-only says the Doc was not found, or posts a
    card."""
    h = dharness
    await grant_section(h)
    handle = await start_replace_task(h, tool=tool, view_only=True)

    assert await handle.result() == "failed"
    [told] = [p for p in h.slack.posts() if p["thread_ts"]]
    assert told["text"] == line.format(drive_account_email(h.google))
    assert cards(h) == []


# The section as the fake serves it: "Status", 7 units, then "The VPN is down.\n" at [7, 24).
INSERT_PENDING = [DocEdit(7, "Extra.\n", 0, 0)]
DELETE_PENDING = [DocEdit(0, "", 7, 24)]
SECTION_TEXT = "The VPN is down.\nSteps\nRestart the router."


@pytest.mark.parametrize(
    ("tool", "text", "pending", "problem"),
    [
        ("suggest_edit", SECTION_TEXT, None, "The section already reads that, so there is nothing"),
        (
            "suggest_edit",
            NEW_TEXT,
            INSERT_PENDING,
            "already has a suggestion waiting for its owner",
        ),
        ("replace_section", NEW_TEXT, DELETE_PENDING, "already has a suggestion waiting"),
    ],
    ids=["suggestion equal to the section", "suggest over an insertion", "replace over a deletion"],
)
async def test_a_draft_that_changes_nothing_or_meets_a_pending_suggestion_is_refused_before_any_card(
    dharness, tool, text, pending, problem
):
    """Fails if a draft equal to the section, or one over a section holding a pending
    suggestion (suggest or replace), posts a card instead of telling the model in plain words."""
    h = dharness
    await republish(
        h.agent_store, "it-helper", lambda d: d.update(actions=["suggest_edit", "replace_section"])
    )
    await grant_section(h)
    if pending:
        read = await h.google.read_doc("agent@x.iam.gserviceaccount.com", DRIVE_SECTION)
        await h.google.suggest_doc_section(
            "agent@x.iam.gserviceaccount.com", DRIVE_SECTION, read.revision_id, pending
        )
    h.llm.queue(
        LLMResponse(
            text=None,
            tool_calls=[ToolCall("tu_1", tool, {"section": DRIVE_SECTION, "text": text})],
            stop_reason="tool_use",
        ),
        LLMResponse(text="Cannot.", tool_calls=[], stop_reason="end_turn"),
    )

    await start_stored_conversation(h, "Ev1", "update the VPN status section")

    await eventually(lambda: [u for u in h.slack.updates() if "Cannot." in u["text"]], timeout=20)
    assert problem in json.dumps(h.llm.calls[1]["messages"])
    assert cards(h) == []
