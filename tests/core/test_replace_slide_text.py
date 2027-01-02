"""A change to one text on a slide of a Google Slides deck: what a draft is refused for, the
card, the write that happens once, and the read beside it."""

import asyncio
import json
import uuid

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos.config import TASK_QUEUE
from agentos.connectors.drive import SLIDE_CHANGED_TEXT
from agentos.connectors.google_iam import GoogleError
from agentos.models import (
    ApprovalDecision,
    EditRequest,
    LLMResponse,
    TaskSpec,
    ToolCall,
    ToolCallRef,
    TurnContext,
)
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, TENANT, eventually
from tests.helpers.agents import republish
from tests.helpers.conversation import CHANNEL, THREAD, start_stored_conversation
from tests.helpers.drive import (
    DRIVE_DOC,
    DRIVE_FOLDER,
    DRIVE_SHARED,
    DRIVE_TEMPLATE,
    TEMPLATE_DRIVE,
    add_shared_drive_tree,
    add_template_tree,
    drive_account_email,
    template_grant_block,
)

CONV = ids.conversation_id(TENANT, CHANNEL, THREAD)
TOOL = "replace_slide_text"
DECK = "drive-plan-0001"
DECK_LINK = f"https://drive.google.com/file/d/{DECK}"
SLIDES = [
    {"title": "Launch plan\n"},
    {
        "date": "We launch on 1 May.\nBooks are open.\n",
        "page": "\ufffc of 9\n",
        "table/0/0": "Owner: Sam\n",
        "table/0/1": "Backup: Sam\n",
    },
]


async def publish(h, drive: dict | None = None, actions=(TOOL,)) -> TurnContext:
    """it-helper with the action, granted ``drive`` (the folder holding the deck)."""
    folder = {"folders": [{"id": DRIVE_FOLDER, "name": "Team folder"}]}
    record = await republish(
        h.agent_store,
        "it-helper",
        lambda d: (d["grants"].update(drive=drive or folder), d.update(actions=list(actions))),
    )
    return TurnContext(TENANT, "it-helper", record.version, ALICE, CHANNEL, THREAD, "channel")


def serve(h, parent: str = DRIVE_FOLDER) -> None:
    h.google.add_drive_deck(DECK, "Plan", SLIDES, parent)


def change(old: str = "1 May", new: str = "8 May", slide: int = 2, file: str = DECK) -> dict:
    return {"file": file, "slide": slide, "old_text": old, "new_text": new}


async def draft(h, ctx: TurnContext, tool_input: dict):
    """What the model's call drafts: the outcome, and the task's spec."""
    task_id = ids.task_id(TENANT, str(uuid.uuid4()))
    call_id = f"tu_{uuid.uuid4().hex[:8]}"
    call = ToolCall(call_id, TOOL, tool_input)
    h.llm.queue(LLMResponse(text=None, tool_calls=[call], stop_reason="tool_use"))
    await ActivityEnvironment().run(h.acts.call_model, ctx, CONV, call_id)
    outcome = await ActivityEnvironment().run(
        h.acts.draft_task, ctx, CONV, ToolCallRef(call_id, TOOL, TOOL), task_id
    )
    spec = TaskSpec(ctx, TOOL, {}, "nonce-1", tool=TOOL, draft_ref=task_id, revision=1)
    return outcome, spec


async def drafted(h, tool_input: dict | None = None) -> TaskSpec:
    ctx = await publish(h)
    serve(h)
    outcome, spec = await draft(h, ctx, tool_input or change())
    assert not outcome.error
    return spec


async def write(h, spec: TaskSpec) -> str:
    return await ActivityEnvironment().run(h.acts.replace_doc_section, spec, spec.draft_ref)


def date_box(h) -> str:
    return h.google.slide_texts(DECK)[1]["date"]


CHANGED = "We launch on 8 May.\nBooks are open.\n"


@pytest.mark.parametrize(
    ("tool_input", "said"),
    [
        (change("Sam", "Ada"), "is on slide 2 2 times"),
        (change("2 May"), "doesn't have that text"),
        (change("1 may"), "doesn't have that text"),
        (change("Launch plan"), "doesn't have that text"),
        (change("1 May", slide=3), "has no slide 3; it has 2"),
        (change("1 May", slide=0), "has no slide 0"),
        (change("May.\nBooks"), "without a line break"),
        (change("\ufffc of"), "Google fills in"),
        (change(""), "Give the text to change"),
        (change(new=" "), "can't be empty"),
        (change(new="1 May"), "the same as the old text"),
        (change(new="8\x00May"), "a character Google Slides removes"),
        (change(new="8 \ue000May"), "a character Google Slides removes"),
        (change(new="8 \u202eMay"), "does not show"),
        (change(new="x" * 2001), "at most 2000 characters"),
        (change(file=DRIVE_DOC), "not a Google Slides deck"),
    ],
)
async def test_a_change_that_cannot_be_made_is_refused_in_plain_words_before_a_card(
    dharness, tool_input, said
):
    """Fails if a text that is not on the slide exactly once, or a new text Google would not
    write as it is, gets a card, or the model is not told what is wrong."""
    h = dharness
    ctx = await publish(h)
    serve(h)

    outcome, _ = await draft(h, ctx, tool_input)

    assert said in outcome.error


@pytest.mark.parametrize(
    ("drive", "parent", "file", "allowed"),
    [
        ({"files": [{"id": DECK, "name": "Plan"}]}, DRIVE_FOLDER, "Plan", True),
        (None, DRIVE_FOLDER, f"https://docs.google.com/presentation/d/{DECK}/edit#slide=1", True),
        ({"shared_drives": [{"id": DRIVE_SHARED, "name": "Team"}]}, DRIVE_SHARED, DECK, True),
        ({"files": [{"id": DRIVE_DOC, "name": "Guide"}]}, DRIVE_FOLDER, DECK, False),
        (
            {
                "templates": [template_grant_block(deck=True)],
                "shared_drives": [{"id": TEMPLATE_DRIVE, "name": "HR"}],
            },
            DRIVE_FOLDER,
            DRIVE_TEMPLATE,
            False,
        ),
    ],
    ids=["file by its name", "folder, by link", "shared drive", "not granted", "a template"],
)
async def test_a_deck_can_be_changed_only_through_a_grant_that_reads_it(
    dharness, drive, parent, file, allowed
):
    """Fails if a deck the agent reads cannot be changed, or one it was not granted, or a
    template, can."""
    h = dharness
    ctx = await publish(h, drive)
    add_shared_drive_tree(h.google)
    add_template_tree(h.google, deck=True)
    h.google.add_drive_deck(DRIVE_TEMPLATE, "Offer", SLIDES, TEMPLATE_DRIVE)
    serve(h, parent)

    outcome, _ = await draft(h, ctx, change(file=file))

    assert (not outcome.error) is allowed


async def awaiting_approval(handle) -> None:
    async def check():
        return await handle.query(TaskWorkflow.state) == "awaiting_approval"

    await eventually(check, timeout=20)


async def approve_and_wait(handle, nonce: str) -> str:
    await awaiting_approval(handle)
    await handle.signal(TaskWorkflow.decision, ApprovalDecision(nonce, ALICE, True))
    return await handle.result()


def card_nonce(blocks) -> tuple[str, str]:
    actions = next(b for b in blocks if b["type"] == "actions")
    value = json.loads(actions["elements"][0]["value"])
    return value["task_id"], value["nonce"]


async def test_the_card_shows_old_and_new_and_approval_changes_the_slide(dharness):
    """Fails if the card does not name the deck and slide with both texts as they are, the model
    is told it is done, or approval changes another text or does not say so with the link."""
    h = dharness
    await publish(h)
    serve(h)
    call = ToolCall("tu_1", TOOL, change(new="~8 May~ :100:"))
    h.llm.queue(
        LLMResponse(text=None, tool_calls=[call], stop_reason="tool_use"),
        LLMResponse(text="Drafted.", tool_calls=[], stop_reason="end_turn"),
    )
    await start_stored_conversation(h, "Ev1", "move the launch")
    [card] = await eventually(lambda: [p for p in h.slack.posts() if p["blocks"]], timeout=20)

    texts = [b["text"]["text"] for b in card["blocks"] if b["type"] == "section"]
    assert texts == [
        f"*IT helper* wants to change text on slide 2 of *<{DECK_LINK}|Plan>*.",
        "Old text\n1 May",
        "New text\n~8 May~ :100:",
    ]
    await eventually(lambda: len(h.llm.calls) == 2, timeout=20)
    assert "changed until" in json.dumps(h.llm.calls[1]["messages"])
    assert h.google.slide_texts(DECK) == SLIDES

    task_id, nonce = card_nonce(card["blocks"])
    assert await approve_and_wait(h.client.get_workflow_handle(task_id), nonce) == "done"

    new = "We launch on ~8 May~ :100:.\nBooks are open.\n"
    assert h.google.slide_texts(DECK) == [SLIDES[0], {**SLIDES[1], "date": new}]
    said = [p["text"] for p in h.slack.posts() if "Changed the text" in p["text"]]
    assert said == [f"Changed the text on a slide of Plan ({DECK_LINK})."]
    [done] = [e for e in h.audit.events if e.task_id == task_id and e.kind == "write"]
    assert (done.tool, done.outcome) == (TOOL, "ok")


async def test_an_edited_new_text_is_checked_and_written_after_a_fresh_approval(dharness):
    """Fails if an edit Google would not write as it is replaces the draft, or the Edit form's
    new text is not what the redrawn card shows and the approval writes, spaces included."""
    h = dharness
    spec = await drafted(h)
    handle = await h.client.start_workflow(
        TaskWorkflow.run, spec, id=spec.draft_ref, task_queue=TASK_QUEUE
    )
    await awaiting_approval(handle)

    async def edit(text: str) -> EditRequest:
        edit_id = ids.edit_event_id(uuid.uuid4().hex)
        kept = {"kind": "edit", "task_id": handle.id, "fields": {"text": text}}
        await h.acts.content.put_inbound(TENANT, edit_id, kept, delivered=True)
        return EditRequest("nonce-1", ALICE, {}, edit_id)

    await handle.signal(TaskWorkflow.edit, await edit("8\x00 May"))
    good = await edit("9 June ")

    async def redrawn():
        # Sent again until the refused edit is through: it can be drawn only on the same nonce.
        await handle.signal(TaskWorkflow.edit, good)
        return [u for u in h.slack.updates() if "9 June" in json.dumps(u["blocks"])]

    [card, *_] = await eventually(redrawn)
    assert await approve_and_wait(handle, card_nonce(card["blocks"])[1]) == "done"

    assert date_box(h) == "We launch on 9 June .\nBooks are open.\n"


def edited(slide: int, element: str, text: str):
    return lambda h: h.google.edit_slide(DECK, slide, element, text)


def moved_out(h) -> None:
    h.google.add_drive_folder("elsewhere-0001", "Elsewhere")
    h.google.move_drive_child(DRIVE_FOLDER, "elsewhere-0001", DECK)


@pytest.mark.parametrize(
    ("since", "written"),
    [
        (edited(1, "title", "Launch plan, 1 May\n"), True),
        (edited(2, "table/0/0", "Owner: Ada\n"), True),
        (edited(2, "table/0/0", "Owner: Sam, from 1 May\n"), False),
        (edited(2, "date", "We launch on 1 May, maybe.\nBooks are open.\n"), False),
        (lambda h: h.google.decks[DECK]["slides"][1].pop("date"), False),
        (moved_out, False),
    ],
    ids=[
        "another slide changed",
        "another box changed",
        "the old words came to another box",
        "the box changed",
        "the box is gone",
        "moved out of the granted folder",
    ],
)
async def test_an_approved_change_is_written_only_where_it_was_approved(dharness, since, written):
    """Fails if a change is refused because of an edit it does not touch, or is written after
    its text changed, or its old words are there twice, or the agent lost the deck."""
    h = dharness
    spec = await drafted(h)
    since(h)
    before = h.google.slide_texts(DECK)

    if written:
        await write(h, spec)
        assert h.google.slide_texts(DECK) == [before[0], {**before[1], "date": CHANGED}]
        return
    with pytest.raises(ApplicationError) as refused:
        await write(h, spec)

    assert refused.value.non_retryable
    assert (SLIDE_CHANGED_TEXT in str(refused.value)) is (since is not moved_out)
    assert h.google.slide_texts(DECK) == before
    assert h.google.deck_write_calls == []


@pytest.mark.parametrize(
    ("element", "text", "written"),
    [
        ("table/0/0", "Owner: Ada\n", True),
        ("table/0/0", "Owner: Sam, from 1 May\n", False),
    ],
    ids=["elsewhere", "the old words came to another box"],
)
async def test_an_edit_between_the_read_and_the_write_is_read_and_decided_again(
    dharness, element, text, written
):
    """Fails if somebody's edit at that moment is overwritten by a decision made before it, or
    one that does not matter ends the task."""
    h = dharness
    spec = await drafted(h)
    h.google.before_deck_write(lambda: h.google.edit_slide(DECK, 2, element, text))

    if written:
        await write(h, spec)
    else:
        with pytest.raises(ApplicationError, match="changed since you approved"):
            await write(h, spec)

    assert h.google.slide_texts(DECK)[1][element] == text
    assert date_box(h) == (CHANGED if written else SLIDES[1]["date"])


async def test_a_deck_edited_at_every_try_gets_nothing(dharness):
    """Fails if a deck somebody edits all the time is tried without end, or written anyway."""
    h = dharness
    spec = await drafted(h)
    for n in range(20):
        h.google.before_deck_write(
            lambda n=n: h.google.edit_slide(DECK, 1, "title", f"Launch plan {n}\n")
        )

    with pytest.raises(ApplicationError, match="nothing was changed"):
        await write(h, spec)

    assert date_box(h) == SLIDES[1]["date"]
    assert len(h.google.deck_write_calls) < 10


@pytest.mark.parametrize(
    ("then", "new_text"),
    [("untouched", "31 May"), ("edited", "8 May")],
    ids=["untouched", "edited"],
)
async def test_a_change_whose_answer_was_lost_is_found_or_said_to_be_unsure(
    dharness, then, new_text
):
    """Fails if the retry after a lost answer writes again, or reports that nothing was changed
    when somebody edited the text after our change."""
    h = dharness
    # "31 May" has the old text in it, so a second replacement would show.
    spec = await drafted(h, change("1 May", new_text))
    h.google.fail_after_write("slide")
    with pytest.raises(GoogleError):
        await write(h, spec)

    if then == "untouched":
        assert await write(h, spec) == DECK
        assert date_box(h) == "We launch on 31 May.\nBooks are open.\n"
    else:
        h.google.edit_slide(DECK, 2, "date", "We launch in May.\n")
        with pytest.raises(ApplicationError) as unsure:
            await write(h, spec)
        assert not unsure.value.non_retryable
        assert date_box(h) == "We launch in May.\n"

    assert len(h.google.deck_write_calls) == 1


async def test_a_task_that_cannot_tell_whether_it_wrote_says_so(dharness):
    """Fails if a change edited after its lost answer ends as failed with nothing changed,
    instead of asking the person to look."""
    h = dharness
    spec = await drafted(h)
    h.google.fail_after_write("slide")
    handle = await h.client.start_workflow(
        TaskWorkflow.run, spec, id=spec.draft_ref, task_queue=TASK_QUEUE
    )
    await awaiting_approval(handle)
    hang = h.google.hang_after_write("slide")

    await handle.signal(TaskWorkflow.decision, ApprovalDecision("nonce-1", ALICE, True))
    await hang.reached.wait()
    h.google.edit_slide(DECK, 2, "date", "We launch in May.\n")
    hang.release()

    assert await handle.result() == "failed"
    said = [p["text"] for p in h.slack.posts() if "couldn't" in p["text"]]
    assert said == [f"I couldn't confirm whether the slide was changed; please check {DECK_LINK}"]


async def test_a_second_attempt_beside_a_running_one_changes_nothing(dharness):
    """Fails if an attempt starting while another is mid-write changes the slide again."""
    h = dharness
    # The new text has the old one in it, so a second replacement would show.
    spec = await drafted(h, change("1 May", "31 May"))
    hang = h.google.hang_after_write("slide")
    first = asyncio.create_task(write(h, spec))
    await hang.reached.wait()

    with pytest.raises(ApplicationError) as busy:
        await write(h, spec)
    hang.release()

    assert busy.value.type == "WriteInProgress"
    assert await write(h, spec) == await first
    assert date_box(h) == "We launch on 31 May.\nBooks are open.\n"


async def test_a_view_only_deck_names_the_role_to_ask_for(dharness):
    """Fails if a deck the agent can only view does not say whom to share it with, as what."""
    h = dharness
    ctx = await publish(h)
    serve(h)
    h.google.viewer_only.add(DECK)

    outcome, _ = await draft(h, ctx, change())

    assert outcome.error == (
        "The agent can only view this deck. Ask its owner to share it with "
        f"{drive_account_email(h.google)} as Editor."
    )


@pytest.mark.parametrize(
    ("actions", "tool_input", "shown", "hidden"),
    [
        ([TOOL], {"file": DECK}, ["Slide 1\n- Launch plan", "Slide 2", "- Owner: Sam"], "no-such"),
        ([TOOL], {"file": DECK, "from_slide": 2}, ["Slide 2", "2 slides"], "Launch plan"),
        ([TOOL], {"file": "drive-nope-0001"}, ["couldn't find"], "Launch"),
        (["suggest_doc_edit"], {"file": DECK}, ["This agent isn't set up to"], "Launch"),
    ],
    ids=["whole", "from a slide", "not granted", "not chosen"],
)
async def test_the_deck_read_shows_the_live_text_by_slide(
    dharness, actions, tool_input, shown, hidden
):
    """Fails if read_slides misses a slide's text or its number, or answers for a deck or an
    agent it must not."""
    h = dharness
    ctx = await publish(h, actions=actions)
    serve(h)
    call = ToolCall("tu_r", "read_slides", tool_input)

    await ActivityEnvironment().run(h.acts.run_read_tool, ctx, CONV, call, 1)

    text, _ = (await h.tool_outputs.get_many(TENANT, CONV, ["tu_r"]))["tu_r"]
    assert [needle for needle in shown if needle not in text] == []
    assert hidden not in text


@pytest.mark.parametrize(
    ("actions", "offered"),
    [([TOOL], {TOOL, "read_slides"}), (["suggest_doc_edit"], set())],
    ids=["chosen", "not chosen"],
)
async def test_reading_slides_is_offered_only_beside_changing_them(dharness, actions, offered):
    """Fails if an agent that may not change slides is offered the read, or one that may is not."""
    h = dharness
    ctx = await publish(h, actions=actions)
    h.llm.queue(LLMResponse(text="Hi", tool_calls=[], stop_reason="end_turn"))

    await ActivityEnvironment().run(h.acts.call_llm, ctx, CONV)

    assert {t["name"] for t in h.llm.calls[0]["tools"]} & {TOOL, "read_slides"} == offered
