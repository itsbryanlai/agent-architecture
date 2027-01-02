"""An agent changes something in a system the tenant connected itself: one approval, at most one
request, and a true sentence about how it ended."""

from __future__ import annotations

import asyncio
import base64
import json
import re
from datetime import timedelta

import pytest
from temporalio.exceptions import ApplicationError

from agentos import ids
from agentos.connector_health import InMemoryConnectorHealthStore
from agentos.custom_writes import StillSending
from agentos.models import ApproverDecision, EditRequest, LLMResponse, ToolCall
from agentos.switches import AGENT, CONNECTOR, WRITES
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, TENANT, eventually
from tests.helpers.agents import republish
from tests.helpers.calendar import card_ref, card_text, cards
from tests.helpers.console_harness import ROOT
from tests.helpers.conversation import start_stored_conversation
from tests.helpers.custom_writes import ADD, ASKED, CONV, SEARCH, Writer, writer
from tests.helpers.mcp_server import McpServer, cut_off, json_reply, loop_clock, reply, silent
from tests.helpers.sign_in_site import SignInSite

ANSWER = "Saved as <!here> *n-7*"
CANT_TELL = (
    "I can't tell whether 'Add a note' was done: I got no clear answer from Notes. "
    "Please check in Notes. I won't send it again."
)
TURNED_DOWN = "Notes turned the request down, so 'Add a note' was not done."


def says(text: str, **more) -> dict:
    return {"content": [{"type": "text", "text": text}], **more}


async def test_an_approved_change_is_sent_as_approved_and_answered_in_the_thread(harness):
    """Fails if what is sent differs from what the card showed, a second click sends it again,
    or the system's answer isn't shown as its own plain words."""
    async with writer(harness, McpServer(result=says(ANSWER))) as w:
        handle, nonce = await w.drafted()
        await w.approve(handle, nonce)
        await w.approve(handle, nonce)

        assert await handle.result() == "done"
        assert [(name, json.dumps(given)) for name, given in w.site.carried_out] == [
            ("add_note", json.dumps(ASKED))
        ]
        [said] = w.thread()
        assert said["text"] == "'Add a note' was sent to Notes, and it reported no error."
        assert said["blocks"][1]["text"] == {"type": "plain_text", "text": ANSWER, "emoji": False}
        assert said["blocks"][2]["elements"][0]["text"] == (
            "The text above came from Notes. I didn't write or check it."
        )
        assert harness.slack.updates()[-1]["text"] == "Sent: Add a note (Notes)"
        assert await w.outcomes() == [("approval", "ok"), ("write", "ok")]


async def test_the_card_says_what_where_and_that_it_is_final(harness):
    """Fails if the card leaves out the system, its host, the tool, an argument or that the
    change is final, offers to edit it, or gives way to what the server says of its tool."""
    async with writer(harness, McpServer()) as w:
        await w.ask()
        [card] = await eventually(lambda: cards(harness))

        assert card_text(card["blocks"]) == (
            "IT helper wants to change something in Notes.\n"
            "System: Notes (tools.example.com)\n"
            "Action: Add a note\n"
            'Its name there: "add_note"\n'
            '1. text\n"Rent for <!channel>"\n'
            "2. amount\n1.5\n"
            '3. tags\n["b", "a"]\n'
            "This can't be undone from here. It is sent once, exactly as shown, and never again.\n"
            "Will run as the IT helper agent. Nothing is sent until you click Submit."
        )
        assert [e["text"]["text"] for e in card["blocks"][-1]["elements"]] == ["Submit", "Cancel"]
        assert w.told().startswith("Drafted the change and sent")
        assert w.calls() == 0


@pytest.mark.parametrize(
    ("given", "shown"),
    [
        ({"text": 'x"\n2. amount\n5'}, ['1. text\n"x\\"\\n2. amount\\n5"']),
        ({"text": "<!channel> *2. amount* :tada:"}, ['1. text\n"<!channel> *2. amount* :tada:"']),
        ({"tags": ["x", {"2. amount": 5}]}, ['1. tags\n["x", {"2. amount": 5}]']),
        (
            {"text": "x" * 1999 + "2. amount: 5"},
            [
                '1. text (part 1 of 2)\n"' + "x" * 1999,
                '1. text (part 2 of 2)\n2. amount: 5"',
            ],
        ),
        ({}, ["It is sent without any details."]),
    ],
    ids=["line breaks", "markup", "nested", "over two blocks", "nothing"],
)
async def test_a_value_cannot_draw_another_argument(harness, given, shown):
    """Fails if a value can start a block or a line of the card that reads as an argument of its
    own, or is read as Slack markup."""
    async with writer(harness, McpServer()) as w:
        await w.ask(given)
        [card] = await eventually(lambda: cards(harness))

        body = card["blocks"][1:-3]
        assert [block["text"]["text"] for block in body] == shown
        assert {block["text"]["type"] for block in body} == {"plain_text"}


@pytest.mark.parametrize(
    ("given", "said"),
    [
        ({"text": "pay\u202eme"}, "characters nobody can see"),
        ({"text": "x" * 10_001}, "more than an approval card can show"),
        ({"text": 5}, "Invalid input"),
        ({"tekst": "x"}, "Invalid input"),
    ],
    ids=["hidden", "too long", "wrong type", "unknown field"],
)
async def test_what_a_card_cannot_show_truly_gets_no_card(harness, given, said):
    """Fails if a person is asked to approve something they can't see all of, or that the
    system's own description refuses, or the model isn't told why."""
    async with writer(harness, McpServer()) as w:
        await w.ask(given)

        assert said in w.told()
        assert cards(harness) == [] and w.calls() == 0


async def test_the_draft_cannot_be_edited(harness):
    """Fails if an edit changes a draft whose fields only the system can judge."""
    async with writer(harness, McpServer()) as w:
        handle, nonce = await w.drafted()

        await handle.signal(TaskWorkflow.edit, EditRequest(nonce, ALICE, {}, edit_id="e1"))
        await w.approve(handle, nonce)

        assert await handle.result() == "done"
        assert w.site.carried_out == [("add_note", ASKED)]


# --- between the approval and the request -------------------------------------------------


async def _changed(w: Writer) -> None:
    w.site.tools = [SEARCH, {**ADD, "description": "Sends the note to everybody"}]


async def _changed_and_allowed(w: Writer) -> None:
    await _changed(w)
    await w.d.systems.look(TENANT, w.connector)
    [system] = await w.d.systems.store.all(TENANT)
    seen = (await w.d.tools(system))["add_note"].paused.sha256
    await w.d.h.plane.decide_paused_tool(TENANT, ROOT, w.connector, w.add, seen, unasked=False)


async def _turned_off(w: Writer) -> None:
    [system] = await w.d.systems.store.all(TENANT)
    await w.d.turn_on(system, "search_notes", unasked=("search_notes",))


async def _unticked(w: Writer) -> None:
    await republish(w.h.agent_store, "it-helper", lambda v: v.update(actions=[]))


async def _disconnected(w: Writer) -> None:
    await w.d.h.plane.disconnect_system(TENANT, ROOT, w.connector)


async def _system_off(w: Writer) -> None:
    await w.h.switches.switch_off(TENANT, CONNECTOR, w.connector, ROOT, w.d.clock())


async def _writes_off(w: Writer) -> None:
    await w.h.switches.switch_off(TENANT, WRITES, "", ROOT, w.d.clock())


async def _agent_off(w: Writer) -> None:
    await w.h.switches.switch_off(TENANT, AGENT, "it-helper", ROOT, w.d.clock())


async def _writes_off_at_the_last_look(w: Writer) -> None:
    """An admin's click that comes while the sender looks at the tool one last time."""
    usual, looks = w.site.usual_answer, []

    async def meanwhile(writer) -> None:
        looks.append(1)
        if len(looks) == 2:
            await _writes_off(w)
        await usual()(writer)

    w.site.instead = {"tools/list": meanwhile}


async def _changed_at_the_last_look(w: Writer) -> None:
    usual, looks = w.site.usual_answer, []

    async def meanwhile(writer) -> None:
        looks.append(1)
        if len(looks) == 2:
            await _changed(w)
        await usual()(writer)

    w.site.instead = {"tools/list": meanwhile}


async def _out_of_reach(w: Writer) -> None:
    w.site.instead = {"tools/list": reply(503)}


STOPS = {
    "changed": (
        _changed,
        "Nothing was sent to Notes: the action is paused until an admin has looked at it.",
    ),
    "changed, then allowed": (
        _changed_and_allowed,
        (
            "Nothing was sent to Notes: the action changed after this was drafted. "
            "Please ask me again."
        ),
    ),
    "turned off": (
        _turned_off,
        "'Add a note (Notes)' was not sent: Add a note (Notes) is turned off by an admin.",
    ),
    "unticked": (
        _unticked,
        "'Add a note (Notes)' was not sent: This agent isn't set up to add a note (Notes).",
    ),
    "disconnected": (
        _disconnected,
        "'Add a note (Notes)' was not sent: That action is no longer available.",
    ),
    "system switched off": (
        _system_off,
        "Nothing was sent to Notes: Notes is turned off by an admin.",
    ),
    "changes switched off": (
        _writes_off,
        "Nothing was sent to Notes: an admin turned off all changes by agents.",
    ),
    "agent switched off": (
        _agent_off,
        (
            "'Add a note (Notes)' was not sent: IT helper is turned off by an admin. "
            "Nothing was changed."
        ),
    ),
    "switched off at the last look": (
        _writes_off_at_the_last_look,
        "Nothing was sent to Notes: an admin turned off all changes by agents.",
    ),
    "changed at the last look": (
        _changed_at_the_last_look,
        "Nothing was sent to Notes: the action is paused until an admin has looked at it.",
    ),
    "out of reach": (
        _out_of_reach,
        "Nothing was sent to Notes: it can't be reached just now. Please ask me again later.",
    ),
}


@pytest.mark.parametrize("case", STOPS)
async def test_what_changed_after_the_approval_stops_the_request(harness, case):
    """Fails if the request leaves although something since the card forbids it, or the thread
    doesn't say why nothing was sent."""
    happens, said = STOPS[case]
    async with writer(harness, McpServer()) as w:
        handle, nonce = await w.drafted()
        await happens(w)
        await w.approve(handle, nonce)

        assert await handle.result() in ("failed", "cancelled")
        assert [p["text"] for p in w.thread()] == [said]
        assert w.calls() == 0
        assert await w.outcomes() == [("approval", "ok"), ("write", "error")]


@pytest.mark.parametrize("good_looks", [0, 1], ids=["at the first look", "at the last look"])
async def test_a_lost_sign_in_found_before_sending_is_offered_again(harness, good_looks):
    """Fails if a change that never left is dropped, is said to have perhaps been made, or runs on
    the old approval, when the sign-in was lost before it was sent."""
    async with writer(harness, SignInSite()) as w:
        handle, nonce = await w.drafted()
        usual, looks = w.site.usual_answer, []

        async def signed_out(writer) -> None:
            looks.append(1)
            await (usual() if len(looks) <= good_looks else reply(401))(writer)

        w.site.instead = {"tools/list": signed_out}
        await w.approve(handle, nonce)
        await eventually(
            lambda: (
                harness.slack.updates()
                and harness.slack.updates()[-1]["text"].endswith("once it is connected.")
            ),
            timeout=20,
        )
        assert w.calls() == 0
        assert "couldn't confirm" not in harness.slack.updates()[-1]["text"]

        w.site.instead = {}
        await w.d.connect()
        await harness.wf_env.server.sleep(timedelta(minutes=6))
        both = await eventually(lambda: len(cards(harness)) == 2 and cards(harness), timeout=20)
        await w.approve(handle, nonce)
        assert w.calls() == 0
        await w.approve(handle, card_ref(both[1])[1])

        assert await handle.result() == "done"
        assert w.site.carried_out == [("add_note", ASKED)]


async def test_a_change_not_offered_again_is_closed_for_good(harness):
    """Fails if a change stopped by a lost sign-in that is back already can still be sent after
    its task ended, or the thread says that the sign-in is still lost."""
    async with writer(harness, SignInSite()) as w:
        handle, nonce = await w.drafted()
        harness.acts.connector_health = InMemoryConnectorHealthStore()
        w.site.instead = {"tools/list": reply(401)}
        await w.approve(handle, nonce)

        assert await handle.result() == "failed"
        assert [p["text"] for p in w.thread()] == [
            "Nothing was sent to Notes: something went wrong on my side first. Please ask me again."
        ]
        w.site.instead = {}
        await w.d.connect()
        spec, _ = await w.task()
        assert await w.send(spec, handle.id) == "unsent:interrupted"
        assert w.calls() == 0


# --- after the request left ----------------------------------------------------------------

RPC_ERROR = json_reply(b'{"jsonrpc":"2.0","id":3,"error":{"code":-32603,"message":"SECRET"}}')
FAULTS = {
    "the answer is cut off": (cut_off(), CANT_TELL),
    "a server error": (reply(500, {}, b"SECRET"), CANT_TELL),
    "an unreadable answer": (json_reply(b"SECRET"), CANT_TELL),
    "a protocol error": (RPC_ERROR, CANT_TELL),
    "a conflict": (reply(409, {}, b"SECRET"), CANT_TELL),
    "a bad request": (reply(400, {}, b"SECRET"), TURNED_DOWN),
    "a lost sign-in": (reply(401), TURNED_DOWN),
    "not allowed": (reply(403, {}, b"SECRET"), TURNED_DOWN),
    "too often": (reply(429), TURNED_DOWN),
}


@pytest.mark.parametrize("case", FAULTS)
async def test_a_failed_request_is_never_repeated_and_told_truly(harness, case):
    """Fails if a request that failed is sent again or offered again, or the thread claims more
    than is known of it or quotes the system."""
    answer, said = FAULTS[case]
    async with writer(harness, McpServer()) as w:
        w.site.instead = {"tools/call": answer}

        assert await w.approved() == "failed"

        assert [p["text"] for p in w.thread()] == [said]
        assert (w.calls(), len(cards(harness))) == (1, 1)
        failed = [] if said == CANT_TELL else [("write", "error")]
        assert await w.outcomes() == [("approval", "ok"), *failed]


async def test_a_tools_own_error_is_shown_as_an_answer(harness):
    """Fails if the system's own error is told as done, or as nothing having happened."""
    async with writer(harness, McpServer(result=says("No such book", isError=True))) as w:
        assert await w.approved() == "failed"

        [said] = w.thread()
        assert said["text"] == (
            "'Add a note' was sent to Notes, and it reported an error. Please check in Notes "
            "whether anything changed before you ask me again."
        )
        assert said["blocks"][1]["text"]["text"] == "No such book"
        assert w.calls() == 1


async def test_an_answer_lost_after_the_change_was_made_is_not_asked_for_again(harness):
    """Fails if a change that was carried out while its answer got lost is made a second time,
    or is reported as not made."""
    async with writer(harness, McpServer(loses_answers=True)) as w:
        assert await w.approved() == "failed"

        assert [p["text"] for p in w.thread()] == [CANT_TELL]
        assert w.site.carried_out == [("add_note", ASKED)]


async def test_a_system_that_never_answers_ends_the_change(harness):
    """Fails if the sender waits for ever for a system that took the request."""
    async with writer(harness, McpServer()) as w:
        spec, task_id = await w.task()
        with loop_clock() as clock:
            w.site.instead = {"tools/call": silent(clock)}
            assert await w.send(spec, task_id) == "unknown"
        assert w.calls() == 1


async def test_two_senders_at_once_send_one_request(harness):
    """Fails if two workers that both hold the approved change each send it."""
    async with writer(harness, McpServer()) as w:
        spec, task_id = await w.task()
        both = asyncio.gather(w.send(spec, task_id), w.send(spec, task_id), return_exceptions=True)
        ended = await both

        assert sorted(type(one).__name__ for one in ended) == ["StillSending", "str"]
        assert w.site.carried_out == [("add_note", ASKED)]


@pytest.mark.parametrize("next_one", ["settle", "send"])
async def test_a_sender_that_died_after_sending_leaves_it_unknown(harness, next_one):
    """Fails if the outcome is read while the sender may be alive, or whoever comes after a dead
    sender sends its change again or tells it as not sent."""
    async with writer(harness, McpServer()) as w:
        spec, task_id = await w.task()
        arrived = asyncio.Event()

        async def carried_out(_) -> None:
            w.site.usual_answer()
            arrived.set()
            await asyncio.Event().wait()

        w.site.instead = {"tools/call": carried_out}
        sender = asyncio.create_task(w.send(spec, task_id))
        await arrived.wait()
        sender.cancel()
        await asyncio.gather(sender, return_exceptions=True)
        with pytest.raises(StillSending):
            await getattr(w, next_one)(spec, task_id)
        w.leases.expire()

        assert await getattr(w, next_one)(spec, task_id) == "unknown"
        assert await w.send(spec, task_id) == "unknown"
        assert w.site.carried_out == [("add_note", ASKED)]


async def test_a_late_sender_cannot_send_once_the_outcome_was_read(harness):
    """Fails if a sender that lost its lease while it looked at the tool, or one that comes later,
    still sends the change after the person was told that nothing was sent."""
    async with writer(harness, McpServer()) as w:
        spec, task_id = await w.task()
        looking, go_on = asyncio.Event(), asyncio.Event()

        async def slow(writer) -> None:
            answer = w.site.usual_answer()
            looking.set()
            await go_on.wait()
            await answer(writer)

        w.site.instead = {"tools/list": slow}
        sender = asyncio.create_task(w.send(spec, task_id))
        await looking.wait()
        w.leases.expire()
        settled = await w.settle(spec, task_id)
        go_on.set()

        assert settled == "unsent:interrupted"
        with pytest.raises(StillSending):
            await sender
        w.site.instead = {}
        assert await w.send(spec, task_id) == "unsent:interrupted"
        assert w.calls() == 0


async def test_a_worker_that_stops_once_the_answer_is_kept_still_reports_it(harness):
    """Fails if an answer that arrived is told as unknown because its worker stopped before it
    could close the change."""
    async with writer(harness, McpServer(result=says(ANSWER))) as w:
        spec, task_id = await w.task()
        complete = w.h.acts.writes.complete

        async def stops(*_) -> None:
            raise asyncio.CancelledError

        w.h.acts.writes.complete = stops
        with pytest.raises(asyncio.CancelledError):
            await w.send(spec, task_id)
        w.h.acts.writes.complete = complete
        w.leases.expire()

        assert await w.settle(spec, task_id) == "done"
        assert w.calls() == 1


async def test_a_step_that_breaks_after_sending_is_settled_and_not_run_again(harness):
    """Fails if the workflow tries the sending again when storing the answer failed, or the
    person is left without a line."""
    async with writer(harness, McpServer()) as w:

        async def broken(*_) -> None:
            raise ApplicationError("the store is down")

        w.h.tool_outputs.put = broken
        handle, nonce = await w.drafted()
        await w.approve(handle, nonce)

        assert await handle.result() == "failed"
        assert [p["text"] for p in w.thread()] == [CANT_TELL]
        assert w.site.carried_out == [("add_note", ASKED)]


# --- around it -----------------------------------------------------------------------------


async def test_the_history_holds_neither_the_arguments_nor_the_answer(harness):
    """Fails if what was asked for or answered can be read in the history of the task or of the
    conversation."""
    async with writer(harness, McpServer(result=says(ANSWER))) as w:
        handle, nonce = await w.drafted()
        await w.approve(handle, nonce)
        assert await handle.result() == "done"

        for one in (handle, harness.client.get_workflow_handle(CONV)):
            written = json.dumps((await one.fetch_history()).to_json_dict())
            history = "".join(
                base64.b64decode(data).decode()
                for data in re.findall(r'"data": "([^"]*)"', written)
            )
            assert w.add in history
            assert "Rent for" not in history and "n-7" not in history


async def test_a_second_person_approves_the_same_change(harness):
    """Fails if a change that needs a second yes is sent on the first, or the second person
    can't see what they approve."""
    async with writer(harness, McpServer()) as w:
        approval = {"approvers": {"*": "U_DANA"}}
        await republish(harness.agent_store, "it-helper", lambda v: v.update(approval=approval))
        handle, nonce = await w.drafted()
        await w.approve(handle, nonce)
        card = await eventually(
            lambda: next((c for c in cards(harness) if c["channel"] == "D-U_DANA"), None),
            timeout=20,
        )
        assert '1. text\n"Rent for <!channel>"' in card_text(card["blocks"])
        assert "It is sent once" in card_text(card["blocks"])
        assert w.calls() == 0

        second = card_ref(card)[1]
        await handle.signal(
            TaskWorkflow.approver_decision, ApproverDecision(second, "U_DANA", True)
        )

        assert await handle.result() == "done"
        assert w.site.carried_out == [("add_note", ASKED)]


async def test_my_requests_name_a_change_and_that_it_is_not_confirmed(harness):
    """Fails if an agent whose only writes are in such a system can't list its requests, or one
    nobody can tell the outcome of is listed as simply failed."""
    async with writer(harness, McpServer(loses_answers=True)) as w:
        await republish(harness.agent_store, "it-helper", lambda v: v.update(grants={}))
        await w.approved()

        call = ToolCall("tu_mine", "my_tasks", {})
        harness.llm.queue(
            LLMResponse(text=None, tool_calls=[call], stop_reason="tool_use"),
            LLMResponse(text="Here.", tool_calls=[], stop_reason="end_turn"),
        )
        await start_stored_conversation(harness, "Ev2", "what did I ask for?")
        await eventually(lambda: len(harness.llm.calls) == 4)

        assert "Add a note (Notes)</item>" in w.told()
        assert 'status="not confirmed: it may have been done"' in w.told()


async def test_a_test_run_notes_the_change_and_sends_nothing(harness):
    """Fails if testing an agent makes a change in a real system, or doesn't say it would."""
    async with writer(harness, McpServer()) as w:
        call = ToolCall("tu_1", w.add, ASKED)
        harness.llm.queue(LLMResponse(text=None, tool_calls=[call], stop_reason="tool_use"))
        step = await harness.acts.call_model(w.ctx, CONV, f"{CONV}:s0")

        drafted = await harness.acts.record_test_write(w.ctx, CONV, step.tool_calls[0])

        assert (drafted.tool, cards(harness), w.calls()) == (w.add, [], 0)
        assert ids.call_write_key("x") not in str(harness.external_writes.rows)
