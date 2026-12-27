"""Changing something with a tool of a system the tenant connected itself.

Such a system offers no way to ask whether a change was made, so a change is sent once and never
again. The write's row in ``external_writes`` is closed however the sending ends, with a small
code. Whoever finds it closed reads the code and sends nothing. A sender that died leaves its row
open, and ``settle`` closes it once the lease has run out: marked as sent, nobody can tell what
happened; not marked, nothing was sent, and the closed row keeps a late sender from doing it.

The arguments live in the task's draft and the answer in ``tool_outputs``. Neither is logged,
audited, or seen by the workflow.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from agentos.agent_health import AgentUnavailable
from agentos.connector_health import ConnectorBroken, broken_refusal_text
from agentos.connectors.base import SIGN_IN_LOST, SignInLost, UnknownConnector
from agentos.connectors.input_check import check_input
from agentos.connectors.manifest import ToolSpec
from agentos.connectors.mcp_client import PreparedCall
from agentos.connectors.outside_http import Fault, OutsideError, Sent
from agentos.connectors.outside_schema import schema_for_model
from agentos.custom_reads import plain_answer
from agentos.custom_systems import Checked, CustomSystems, SystemBusy, ToolStopped
from agentos.custom_tools import label_of
from agentos.hidden_text import holds_hidden, mark_hidden
from agentos.slack_format import escape_slack
from agentos.stores import ExternalWriteStore, ToolOutputStore
from agentos.switches import AgentOff, ConnectorOff, WritesOff

log = logging.getLogger("agentos.custom_writes")

CALL_SECONDS = 45.0
# What a card can show whole: Slack takes 50 blocks, and ours need some of them.
MAX_DRAFT = 10_000
MAX_DRAFT_BLOCKS = 40
_BLOCK = 2_000
_MAX_NAME = 128
_SHOWN_ANSWER = 1_500

# How a change ended. Stored as the write's result; ``UNSENT`` carries why after a colon.
DONE = "done"
TOOL_ERROR = "tool_error"
REFUSED = "refused"
UNKNOWN = "unknown"
UNSENT = "unsent"

# Why nothing was sent.
CHANGED = "changed"
PAUSED = "paused"
GONE = "gone"
NOT_ALLOWED = "not_allowed"
AGENT_OFF = "agent_off"
AGENT_UNAVAILABLE = "agent_unavailable"
WRITES_OFF = "writes_off"
SYSTEM_OFF = "system_off"
SIGNED_OUT = "signed_out"
UNREACHABLE = "unreachable"
TOO_OFTEN = "too_often"
NOT_SENDABLE = "not_sendable"
INTERRUPTED = "interrupted"
# What the gate's refusals are told as.
_REFUSED: dict[type[Exception], str] = {
    AgentOff: AGENT_OFF,
    AgentUnavailable: AGENT_UNAVAILABLE,
    WritesOff: WRITES_OFF,
    ConnectorOff: SYSTEM_OFF,
    ConnectorBroken: SIGNED_OUT,
}
# What a moment's wait can mend, before anything was sent.
PASSING = frozenset({UNREACHABLE, TOO_OFTEN})

_WHY = {
    CHANGED: "the action changed after this was drafted. Please ask me again.",
    PAUSED: "the action is paused until an admin has looked at it.",
    GONE: "an admin turned the action off or disconnected {system}.",
    NOT_ALLOWED: "this agent can no longer do that for you here.",
    AGENT_OFF: "this agent is turned off by an admin.",
    AGENT_UNAVAILABLE: "this agent is unavailable until an admin fixes its access.",
    WRITES_OFF: "an admin turned off all changes by agents.",
    SYSTEM_OFF: "{system} is turned off by an admin.",
    SIGNED_OUT: "it no longer accepts our sign-in. An admin has to sign in again. Then please "
    "ask me again.",
    UNREACHABLE: "it can't be reached just now. Please ask me again later.",
    TOO_OFTEN: "it was asked too often in the last minute. Please ask me again in a few minutes.",
    NOT_SENDABLE: "something in the request can't be written in the form it needs.",
    INTERRUPTED: "something went wrong on my side first. Please ask me again.",
}
_ENDED = {
    DONE: "'{label}' was sent to {system}, and it reported no error.",
    TOOL_ERROR: "'{label}' was sent to {system}, and it reported an error. Please check in "
    "{system} whether anything changed before you ask me again.",
    REFUSED: "{system} turned the request down, so '{label}' was not done.",
    # Also said when nobody could find out whether it left, so it doesn't claim that it did.
    UNKNOWN: "I can't tell whether '{label}' was done: I got no clear answer from {system}. "
    "Please check in {system}. I won't send it again.",
}
_CARD = {
    DONE: "Sent",
    TOOL_ERROR: "Sent, and answered with an error",
    REFUSED: "Turned down",
    UNKNOWN: "Not confirmed",
    UNSENT: "Not sent",
}
# What "my requests" says beside a change nobody can tell the outcome of.
UNKNOWN_STATUS = "not confirmed: it may have been done"

_PLAIN_NAME = re.compile(r"[A-Za-z0-9_.-]{1,80}")


class NotDrafted(Exception):
    """Why no draft was made, as a sentence for the model."""


class StillSending(Exception):
    """Another attempt holds the write, or took it over from this one."""


class _NotSent(Exception):
    def __init__(self, why: str):
        super().__init__(why)
        self.why = why


@dataclass(frozen=True)
class CallKey:
    """The one change of one task: its write key, and the conversation its answer is kept in."""

    tenant_id: str
    write_key: str
    conversation_id: str


def unsent(why: str) -> str:
    return f"{UNSENT}:{why}"


def refusal_code(refusal: Exception) -> str:
    """Why nothing was sent, for what the gate said."""
    return _REFUSED.get(type(refusal), NOT_ALLOWED)


def why_unsent(verdict: str) -> str:
    """The code after ``unsent:``, or "" for a change that was sent."""
    kind, _, why = verdict.partition(":")
    return why if kind == UNSENT else ""


def card_line(verdict: str) -> str:
    return _CARD[verdict.partition(":")[0]]


class CustomWrites:
    def __init__(
        self, systems: CustomSystems, writes: ExternalWriteStore, outputs: ToolOutputStore
    ):
        self._systems = systems
        self._writes = writes
        self._outputs = outputs

    async def draft(self, tenant_id: str, spec: ToolSpec, arguments: dict[str, Any]) -> dict:
        """What the card shows and the task sends. ``NotDrafted`` when it can't be either."""
        nothing = "so nothing was drafted."
        try:
            checked = await self._systems.check(tenant_id, spec.connector, spec.name)
            schema = schema_for_model(checked.tool.reviewed.input_schema)
            if problem := check_input(schema, arguments):
                raise NotDrafted(f"Invalid input for {spec.name}: {problem}.")
            await checked.session.prepare_call(checked.live, arguments)
        except ToolStopped as err:
            raise NotDrafted(str(err)) from err
        except UnknownConnector as err:
            raise NotDrafted("That action is no longer available.") from err
        except SignInLost as err:
            words = broken_refusal_text(tenant_id, spec.connector, SIGN_IN_LOST, spec.service)
            raise NotDrafted(words) from err
        except SystemBusy as err:
            raise NotDrafted(f"{spec.service} can't be reached just now, {nothing}") from err
        except OutsideError as err:
            log.info("tenant=%s: %s not drafted: %s", tenant_id, spec.name, err)
            words = f"{spec.service} can't be reached just now, {nothing}"
            if err.fault is Fault.NOT_SENDABLE:
                words = f"Something in that can't be written in a request, {nothing}"
            raise NotDrafted(words) from err
        if holds_hidden(arguments):
            raise NotDrafted(
                f"The input holds characters nobody can see, {nothing} Write it without them."
            )
        draft = {
            "title": f"{label_of(checked.tool.reviewed)} ({checked.system.name})",
            "label": label_of(checked.tool.reviewed),
            "tool": checked.tool.reviewed.name,
            "system": checked.system.name,
            "host": checked.system.host,
            "connector": spec.connector,
            "action": spec.name,
            "sha256": checked.tool.sha256,
            # As text: a JSON column would change the order of the fields and how numbers look.
            "arguments": json.dumps(arguments, ensure_ascii=False),
        }
        if any(len(name) > _MAX_NAME for name in arguments):
            raise NotDrafted(f"A field's name is too long, {nothing}")
        shown = argument_blocks(draft)
        if len(shown) > MAX_DRAFT_BLOCKS or sum(map(_length, shown)) > MAX_DRAFT:
            raise NotDrafted(
                f"That is more than an approval card can show, {nothing} Make it shorter, or "
                "split it."
            )
        return draft

    async def prepare(self, key: CallKey, draft: dict) -> str:
        """ "" when the approved call could be sent now, else why not. Sends no call."""
        if await self._writes.may_be_sent(key.tenant_id, key.write_key):
            # An earlier run got further, so "nothing was sent" may be false: the sender knows.
            return ""
        try:
            await self._ready(key.tenant_id, draft)
        except _NotSent as err:
            return err.why
        return ""

    async def send(
        self,
        key: CallKey,
        draft: dict,
        refused: str,
        still_allowed: Callable[[], Awaitable[str]],
        lease_seconds: float,
    ) -> str:
        """Send the approved call, at most once however often this runs, and say how it ended.

        ``refused`` is why the agent may not, as known before; ``still_allowed`` says the same
        right before the call goes out ("" when it may). ``StillSending`` leaves the ending to
        ``settle``.
        """
        claim = await self._writes.claim(key.tenant_id, key.write_key, lease_seconds)
        if claim.status == "done":
            return claim.result_ref
        if claim.status == "busy":
            raise StillSending
        try:
            if claim.issued:
                return await self._close(key, claim.token, await self._since_sent(key))
            try:
                if refused:
                    raise _NotSent(refused)
                checked, call = await self._ready(key.tenant_id, draft)
                if why := await still_allowed():
                    raise _NotSent(why)
            except _NotSent as err:
                if err.why == SIGNED_OUT:
                    # Left open: it is offered again once somebody signed in, on a new approval.
                    await self._writes.release(key.tenant_id, key.write_key, claim.token)
                    return unsent(SIGNED_OUT)
                return await self._close(key, claim.token, unsent(err.why))
            if not await self._writes.mark_issued(
                key.tenant_id, key.write_key, claim.token, lease_seconds
            ):
                raise StillSending
            return await self._close(key, claim.token, await self._send(key, checked, call))
        except Exception:
            # The mark stays, so ``settle`` need not wait to say what is known.
            await self._writes.release(key.tenant_id, key.write_key, claim.token)
            raise

    async def settle(self, key: CallKey, lease_seconds: float) -> str:
        """How the change ended, once no attempt can still be sending it. Closes the row, so
        nothing is sent after this. ``StillSending`` while an attempt's lease runs."""
        claim = await self._writes.claim(key.tenant_id, key.write_key, lease_seconds)
        if claim.status == "done":
            return claim.result_ref
        if claim.status == "busy":
            raise StillSending
        verdict = await self._since_sent(key) if claim.issued else unsent(INTERRUPTED)
        return await self._close(key, claim.token, verdict)

    async def answer(self, key: CallKey) -> str:
        """What the system answered, or "" when no answer is kept."""
        kept = await self._kept(key)
        return kept[0] if kept else ""

    async def _send(self, key: CallKey, checked: Checked, call: PreparedCall) -> str:
        try:
            answer = await self._systems.send(checked, call, deadline=CALL_SECONDS)
        except OutsideError as err:
            log.info("tenant=%s: %s: %s", key.tenant_id, key.write_key, err)
            if err.sent is Sent.NEVER:
                return unsent(UNREACHABLE)
            return REFUSED if err.sent is Sent.REFUSED else UNKNOWN
        except (SignInLost, SystemBusy):
            return REFUSED
        # Kept before the row is closed: a worker that dies in between has still been answered.
        text = mark_hidden(plain_answer(answer))
        await self._outputs.put(
            key.tenant_id, key.conversation_id, key.write_key, text, answer.is_error
        )
        return TOOL_ERROR if answer.is_error else DONE

    async def _ready(self, tenant_id: str, draft: dict) -> tuple[Checked, PreparedCall]:
        """The approved tool as it is now, and the approved call. ``_NotSent`` unless the tool is
        the very one the draft was made for."""
        try:
            checked = await self._systems.check(tenant_id, draft["connector"], draft["action"])
            if checked.tool.sha256 != draft["sha256"]:
                raise _NotSent(CHANGED)
            arguments = json.loads(draft["arguments"])
            return checked, await checked.session.prepare_call(checked.live, arguments)
        except ToolStopped as err:
            raise _NotSent(PAUSED if err.paused else GONE) from err
        except UnknownConnector as err:
            raise _NotSent(GONE) from err
        except SignInLost as err:
            raise _NotSent(SIGNED_OUT) from err
        except SystemBusy as err:
            raise _NotSent(UNREACHABLE) from err
        except OutsideError as err:
            log.info("tenant=%s: %s not sent: %s", tenant_id, draft["action"], err)
            why = {
                Fault.NOT_SENDABLE: NOT_SENDABLE,
                Fault.TOO_MANY_CALLS: TOO_OFTEN,
                Fault.RATE_LIMITED: TOO_OFTEN,
            }.get(err.fault, UNREACHABLE)
            raise _NotSent(why) from err

    async def _close(self, key: CallKey, token: str, verdict: str) -> str:
        """The verdict people are told: this one, or the one somebody stored first."""
        stored = await self._writes.complete(key.tenant_id, key.write_key, token, verdict)
        if stored is None:
            raise StillSending
        return stored

    async def _since_sent(self, key: CallKey) -> str:
        """How a change marked as sent ended, by the answer that was kept, if one was."""
        kept = await self._kept(key)
        if kept is None:
            return UNKNOWN
        return TOOL_ERROR if kept[1] else DONE

    async def _kept(self, key: CallKey) -> tuple[str, bool] | None:
        kept = await self._outputs.get_many(key.tenant_id, key.conversation_id, [key.write_key])
        return kept.get(key.write_key)


# --- words and blocks -------------------------------------------------------------------


def _plain(text: str) -> dict:
    """A block Slack shows as it is: no markup, no mention, no emoji code is read in it."""
    return {"type": "section", "text": {"type": "plain_text", "text": text, "emoji": False}}


def _length(block: dict) -> int:
    return len(block["text"]["text"])


def argument_blocks(draft: dict) -> list[dict]:
    """Every argument of the call under its own number and name.

    A value is one JSON string, so a line break in it reads ``\\n`` and it can't start a line
    that looks like another argument. A value of several blocks says so at the head of each.
    """
    blocks = []
    for number, (name, value) in enumerate(json.loads(draft["arguments"]).items(), 1):
        shown_name = name if _PLAIN_NAME.fullmatch(name) else json.dumps(name, ensure_ascii=False)
        text = json.dumps(value, ensure_ascii=False)
        parts = [text[i : i + _BLOCK] for i in range(0, len(text), _BLOCK)]
        for part, piece in enumerate(parts, 1):
            of = f" (part {part} of {len(parts)})" if len(parts) > 1 else ""
            blocks.append(_plain(f"{number}. {shown_name}{of}\n{piece}"))
    return blocks


def card_blocks(agent_name: str, draft: dict) -> tuple[dict, list[dict], str]:
    """The head, body and note of the approval card."""
    head = _plain(
        f"{agent_name} wants to change something in {draft['system']}.\n"
        f"System: {draft['system']} ({draft['host']})\n"
        f"Action: {draft['label']}\n"
        f"Its name there: {json.dumps(draft['tool'], ensure_ascii=False)}"
    )
    body = argument_blocks(draft) or [_plain("It is sent without any details.")]
    body.append(
        _plain(
            "This can't be undone from here. It is sent once, exactly as shown, and never again."
        )
    )
    return head, body, "Nothing is sent until you click Submit."


def outcome_text(verdict: str, draft: dict) -> str:
    """What the requester is told in the thread, as Slack markup."""
    system, label = escape_slack(draft["system"]), escape_slack(draft["label"])
    if why := why_unsent(verdict):
        reason = _WHY.get(why, _WHY[INTERRUPTED]).format(system=system)
        return f"Nothing was sent to {system}: {reason}"
    return _ENDED[verdict].format(system=system, label=label)


def outcome_blocks(verdict: str, draft: dict, answer: str) -> list[dict] | None:
    """``outcome_text`` with what the system answered, set apart as its own words. None when it
    said nothing."""
    if verdict not in (DONE, TOOL_ERROR) or not answer:
        return None
    said = answer[:_SHOWN_ANSWER] + (" (cut here)" if len(answer) > _SHOWN_ANSWER else "")
    system = escape_slack(draft["system"])
    return [
        {"type": "section", "text": {"type": "mrkdwn", "text": outcome_text(verdict, draft)}},
        _plain(said),
        {
            "type": "context",
            "elements": [
                {
                    "type": "mrkdwn",
                    "text": f"The text above came from {system}. I didn't write or check it.",
                }
            ],
        },
    ]
