"""The activities of one turn of setup by conversation.

``setup_step`` is one model call and ``setup_tool`` one tool call. Both begin by asking whether
the turn is still running and whether the person may still do this; neither answer is kept.
What they write is stored under the step or the call before anything uses it, so an attempt
that runs again reads it instead of paying, or changing something, twice. The workflow is told
tool names and call IDs only.

A ``talk`` turn runs the setup assistant (``setup_assistant.py``). A ``try`` turn runs the
draft itself on one question: its prompt, its tools, its access. Its reads run; anything that
would write, or hand the question to another agent, is answered with a fixed text instead.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from temporalio import activity

from agentos import ids
from agentos.activities import (
    HAND_OFF_TOOL,
    AgentActivities,
    _activity_ref,
    _is_client_error,
    _non_retryable,
    _stored_step,
)
from agentos.agent_health import AgentUnavailable, agent_unavailable_text
from agentos.config import SETUP_ID, AgentVersion
from agentos.connectors.manifest import ToolSpec
from agentos.control_errors import REFUSALS
from agentos.history_view import close_open_tool_uses, drop_empty_text, window
from agentos.knowledge.search import cited_markers
from agentos.llm import MAX_TOKENS, LLMClient, UnreadableReply
from agentos.models import (
    ASK_KIND,
    NO_ANSWER,
    READ_KIND,
    ROLLOUT_KIND,
    Citation,
    ToolCall,
    TurnContext,
    Usage,
)
from agentos.recorded_tools import RECORDED_TOOLS
from agentos.setup_assistant import (
    LAST_STEP,
    SETUP_TOOLS,
    ToolCallContext,
    draft_summary,
    person_refusal,
    plain_refusal,
    run_tool,
    told,
    tool_result,
)
from agentos.setup_chat import SetupAccess, SetupChat, SetupLimits
from agentos.setup_errors import SetupRefused, TurnMoved
from agentos.setup_store import (
    ASSISTANT,
    CARD,
    PERSON,
    TOOL,
    TRY,
    SetupMessage,
    SetupStore,
    SetupTurnRef,
)
from agentos.switches import AgentOff, agent_off_text
from agentos.tool_names import without_tool_names
from agentos.usage import UsageRecorder, utcnow

log = logging.getLogger("agentos.setup")

MAX_STEPS = 8
# Shorter than the activity's own 60 seconds, so a slow model call ends as an error that is
# retried, not as an attempt Temporal gave up on while it was still being billed.
MODEL_SECONDS = 50
# About 10,000 tokens: a long conversation does not grow in cost.
HISTORY_CHARS = 40_000
NO_VERSION = 0
# A guess at the high side of what a lost call read: three bytes of text a token.
BYTES_A_TOKEN = 3

CARD_USED = "The person used a card you showed. What they did is in that card's result above."

TRY_LAST_STEP = "Answer now with what you have read, and use no tool."
TRY_NOT_WRITTEN = (
    "This is a try in the setup page: nothing is sent or filed. Tell the person what you would "
    "have prepared for them to approve."
)
TRY_NOT_ASKED = "This is a try in the setup page: the other agent is not asked here."
TRY_NOT_LISTED = (
    "This is a try in the setup page: there is no Slack thread to read a decision from. In Slack, "
    "the agent lists in the thread what a decision affects. To check what this draft finds, use "
    "'Decisions to check' on the page of this version."
)
TRY_NOT_HANDED = "This is a try in the setup page: the other agent does not answer here."


@dataclass(frozen=True)
class SetupCall:
    """One tool call, as the workflow knows it."""

    id: str
    name: str


@dataclass(frozen=True)
class SetupStep:
    """What one model step asked for. No calls: the turn is over."""

    calls: list[SetupCall] = field(default_factory=list)


def _calls(message: SetupMessage) -> list[dict[str, Any]]:
    return [b for b in message.body.get("content", []) if b.get("type") == "tool_use"]


def _step_of(message: SetupMessage) -> SetupStep:
    # A name the model made up could hold anything, so only a known one reaches history.
    # A step stored before it kept what it was offered was offered tools of that time.
    offered = message.body.get("offered", RECORDED_TOOLS)
    known = SETUP_TOOLS.keys() | {HAND_OFF_TOOL} | set(offered)
    return SetupStep(
        [
            SetupCall(b["id"], b["name"] if b.get("name") in known else "unknown")
            for b in _calls(message)
        ]
    )


# Why a request never left. By name: each model SDK brings its own HTTP library, and the two
# libraries' errors share names, not classes.
NEVER_SENT = {"ConnectError", "ConnectTimeout", "PoolTimeout", "ProxyError", "UnsupportedProtocol"}


def _may_be_billed(err: BaseException) -> bool:
    """Whether a failed call may have been answered, and billed, without us reading the reply:
    the reply was cut off or lost, or is not what a reply looks like. A provider's own error is
    not billed, nor is a call that failed before its request left."""
    if isinstance(err, UnreadableReply | json.JSONDecodeError):
        return True
    if isinstance(err, TimeoutError | asyncio.CancelledError):
        return True
    if type(err.__cause__).__name__ in NEVER_SENT:
        return False
    status = getattr(err, "status_code", None)
    if status is not None:
        return status < 400 or status in (408, 502, 504)
    # Both SDKs' connection errors carry the request they made; an error without one is ours.
    return getattr(err, "request", None) is not None


def _most_it_used(system: str, messages: list[dict], tools: list[dict]) -> Usage:
    sent = json.dumps([system, messages, tools], ensure_ascii=False).encode()
    return Usage(input_tokens=len(sent) // BYTES_A_TOKEN + 1, output_tokens=MAX_TOKENS)


def for_model(messages: list[SetupMessage]) -> list[dict[str, Any]]:
    """The stored messages in the model's shape, the oldest left out when they are too long."""
    out: list[dict[str, Any]] = []
    last_role = None
    for m in messages:
        if m.role == PERSON:
            out.append({"role": "user", "content": [{"type": "text", "text": m.body["text"]}]})
        elif m.role == CARD:
            out.append({"role": "user", "content": [{"type": "text", "text": CARD_USED}]})
        elif m.role == ASSISTANT:
            out.append({"role": "assistant", "content": m.body["content"]})
        else:
            result = {
                "type": "tool_result",
                "tool_use_id": m.tool_ref,
                "content": tool_result(m.body),
                "is_error": m.body["is_error"],
            }
            if last_role == TOOL:
                out[-1]["content"].append(result)
            else:
                out.append({"role": "user", "content": [result]})
        last_role = m.role
    return window(close_open_tool_uses(drop_empty_text(out)), HISTORY_CHARS)


class SetupActivities:
    def __init__(
        self,
        store: SetupStore,
        access: SetupAccess,
        chat: SetupChat,
        limits: SetupLimits,
        llm: LLMClient,
        usage: UsageRecorder,
        agents: AgentActivities,
        model: str,
        clock: Callable[[], datetime] = utcnow,
    ):
        self._store = store
        self._access = access
        self._chat = chat
        self._limits = limits
        self._llm = llm
        self._usage = usage
        self._agents = agents
        self._model = model
        self._clock = clock

    def all(self) -> list:
        return [self.setup_step, self.setup_tool, self.finish_setup_turn]

    @staticmethod
    def _log(name: str, turn: SetupTurnRef, **extra: object) -> None:
        more = "".join(f" {k}={v}" for k, v in extra.items())
        log.info(
            "%s tenant_id=%s agent_id=%s workflow_id=%s%s",
            name,
            turn.tenant_id,
            turn.agent_id,
            turn.workflow_id,
            more,
        )

    # --- one model step --------------------------------------------------------------------

    @activity.defn(name="setup_step")
    async def setup_step(self, turn: SetupTurnRef, step: int) -> SetupStep:
        """Ask the model once, unless this step was already answered. A refusal is stored as
        the turn's last words, and no model is asked."""
        self._log("setup_step", turn, step=step)
        key = ids.setup_step_key(turn.turn_no, step)
        stored = await self._store.find(turn.of, key)
        if stored is not None:
            return _step_of(stored)
        try:
            said = await self._store.begin_step(turn.of, turn.turn_no)
            if said and said[-1].role == ASSISTANT and not _calls(said[-1]):
                return SetupStep()  # the turn before this one failed after it had answered
            body = await self._answer(turn, step, said)
            message = await self._store.add(
                turn.of, turn.turn_no, ASSISTANT, key, body, self._clock()
            )
        except TurnMoved:
            self._log("setup turn has ended", turn)
            return SetupStep()
        return _step_of(message)

    async def _answer(
        self, turn: SetupTurnRef, step: int, said: list[SetupMessage]
    ) -> dict[str, Any]:
        try:
            await self._access.require(turn.tenant_id, turn.member_id, turn.agent_id)
            await self._limits.check(turn.tenant_id, turn.member_id)
            ask = self._ask_draft if turn.thread == TRY else self._ask_assistant
            return await ask(turn, step, said)
        except SetupRefused as err:
            text = str(err)
        except AgentOff:
            text = agent_off_text("This agent")
        except AgentUnavailable:
            text = agent_unavailable_text("This agent")
        except REFUSALS as err:
            text = person_refusal(err)
        return {"content": [{"type": "text", "text": text}]}

    async def _ask_assistant(
        self, turn: SetupTurnRef, step: int, said: list[SetupMessage]
    ) -> dict[str, Any]:
        record = await self._chat.current(turn.tenant_id, turn.member_id, turn.agent_id)
        tools = await self._access.plane.catalog.tools(turn.tenant_id, record.agent())
        summary = await draft_summary(self._tool_context(turn, None, ""), record)
        plane = self._access.plane
        system = f"{told(plane)}\n\nThe draft now:\n{summary}"
        last = step >= MAX_STEPS - 1
        if last:
            system = f"{system}\n\n{LAST_STEP}"
        content = await self._ask(
            turn,
            system,
            said,
            [t.definition(tools) for t in SETUP_TOOLS.values() if t.turned_on(plane)],
            last,
            tools,
        )
        if content == [{"type": "text", "text": NO_ANSWER}] and any(
            m.body.get("card") for m in self._this_turn(said)
        ):
            content = []  # the card it showed is the answer
        return {"content": content, "base": record.base_sha256}

    async def _ask_draft(
        self, turn: SetupTurnRef, step: int, said: list[SetupMessage]
    ) -> dict[str, Any]:
        mine = self._this_turn(said)
        ctx, agent = await self._try_context(turn, mine)
        system, tools = await self._agents.draft_offer(ctx, agent)
        last = step >= min(MAX_STEPS, agent.max_steps) - 1
        if last:
            system = f"{system}\n\n{TRY_LAST_STEP}"
        catalog = await self._agents.catalog.tools(ctx.tenant_id, agent)
        content = await self._ask(turn, system, mine, tools, last, catalog)
        body: dict[str, Any] = {"content": content, "offered": [t["name"] for t in tools]}
        if not any(b.get("type") == "tool_use" for b in content):
            text = "\n".join(b["text"] for b in content if b.get("type") == "text")
            cited = cited_markers(text, self._citations(mine))
            scopes = [ids.knowledge_scope(g.id) for g in agent.grants.notion_pages]
            scopes += [ids.drive_scope(g.id) for g in agent.grants.drive]
            knowledge = self._agents.knowledge
            meta = (
                {}
                if knowledge is None or not cited
                else await knowledge.page_meta(turn.tenant_id, scopes, [c.page_id for c in cited])
            )
            body["sources"] = [
                {"marker": str(c.marker), "title": meta[c.page_id][0], "url": meta[c.page_id][1]}
                for c in cited
                if c.page_id in meta
            ]
        return body

    async def _ask(
        self,
        turn: SetupTurnRef,
        system: str,
        said: list[SetupMessage],
        tools: list[dict],
        last: bool,
        catalog: Mapping[str, ToolSpec],
    ) -> list[dict[str, Any]]:
        """One model call, its cost recorded before its reply is used. A call that may have been
        billed without a reply counts as the most it can have cost."""
        messages = for_model(said)
        try:
            async with asyncio.timeout(MODEL_SECONDS):
                resp = await self._llm.complete(system, messages, tools)
        except (Exception, asyncio.CancelledError) as err:
            if _may_be_billed(err):
                await self._count(turn, _most_it_used(system, messages, tools))
            if _is_client_error(err):
                raise _non_retryable(err) from err
            raise
        await self._count(turn, resp.usage)
        asked = next((m.body["text"] for m in reversed(said) if m.role == PERSON), "")
        resp = without_tool_names(resp, asked, catalog)
        if last:
            resp.tool_calls = []
            resp.content = [b for b in resp.content if b.get("type") != "tool_use"]
        return _stored_step(resp).content

    async def _count(self, turn: SetupTurnRef, usage: Usage) -> None:
        """Record what this attempt's one model call used, once."""
        # The usage tables name nobody, and the turn's workflow ID names the person.
        _, *attempt = _activity_ref(turn.workflow_id)
        key = ids.usage_call_key(turn.tenant_id, SETUP_ID, *attempt)
        recorded = await self._usage.llm_call(
            tenant_id=turn.tenant_id,
            agent_id=SETUP_ID,
            agent_version=NO_VERSION,
            conversation_id=None,
            key=key,
            usage=usage,
            fallback_model=self._model,
        )
        await self._store.record_spend(
            turn.tenant_id, turn.member_id, key, recorded.cost, self._clock()
        )

    # --- one tool call ---------------------------------------------------------------------

    @activity.defn(name="setup_tool")
    async def setup_tool(self, turn: SetupTurnRef, step: int, call_id: str) -> None:
        """Run one call of a stored step, unless it already ran, and store its result."""
        key = ids.setup_call_key(turn.turn_no, call_id)
        if await self._store.find(turn.of, key) is not None:
            return
        asked = await self._store.find(turn.of, ids.setup_step_key(turn.turn_no, step))
        call = (
            None if asked is None else next((c for c in _calls(asked) if c["id"] == call_id), None)
        )
        if call is None:
            self._log("setup turn has ended", turn)  # its conversation was started again
            return
        name = _step_of(asked).calls[_calls(asked).index(call)].name
        self._log("setup_tool", turn, tool=name)
        try:
            await self._store.require_turn(turn.of, turn.turn_no)
            try:
                await self._access.require(turn.tenant_id, turn.member_id, turn.agent_id)
                body = await (
                    self._try_tool(turn, call)
                    if turn.thread == TRY
                    else self._assistant_tool(turn, call)
                )
            except REFUSALS as err:
                code, sentence = plain_refusal(err)
                body = {"content": f"{code}: {sentence}", "is_error": True}
            await self._store.add(
                turn.of,
                turn.turn_no,
                TOOL,
                key,
                body,
                self._clock(),
                tool=name,
                tool_ref=call_id,
            )
        except TurnMoved:
            self._log("setup turn has ended", turn)
        except Exception as err:
            if _is_client_error(err):
                raise _non_retryable(err) from err
            raise

    def _tool_context(self, turn: SetupTurnRef, base: str | None, call_id: str) -> ToolCallContext:
        async def fence(conn: Any) -> None:
            await self._store.require_turn(turn.of, turn.turn_no, conn=conn)

        return ToolCallContext(
            plane=self._access.plane,
            chat=self._chat,
            tenant_id=turn.tenant_id,
            member_id=turn.member_id,
            agent_id=turn.agent_id,
            base=base,
            nonce=ids.setup_change_nonce(turn.workflow_id, call_id),
            fence=fence,
        )

    async def _assistant_tool(self, turn: SetupTurnRef, call: dict[str, Any]) -> dict[str, Any]:
        # The draft as the model last knew it: what the step was shown, or what an earlier
        # call of the same step made of it.
        base = None
        for message in self._this_turn(await self._store.messages(turn.of)):
            base = message.body.get("base") or base
        ctx = self._tool_context(turn, base, call["id"])
        done = await run_tool(ctx, call.get("name", ""), call.get("input"))
        body = {"content": done.text, "is_error": done.is_error}
        return body | {k: v for k, v in (("card", done.card), ("base", done.base)) if v}

    async def _try_tool(self, turn: SetupTurnRef, call: dict[str, Any]) -> dict[str, Any]:
        name, given = call.get("name", ""), call.get("input")
        if name == HAND_OFF_TOOL:
            return {"content": TRY_NOT_HANDED, "is_error": False}
        mine = self._this_turn(await self._store.messages(turn.of))
        ctx, agent = await self._try_context(turn, mine)
        kind, problem = await self._agents.judge(ctx, agent, name, given)
        if problem or not kind:
            return {"content": problem or "There is no such tool.", "is_error": True}
        if kind == ASK_KIND:
            return {"content": TRY_NOT_ASKED, "is_error": False}
        if kind == ROLLOUT_KIND:
            return {"content": TRY_NOT_LISTED, "is_error": False}
        if kind != READ_KIND:
            return {"content": TRY_NOT_WRITTEN, "is_error": False}
        text, is_error, citations = await self._agents.draft_read(
            ctx,
            agent,
            ToolCall(call["id"], name, given),
            len(self._citations(mine)) + 1,
            ids.audit_tool_call_key(turn.workflow_id, call["id"]),
        )
        return {
            "content": text,
            "is_error": is_error,
            "citations": [[c.marker, c.scope, c.page_id] for c in citations],
        }

    # --- trying the draft --------------------------------------------------------------------

    @staticmethod
    def _this_turn(messages: list[SetupMessage]) -> list[SetupMessage]:
        """This turn's messages. A turn begun again answers the message of the failed one, so
        they start at the last thing the person wrote or the last card they used."""
        starts = [i for i, m in enumerate(messages) if m.role in (PERSON, CARD)]
        return messages[starts[-1] :] if starts else []

    async def _try_context(
        self, turn: SetupTurnRef, mine: list[SetupMessage]
    ) -> tuple[TurnContext, AgentVersion]:
        """The version the question was put to, checked again for this person, as it was when it
        was checked."""
        if not mine:
            raise TurnMoved()
        version = mine[0].body["version"]
        record = await self._access.plane.version_to_try(
            turn.tenant_id, turn.member_id, turn.agent_id, version
        )
        ctx = TurnContext(
            tenant_id=turn.tenant_id,
            agent_id=turn.agent_id,
            agent_version=version,
            requester_user_id=turn.member_id,
            channel="setup",
            thread_ts=str(turn.turn_no),
            channel_kind="im",
        )
        return ctx, record.agent()

    @staticmethod
    def _citations(messages: list[SetupMessage]) -> list[Citation]:
        return [Citation(*c) for m in messages for c in m.body.get("citations", [])]

    # --- the end of a turn -------------------------------------------------------------------

    @activity.defn(name="finish_setup_turn")
    async def finish_setup_turn(self, turn: SetupTurnRef, state: str) -> None:
        """Let the person write again, or go on with a card they used meanwhile. A turn that
        already ended is left as it is."""
        self._log("finish_setup_turn", turn, state=state)
        await self._store.finish(turn.of, turn.turn_no, state, self._clock())
        await self._chat.answer_waiting_card(turn.tenant_id, turn.member_id)
