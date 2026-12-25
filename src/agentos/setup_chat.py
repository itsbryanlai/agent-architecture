"""Setting an agent up by conversation: what the console's page calls, and the rules the
worker shares with it.

``SetupChat`` holds no text of its own and calls no model: it stores the person's message,
starts the turn that answers it, and reads what was written. Who may do that is decided by
``SetupAccess`` through ``ControlPlane``, on every call here and again in the worker before
each model step and inside each tool. ``SetupLimits`` reads what setup has cost this month,
whether or not the organisation has a budget.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Literal

from agentos import ids
from agentos.agent_store import (
    DRAFT,
    AgentStoreError,
    AgentVersionRecord,
    live_version,
    open_version,
)
from agentos.budgets import TENANT, BudgetGuard
from agentos.config import SETUP_ID
from agentos.control import ADMIN, CREATOR, ControlPlane, RoleForbidden
from agentos.setup_errors import (
    BUDGET,
    MEMBER,
    ORGANISATION,
    SPEND_UNKNOWN,
    TURNED_OFF,
    SetupPaused,
    SetupRefused,
)
from agentos.setup_store import (
    ASSISTANT,
    FAILED,
    GIVE_UP_AFTER,
    PERSON,
    TALK,
    TOOL,
    TRY,
    WAITING,
    WORKING,
    Conversation,
    SetupMessage,
    SetupStore,
    SetupThread,
    SetupTurnRef,
)
from agentos.switches import ALL_AGENTS, SwitchState, SwitchStore, read_state
from agentos.usage import UsageStore, month_bounds, utcnow

log = logging.getLogger("agentos.setup_chat")

MAX_TEXT = 4000
MAX_CARD_ITEMS = 25
MAX_UNFINISHED = 10
# A turn whose workflow never began is started again after this long.
START_AGAIN_AFTER = timedelta(seconds=15)

FAILED_TEXT = "That didn't work. Try again."
ALL_OFF_TEXT = "An admin has turned all agents off, so setup is paused until they are back on."
NO_CARD_TEXT = "That button doesn't belong to this conversation any more. Reload the page."

PLACEHOLDER_NAME = "New agent"
DEFAULT_MAX_STEPS = 8


def instructions(name: str, helps_with: str) -> str:
    """The instructions of an agent set up by conversation, which its approver reads."""
    about = f" You help people in this organisation with: {helps_with}" if helps_with else ""
    return (
        f"You are {name}.{about}\n\n"
        "Answer from the documents you were given. When they don't answer the question, say "
        "so and don't guess. Keep answers short and plain."
    )


def first_definition() -> dict[str, Any]:
    """What an agent is before its creator has said anything about it. Who may use it is a
    proposal: the creator and the approver see it before it is turned on."""
    return {
        "name": PLACEHOLDER_NAME,
        "description": "",
        "system_prompt": instructions(PLACEHOLDER_NAME, ""),
        "max_steps": DEFAULT_MAX_STEPS,
        "actions": [],
        "audience": {"channels": [], "dm": "everyone", "guests": False},
    }


class SetupAccess:
    """Whether a person may set this agent up now. Nothing is remembered between calls."""

    def __init__(self, plane: ControlPlane, switches: SwitchStore):
        self.plane = plane
        self._switches = switches

    async def require_builder(self, tenant_id: str, member_id: str) -> None:
        if await self.plane.role_of(tenant_id, member_id) not in (ADMIN, CREATOR):
            raise RoleForbidden(f"'{member_id}' may not do this in tenant '{tenant_id}'")
        if (await read_state(self._switches, tenant_id)).of(ALL_AGENTS) is not None:
            raise SetupRefused(ALL_OFF_TEXT)

    async def require(self, tenant_id: str, member_id: str, agent_id: str) -> None:
        """An admin, or the agent's creator, while agents are on."""
        await self.plane.require_agent_editor(tenant_id, member_id, agent_id)
        await self.require_builder(tenant_id, member_id)

    async def require_in(self, conn: Any, tenant_id: str, member_id: str, agent_id: str) -> None:
        """``require`` inside a unit of work. A change of role and a switch take its lock too,
        so neither can come between this and the write."""
        await self.plane.require_agent_editor_in(conn, tenant_id, member_id, agent_id)
        off = SwitchState(tenant_id, tuple(await self._switches.list(tenant_id, conn=conn)))
        if off.of(ALL_AGENTS) is not None:
            raise SetupRefused(ALL_OFF_TEXT)


class SetupLimits:
    """The month's spend on setup, against the organisation's and the person's limit."""

    def __init__(
        self,
        usage: UsageStore,
        store: SetupStore,
        budgets: BudgetGuard,
        org_limit: Decimal,
        person_limit: Decimal,
        clock: Callable[[], datetime] = utcnow,
    ):
        self._usage = usage
        self._store = store
        self._budgets = budgets
        self._org_limit = org_limit
        self._person_limit = person_limit
        self._clock = clock

    async def check(self, tenant_id: str, member_id: str, has_agent: bool = True) -> None:
        """``SetupPaused`` when a limit is reached, or when what was spent is not known.
        ``has_agent`` is False before the first message has made one."""
        start, end, _ = month_bounds(None, self._clock())
        spent, unpriced = Decimal(0), 0
        for group in await self._usage.month_totals(tenant_id, start):
            if group.agent_id == SETUP_ID:
                spent += group.cost
                unpriced += group.unpriced_calls
        mine, mine_unpriced = await self._store.member_spend(tenant_id, member_id, start)
        if not (self._org_limit and self._person_limit):
            reached = TURNED_OFF
        elif unpriced or mine_unpriced:
            reached = SPEND_UNKNOWN
        elif spent >= self._org_limit:
            reached = ORGANISATION
        elif mine >= self._person_limit:
            reached = MEMBER
        else:
            stopped = await self._budgets.stopped_by(tenant_id, SETUP_ID)
            if stopped is None:
                return
            reached = BUDGET if stopped == TENANT else SPEND_UNKNOWN
        log.info("setup paused tenant_id=%s limit=%s", tenant_id, reached)
        raise SetupPaused(reached, f"{end.day} {end:%B}", has_agent)


@dataclass(frozen=True)
class CardItem:
    """One thing a person chose on a card."""

    id: str
    name: str


@dataclass(frozen=True)
class SetupLine:
    """One thing the page shows: words, a card, or an answer with its sources."""

    seq: int
    who: str
    text: str = ""
    card: dict[str, Any] | None = None
    card_ref: str | None = None
    outcome: dict[str, Any] | None = None
    sources: list[dict[str, str]] = field(default_factory=list)
    at: datetime | None = None


@dataclass(frozen=True)
class SetupView:
    """What the page shows of one thread. ``last_seq`` is what to read after next."""

    agent_id: str | None
    state: str
    lines: list[SetupLine]
    last_seq: int
    # Said when the turn failed; ``resend`` answers the same message.
    problem: str | None = None
    # Why a message would be refused now, when setup is paused.
    paused: str | None = None


@dataclass(frozen=True)
class UnfinishedSetup:
    """An agent this person began to set up by conversation and has not sent for turning on."""

    agent_id: str
    name: str
    last_at: datetime


def reply_text(message: SetupMessage) -> str:
    blocks = message.body.get("content", [])
    return "\n\n".join(b["text"] for b in blocks if b.get("type") == "text" and b["text"].strip())


def _line(message: SetupMessage) -> SetupLine | None:
    body = message.body
    if message.role == PERSON:
        return SetupLine(message.seq, PERSON, body["text"], at=message.at)
    if message.role == ASSISTANT:
        text = reply_text(message)
        if not text:
            return None
        return SetupLine(
            message.seq, ASSISTANT, text, sources=body.get("sources", []), at=message.at
        )
    if not body.get("card"):
        return None
    return SetupLine(
        message.seq,
        TOOL,
        card=body["card"],
        card_ref=message.tool_ref,
        outcome=body.get("outcome"),
        at=message.at,
    )


class SetupChat:
    """The page's functions. ``member_id`` is the signed-in person, from their session."""

    def __init__(
        self,
        access: SetupAccess,
        store: SetupStore,
        limits: SetupLimits,
        start_turn: Callable[[SetupTurnRef], Awaitable[None]],
        clock: Callable[[], datetime] = utcnow,
    ):
        self._access = access
        self._store = store
        self._limits = limits
        # Starts one turn's workflow; a turn already started, or already over, is left alone.
        self._start_turn = start_turn
        self._clock = clock
        self._retried: dict[str, datetime] = {}

    async def offered(self, tenant_id: str, member_id: str, installing: bool = False) -> bool:
        """Whether this person can begin a setup by conversation now. Where not, the console
        leads to the ordinary pages. ``installing``: the person is an admin by an install that
        was just made, which their role may not show yet. Not where it cannot be told."""
        try:
            if installing:
                await self._limits.check(tenant_id, member_id, has_agent=False)
                return True
            return await self._why_paused(tenant_id, member_id, has_agent=False) is None
        except (RoleForbidden, SetupRefused):
            return False
        except Exception as err:  # noqa: BLE001 - no page fails for want of this answer
            log.warning(
                "cannot tell whether setup is offered tenant=%s error=%s",
                tenant_id,
                type(err).__name__,
            )
            return False

    async def begun(self, tenant_id: str, member_id: str, agent_id: str) -> bool:
        """Whether this person has a conversation about the agent."""
        return await self._store.get(SetupThread(tenant_id, agent_id, member_id)) is not None

    async def open(
        self, tenant_id: str, member_id: str, agent_id: str | None = None, thread: str = TALK
    ) -> SetupView:
        """The person's conversation about an agent, or the empty one a new agent starts
        with. Opening creates nothing."""
        if agent_id is None:
            paused = await self._why_paused(tenant_id, member_id, has_agent=False)
            return SetupView(None, WAITING, [], 0, paused=paused)
        return await self.read(tenant_id, member_id, agent_id, thread=thread)

    async def unfinished(self, tenant_id: str, member_id: str) -> list[UnfinishedSetup]:
        """The setups this person began and may go on with, the last changed first."""
        plane = self._access.plane
        theirs = {a.agent_id for a in await plane.list_agents(tenant_id, member_id)}
        found: list[UnfinishedSetup] = []
        for agent_id, last_at in await self._store.talks(tenant_id, member_id):
            if agent_id not in theirs:
                continue
            record = open_version(await plane.versions(tenant_id, member_id, agent_id))
            if record is not None and record.status == DRAFT:
                found.append(UnfinishedSetup(agent_id, record.agent().name, last_at))
                if len(found) == MAX_UNFINISHED:
                    break
        return found

    async def send(
        self,
        tenant_id: str,
        member_id: str,
        text: str,
        request_id: str,
        agent_id: str | None = None,
        after: int = 0,
    ) -> SetupView:
        """Say something to the setup assistant. With no ``agent_id`` the agent is created as
        a draft with this first message, once per ``request_id``; other words with the same
        one go on in that agent's conversation. ``SetupBusy`` while anything this person wrote
        is being answered, ``SetupPaused`` over a limit: nothing is stored."""
        text = self._checked(text)
        if agent_id is not None:
            thread = SetupThread(tenant_id, agent_id, member_id)
            await self._access.require(tenant_id, member_id, agent_id)
            return await self._say(thread, text, request_id, after)
        await self._access.require_builder(tenant_id, member_id)
        thread = SetupThread(
            tenant_id, ids.setup_agent_id(tenant_id, member_id, request_id), member_id
        )
        if await self._store.get(thread) is None:
            await self._limits.check(tenant_id, member_id, has_agent=False)
            begun: list[Conversation] = []

            async def first_message(conn: Any) -> None:
                row, _ = await self._store.begin(
                    thread,
                    ids.setup_request_key(request_id, text),
                    {"text": text},
                    self._clock(),
                    conn,
                )
                begun.append(row)

            try:
                await self._access.plane.add_agent(
                    tenant_id,
                    member_id,
                    thread.agent_id,
                    first_definition(),
                    request_id,
                    within=first_message,
                )
            except AgentStoreError:
                # The same request arrived twice at once, and the other one made the agent.
                if await self._store.get(thread) is None:
                    raise
            else:
                await self._start(thread, begun[0])
                return await self._view(thread, after)
        return await self._say(thread, text, request_id, after)

    async def ask_draft(
        self,
        tenant_id: str,
        member_id: str,
        agent_id: str,
        question: str,
        request_id: str,
        after: int = 0,
    ) -> SetupView:
        """Put one question to the draft itself, or to the published version when there is no
        draft. It answers with that version's access, and writes and posts nothing."""
        question = self._checked(question)
        await self._access.require(tenant_id, member_id, agent_id)
        record = await self.current(tenant_id, member_id, agent_id)
        await self._access.plane.version_to_try(tenant_id, member_id, agent_id, record.version)
        thread = SetupThread(tenant_id, agent_id, member_id, TRY)
        return await self._say(thread, question, request_id, after, version=record.version)

    async def read(
        self, tenant_id: str, member_id: str, agent_id: str, after: int = 0, thread: str = TALK
    ) -> SetupView:
        """What was written after ``after``. A turn whose workflow is missing is started
        again, and one that never ended is closed, so no page waits for ever."""
        await self._access.plane.require_agent_editor(tenant_id, member_id, agent_id)
        where = SetupThread(tenant_id, agent_id, member_id, thread)
        row = await self._store.get(where)
        if row is not None and row.state != WORKING and row.card_waiting:
            await self.answer_waiting_card(tenant_id, member_id)
        elif row is not None and row.state == WORKING:
            now = self._clock()
            if now - row.turn_at >= GIVE_UP_AFTER:
                await self._store.finish(where, row.turn_no, FAILED, now)
            elif now - row.turn_at >= START_AGAIN_AFTER:
                await self._start_again(where, row, now)
        return await self._view(where, after)

    async def resend(
        self, tenant_id: str, member_id: str, agent_id: str, after: int = 0, thread: str = TALK
    ) -> SetupView:
        """Answer the message a failed turn left unanswered. Does nothing when none did."""
        await self._access.require(tenant_id, member_id, agent_id)
        await self._limits.check(tenant_id, member_id)
        where = SetupThread(tenant_id, agent_id, member_id, thread)
        row = await self._store.begin_again(where, self._clock())
        if row is not None:
            await self._start(where, row)
        return await self._view(where, after)

    async def start_again(self, tenant_id: str, member_id: str, agent_id: str) -> SetupView:
        """Delete this person's conversation and their questions to the draft. The draft
        stays as it is, and a turn that is still running changes nothing more."""
        await self._access.plane.require_agent_editor(tenant_id, member_id, agent_id)
        for name in (TRY, TALK):
            await self._store.clear(
                SetupThread(tenant_id, agent_id, member_id, name), self._clock()
            )
        return await self._view(SetupThread(tenant_id, agent_id, member_id), 0)

    async def record_card(
        self,
        tenant_id: str,
        member_id: str,
        agent_id: str,
        card_ref: str,
        choice: Literal["chosen", "declined"],
        items: Sequence[CardItem] = (),
        after: int = 0,
        waiting: Sequence[CardItem] = (),
    ) -> SetupView:
        """Remember what the person did with a card, after the route behind it did its work,
        and let the assistant go on, once for each card. ``waiting`` was chosen and is not in
        the draft, because something has to be answered first. The first record of a card stands.
        While a turn of this person runs, the card waits for it. While setup is paused the
        outcome is kept for the next message and the view says why. The card's own line comes
        first in the view, also when it is not after ``after``."""
        await self._access.plane.require_agent_editor(tenant_id, member_id, agent_id)
        thread = SetupThread(tenant_id, agent_id, member_id)
        paused = await self._why_paused(tenant_id, member_id)

        def kept(chosen: Sequence[CardItem]) -> list[dict[str, str]]:
            return [{"id": i.id[:200], "name": i.name[:200]} for i in chosen[:MAX_CARD_ITEMS]]

        outcome: dict[str, Any] = {"choice": choice, "items": kept(items)}
        if waiting:
            outcome["waiting"] = kept(waiting)
        settled = (
            await self._store.settle_card(
                thread,
                card_ref,
                outcome,
                self._clock(),
                answer=paused is None,
            )
            if choice in ("chosen", "declined")
            else None
        )
        if settled is None:
            raise SetupRefused(NO_CARD_TEXT)
        message, row = settled
        if row is not None:
            await self._start(thread, row)
        view = await self._view(thread, after)
        card = _line(message)
        assert card is not None
        return replace(view, lines=[card, *(x for x in view.lines if x.seq != card.seq)])

    async def answer_waiting_card(self, tenant_id: str, member_id: str) -> None:
        """Start the turn of a card this person used while another turn ran, if one waits."""
        begun = await self._store.begin_waiting_card(tenant_id, member_id, self._clock())
        if begun is not None:
            await self._start(*begun)

    async def current(self, tenant_id: str, member_id: str, agent_id: str) -> AgentVersionRecord:
        """The version a conversation is about: the open one, else the published one."""
        rows = await self._access.plane.versions(tenant_id, member_id, agent_id)
        record = open_version(rows) or live_version(rows)
        if record is None:
            raise AgentStoreError("This agent has no version to work on.")
        return record

    # --- turns -----------------------------------------------------------------------

    @staticmethod
    def _checked(text: str) -> str:
        text = text.strip()
        if not text:
            raise SetupRefused("Write a message first.")
        if len(text) > MAX_TEXT:
            raise SetupRefused(f"A message can be at most {MAX_TEXT} characters.")
        return text

    async def _say(
        self, thread: SetupThread, text: str, request_id: str, after: int, **more: Any
    ) -> SetupView:
        key = ids.setup_request_key(request_id, text)
        if await self._store.find(thread, key) is None:
            await self._limits.check(thread.tenant_id, thread.member_id)
            row, began = await self._store.begin(thread, key, {"text": text, **more}, self._clock())
            if began:
                await self._start(thread, row)
        return await self._view(thread, after)

    @staticmethod
    def _ref(thread: SetupThread, row: Conversation) -> SetupTurnRef:
        return SetupTurnRef(*thread.key, started=row.started, turn_no=row.turn_no)

    async def _start(self, thread: SetupThread, row: Conversation) -> None:
        try:
            await self._start_turn(self._ref(thread, row))
        except Exception as err:  # noqa: BLE001 - the page offers to try again
            log.warning(
                "setup turn did not start tenant_id=%s agent_id=%s error_type=%s",
                thread.tenant_id,
                thread.agent_id,
                type(err).__name__,
            )
            await self._store.finish(thread, row.turn_no, FAILED, self._clock())

    async def _start_again(self, thread: SetupThread, row: Conversation, now: datetime) -> None:
        """Ask Temporal for the turn's workflow, at most once in 15 seconds from this process.
        The ID is the turn's own, so one that is running, or has run, is never run twice."""
        ref = self._ref(thread, row)
        self._retried = {k: at for k, at in self._retried.items() if now - at < START_AGAIN_AFTER}
        if ref.workflow_id in self._retried:
            return
        self._retried[ref.workflow_id] = now
        try:
            await self._start_turn(ref)
        except Exception as err:  # noqa: BLE001 - a later read tries again
            log.warning(
                "setup turn not started again tenant_id=%s agent_id=%s error_type=%s",
                thread.tenant_id,
                thread.agent_id,
                type(err).__name__,
            )

    async def _why_paused(
        self, tenant_id: str, member_id: str, has_agent: bool = True
    ) -> str | None:
        try:
            await self._access.require_builder(tenant_id, member_id)
            await self._limits.check(tenant_id, member_id, has_agent)
        except SetupRefused as err:
            return str(err)
        return None

    async def _view(self, thread: SetupThread, after: int) -> SetupView:
        # The state is read first: news written in between is shown now or on the next read.
        row = await self._store.get(thread)
        messages = await self._store.messages(thread, after)
        # A card that waits is about to be answered, so the page keeps reading.
        state = WAITING if row is None else WORKING if row.card_waiting else row.state
        return SetupView(
            thread.agent_id,
            state,
            [line for m in messages if (line := _line(m)) is not None],
            messages[-1].seq if messages else after,
            problem=FAILED_TEXT if state == FAILED else None,
            paused=None
            if state == WORKING
            else await self._why_paused(thread.tenant_id, thread.member_id),
        )
