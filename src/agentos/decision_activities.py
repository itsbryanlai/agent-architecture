"""The steps round the search for what a decision affects: taking the thread, reading it, asking
its question and posting the list. ``workflows.rollout`` calls them in turn.

Rules kept here, besides those of ``rollout_activities``:

* A run acts for the person who asked. Before the question, at their answer and before each part
  of the list, Slack is asked whether they may still use the agent there, as it is live now.
* Only what people wrote who may use the agent counts, up to the message that asked, and a thread
  that can't be read to its end is not used at all.
* A post goes out once. Where nobody can tell whether it did, it is not sent again.
* The end of a run is said once, in its question or in one line, also when the agent is off.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, replace
from datetime import timedelta

from temporalio import activity
from temporalio.exceptions import ApplicationError

from agentos import decision_thread, ids
from agentos import decision_words as words
from agentos import rollout_store as rows
from agentos.agent_health import agent_unavailable_text
from agentos.audience import PAUSED as PAUSED_HERE
from agentos.audience import effective_audience, paused_text, person_refusal
from agentos.decision_thread import NO_MODEL, NOT_CLEAR, SOMEONE, Said, Thread, Understood
from agentos.finding import Decision
from agentos.models import TurnContext
from agentos.rollout_activities import (
    ACTION_OFF,
    BUDGET,
    CLOSED,
    NO_ACCESS,
    NO_BUDGET,
    NOT_LIVE,
    PAUSED,
    TRIES,
    FindRef,
    RolloutActivities,
    _again,
    _attempt,
    _NotOpened,
    _Now,
    _step,
    _Stop,
)
from agentos.rollout_store import Rollout
from agentos.slack_client import (
    SLACKBOT,
    SlackHistoryUnavailable,
    SlackLookupError,
    SlackUser,
    ThreadMessage,
)
from agentos.switches import agent_off_text
from agentos.workflows import MAX_TOKENS_STOP

log = logging.getLogger("agentos.rollouts")

READ_LIMIT = timedelta(minutes=15)
# How far Slack's clock may be behind ours when a post is looked for.
CLOCK_SLACK = timedelta(minutes=1)
# More documents than a run opens.
ALL_PAGES = 1000

# Why a run ends without a list, besides ``ENDINGS``.
EXPIRED = "Expired"
FAILED = "Failed"
CUT_OFF = "CutOff"  # it failed while the list was posted
LISTED = "Listed"

_ANSWER_KIND = "decision"  # of the row that holds what was typed in the form


@dataclass
class RolloutStart:
    """The tag a run answers: where, who and which message, never its words."""

    ctx: TurnContext
    conversation_id: str
    event_id: str


@dataclass
class Began:
    """What the thread said to a new run. ``other`` is the run it replaced or waits behind."""

    outcome: str
    other: str = ""


@dataclass
class ReadStep:
    """``left`` when more of the thread is to be read, after ``wait_seconds``."""

    left: bool = False
    wait_seconds: int = 0


def _ended(code: str) -> ApplicationError:
    return ApplicationError("the run may not go on", type=code, non_retryable=True)


async def _nothing() -> None:
    """What stops a line that says a run has ended: nothing."""


class DecisionActivities(RolloutActivities):
    """The steps of a run, its search included."""

    def all(self) -> list:
        return [
            *super().all(),
            self.begin_rollout,
            self.say_busy,
            self.close_question,
            self.read_thread,
            self.understand_decision,
            self.ask_decision,
            self.check_question,
            self.take_answer,
            self.post_list,
            self.end_rollout,
        ]

    # --- the thread ------------------------------------------------------------------------------

    @activity.defn(name="begin_rollout")
    async def begin_rollout(self, ref: FindRef, start: RolloutStart) -> Began:
        """Take the thread, with the words of the person who asked."""
        async with _step(ref):
            turn, ctx = self.turn, start.ctx
            turn.registry.get(ref.tenant_id)
            said = await turn.history.message(
                ref.tenant_id, start.conversation_id, f"{start.event_id}:user"
            )
            inbound = await turn.content.get_inbound(ref.tenant_id, start.event_id) or {}
            now = turn.clock()
            thread = Thread(inbound.get("ts") or "", ctx.channel_kind)
            if not thread.tag_ts:  # nobody can say where the thread ended when it was asked
                thread = replace(thread, complete=True, why=NO_MODEL)
            claimed = await self._store.claim(
                Rollout(
                    ref.tenant_id,
                    ref.rollout_id,
                    ctx.agent_id,
                    now,
                    now,
                    requester_user_id=ctx.requester_user_id,
                    channel=ctx.channel,
                    thread_ts=ctx.thread_ts,
                    event_key=start.event_id,
                    asked_text="\n".join(b["text"] for b in said or [] if b.get("type") == "text"),
                    thread=thread,
                )
            )
            log.info(
                "run began tenant_id=%s rollout_id=%s outcome=%s",
                ref.tenant_id,
                ref.rollout_id,
                claimed.outcome,
            )
            return Began(claimed.outcome, claimed.other.rollout_id if claimed.other else "")

    @activity.defn(name="say_busy")
    async def say_busy(self, ref: FindRef, start: RolloutStart, other: str) -> bool:
        """Tell the thread that another run works there, and for whom. False when that run is
        over by now, so that the thread is free."""
        async with _step(ref):
            run = await self._store.get(ref.tenant_id, other)
            ctx = start.ctx
            if run is None or run.state not in (*rows.OPEN_STATES, rows.POSTING):
                return False
            if await self.turn.agent_refusal(ref.tenant_id, ctx.agent_id):
                return True
            name = await self._name(ref.tenant_id, run.requester_user_id)
            mine = replace(
                run,
                rollout_id=ref.rollout_id,
                channel=ctx.channel,
                thread_ts=ctx.thread_ts,
                created_at=activity.info().scheduled_time,
            )
            await self._post(mine, ids.rollout_notice_key(ref.rollout_id), words.busy(name))
            return True

    @activity.defn(name="read_thread")
    async def read_thread(self, ref: FindRef) -> ReadStep:
        """One page of the thread, up to the message that asked."""
        async with _step(ref):
            now = await self._begin(ref, (rows.READING,))
            run, thread = now.run, now.run.thread or Thread()
            if thread.complete:
                return ReadStep()
            left = (run.created_at + READ_LIMIT - self.turn.clock()).total_seconds()
            slack = self.turn.registry.get(ref.tenant_id).slack
            try:
                if left <= 0:
                    return await self._give_up(run, thread, decision_thread.TOO_SLOW)
                page = await slack.thread_page(
                    run.channel, run.thread_ts, thread.tag_ts, run.thread_cursor
                )
            except SlackHistoryUnavailable:
                return await self._give_up(run, thread, decision_thread.REFUSED)
            except SlackLookupError as err:
                if not err.transient:
                    return await self._give_up(run, thread, decision_thread.REFUSED)
                if _attempt() < TRIES:
                    raise _wait_for(err) from None
                return await self._give_up(run, thread, decision_thread.TOO_SLOW)
            if page.retry_after is not None:
                if page.retry_after >= left:
                    return await self._give_up(run, thread, decision_thread.TOO_SLOW)
                return ReadStep(True, max(1, math.ceil(page.retry_after)))
            thread = await self._with_messages(now, thread, page.messages)
            if decision_thread.too_long(thread):
                return await self._give_up(run, thread, decision_thread.TOO_LONG)
            thread = replace(thread, complete=page.next_cursor is None)
            stored = await self._store.read_on(run, thread, page.next_cursor)
            return ReadStep(left=not (stored and thread.complete))

    async def _give_up(self, run: Rollout, thread: Thread, why: str) -> ReadStep:
        """Half a thread may say the opposite of the whole, so nothing of it is used."""
        thread = replace(thread, complete=True, why=why, messages=(), left_out=())
        return ReadStep(left=not await self._store.read_on(run, thread, None))

    async def _with_messages(
        self, now: _Now, thread: Thread, page: Iterable[ThreadMessage]
    ) -> Thread:
        tenant_id, run = now.tenant_id, now.run
        config = self.turn.registry.get(tenant_id).config
        published = {}
        if now.agent.audience is None:
            published = await self.turn.agents.published_all(tenant_id)
        guests = effective_audience(now.agent, config, published).guests
        known = {said.ts for said in thread.messages}
        messages, left_out, seen = list(thread.messages), list(thread.left_out), thread.seen
        for message in page:
            # Slack gives the thread's first message again on later pages.
            again = run.thread_cursor is not None and message.ts == run.thread_ts
            if again or message.ts in known or message.ts == thread.tag_ts:
                continue
            if not decision_thread.is_kept(message) or message.user == SLACKBOT:
                continue
            user = await self._user(tenant_id, message.user)
            if user is not None and user.is_bot:
                continue
            seen += 1
            if user is None or person_refusal(user, config.slack_team_id, guests):
                left_out.append(message.user)
                continue
            known.add(message.ts)
            text = await self._plain(tenant_id, message.text)
            if text.strip():
                name = user.display_name or SOMEONE
                messages.append(Said(message.ts, message.user, name, text))
        return replace(
            thread,
            messages=tuple(messages),
            left_out=tuple(dict.fromkeys(left_out)),
            seen=seen,
        )

    async def _user(self, tenant_id: str, user_id: str) -> SlackUser | None:
        """Who that is, or None when Slack doesn't say."""
        try:
            return await self.turn.audience.directory(tenant_id).user(user_id)
        except SlackLookupError as err:
            if err.transient and _attempt() < TRIES:
                raise _wait_for(err) from None
            return None

    async def _name(self, tenant_id: str, user_id: str) -> str:
        user = await self._user(tenant_id, user_id)
        return (user and user.display_name) or SOMEONE

    async def _plain(self, tenant_id: str, text: str) -> str:
        named = dict.fromkeys(decision_thread.people_named(text))
        names = {user_id: await self._name(tenant_id, user_id) for user_id in named}
        return decision_thread.plain_words(text, names)

    # --- the decision --------------------------------------------------------------------------

    @activity.defn(name="understand_decision")
    async def understand_decision(self, ref: FindRef) -> bool:
        """Whether the thread says what changes. If so the search may begin; else the run waits
        for the answer to its question."""
        async with _step(ref):
            now = await self._begin(ref, (rows.READING, rows.WAITING, rows.FINDING))
            run = now.run
            if run.state != rows.READING:  # an earlier attempt got here
                return run.state == rows.FINDING
            thread = run.thread or Thread()
            asked = Said(
                thread.tag_ts,
                run.requester_user_id,
                await self._name(ref.tenant_id, run.requester_user_id),
                await self._plain(ref.tenant_id, run.asked_text),
            )
            messages = (*thread.messages, asked)
            understood, why = Understood(), thread.why or NOT_CLEAR
            try:
                step = await self._call(
                    now,
                    "understand",
                    decision_thread.thread_data(messages),
                    decision_thread.UNDERSTAND_PROMPT,
                    (rows.READING,),
                )
                if step.stop_reason != MAX_TOKENS_STOP:
                    understood = decision_thread.read_understood(
                        step.reply_text or "", len(messages)
                    )
            except _Stop as err:
                if err.code == BUDGET:
                    raise _ended(NO_BUDGET) from None
                why = thread.why or NO_MODEL
            except _NotOpened:
                why = thread.why or NO_MODEL
            clock = self.turn.clock()
            decision = understood.decision
            if decision is None or thread.why:
                draft = understood.draft if decision is None else decision.changes[0]
                asking = replace(thread, messages=(), why=why, draft=draft)
                await self._store.move(run, rows.WAITING, clock, thread=asking)
                return False
            by = tuple(dict.fromkeys(messages[number - 1].name for number in understood.messages))
            known = replace(thread, messages=(), said_by=by)
            await self._store.move(run, rows.FINDING, clock, decision, known)
            return True

    async def _may_go_on(self, ref: FindRef, states: tuple[str, ...]) -> _Now:
        """``_begin``, and Slack says that the person may still use the agent there."""
        now = await self._begin(ref, states)
        run, thread = now.run, now.run.thread or Thread()
        ctx = TurnContext(
            tenant_id=run.tenant_id,
            agent_id=run.agent_id,
            agent_version=now.agent.version,
            requester_user_id=run.requester_user_id,
            channel=run.channel,
            thread_ts=run.thread_ts,
            channel_kind=thread.channel_kind,
        )
        decision = await self.turn.audience_decision(ctx, now.agent)
        if not decision.allowed:
            raise _ended(PAUSED if decision.reason == PAUSED_HERE else NO_ACCESS)
        return now

    # --- the question ----------------------------------------------------------------------------

    @activity.defn(name="ask_decision")
    async def ask_decision(self, ref: FindRef) -> None:
        """Post the question. When nobody can tell whether it landed, the run waits all the
        same, so that its button works if it is there."""
        async with _step(ref):
            states = (rows.WAITING,)
            run = (await self._begin(ref, states)).run
            name = await self._name(ref.tenant_id, run.requester_user_id)
            asked = words.question(ref.rollout_id, run.thread or Thread(why=NOT_CLEAR), name)

            async def check() -> None:
                await self._may_go_on(ref, states)

            await self._post(
                run, ids.rollout_question_key(ref.rollout_id), asked.text, asked.blocks, check
            )
            # A run that replaced this one meanwhile may have found no question to close.
            await self._store.step(ref.tenant_id, ref.rollout_id, self.turn.clock(), states)

    @activity.defn(name="check_question")
    async def check_question(self, ref: FindRef) -> None:
        """Whether the question may stay open."""
        async with _step(ref):
            await self._may_go_on(ref, (rows.WAITING,))

    @activity.defn(name="take_answer")
    async def take_answer(self, ref: FindRef, answer_id: str) -> bool:
        """Take the values typed in the form as the decision. False when the row holds none."""
        async with _step(ref):
            run = (await self._begin(ref, (rows.WAITING, rows.FINDING))).run
            content, clock = self.turn.content, self.turn.clock
            row = await content.get_inbound(ref.tenant_id, answer_id) or {}
            if run.state == rows.WAITING:
                decision = _answer(run, row)
                if decision is None:
                    return False
                run = (await self._may_go_on(ref, (rows.WAITING,))).run
                known = replace(run.thread or Thread(), typed=True, left_out=(), draft=None)
                run = await self._store.move(run, rows.FINDING, clock(), decision, known)
            if row.get("fields"):
                stub = {k: v for k, v in row.items() if k != "fields"} | {"consumed": True}
                await content.consume_inbound(ref.tenant_id, answer_id, stub, clock())
            assert run.decision is not None
            await self._redraw(run, words.answered(run.decision))
            return True

    @activity.defn(name="close_question")
    async def close_question(self, ref: FindRef, replaced: str) -> None:
        """Take the button off the question of a run that this one replaced."""
        async with _step(ref):
            run = await self._store.get(ref.tenant_id, replaced)
            if run is not None and run.decision is None:
                await self._redraw(run, words.REPLACED)

    async def _redraw(self, run: Rollout, text: str) -> bool:
        """The question of ``run`` as plain words, without a button. False: it has none."""
        key = ids.slack_post_write_key(ids.rollout_question_key(run.rollout_id))
        ts = await self.turn.writes.result(run.tenant_id, key)
        if ts is None:
            return False
        slack = self.turn.registry.get(run.tenant_id).slack
        await slack.update_message(run.channel, ts, text, [words.section(text)])
        return True

    # --- the list and the end ----------------------------------------------------------------------

    @activity.defn(name="post_list")
    async def post_list(self, ref: FindRef) -> int:
        """Post the list, each of its messages once. Returns how many there are."""
        async with _step(ref):
            now = await self._begin(ref, (rows.FOUND, rows.POSTING))
            run, store = now.run, self._store
            if run.state == rows.FOUND:
                run = (await self._may_go_on(ref, (rows.FOUND,))).run
                run = await store.move(run, rows.POSTING, self.turn.clock())
            assert run.decision is not None and run.coverage is not None
            opened = [
                page
                for state in (rows.JUDGED, rows.TO_JUDGE)
                for page in await store.pages(ref.tenant_id, ref.rollout_id, state, ALL_PAGES)
            ]
            messages = words.the_list(
                await self._name(ref.tenant_id, run.requester_user_id),
                run.decision,
                run.thread or Thread(),
                await store.places(ref.tenant_id, ref.rollout_id),
                {page.key: page for page in opened},
                run.coverage,
            )

            async def check() -> None:
                await self._may_go_on(ref, (rows.POSTING,))

            for number, message in enumerate(messages, start=1):
                key = ids.rollout_list_key(ref.rollout_id, number)
                await self._post(run, key, message.text, message.blocks, check)
            return len(messages)

    async def _post(
        self,
        run: Rollout,
        key: str,
        text: str,
        blocks: list[dict] | None = None,
        check: Callable[[], Awaitable[None]] = _nothing,
    ) -> None:
        """Post in the run's thread once. ``check`` runs right before and raises to stop it."""
        try:
            await self.turn.post_checked(
                run.tenant_id,
                key,
                run.channel,
                text,
                since=run.created_at - CLOCK_SLACK,
                before_send=check,
                thread_ts=run.thread_ts,
                blocks=blocks or [words.section(text)],
            )
        except SlackHistoryUnavailable:
            log.warning(
                "post may be missing tenant_id=%s rollout_id=%s", run.tenant_id, run.rollout_id
            )

    @activity.defn(name="end_rollout")
    async def end_rollout(self, ref: FindRef, start: RolloutStart, code: str) -> None:
        """Close the run, delete the words of its thread, and say why it ended without a list:
        in its question when that is open, else in one line."""
        async with _step(ref):
            store, turn = self._store, self.turn
            ctx = start.ctx
            state = rows.DONE if code == LISTED else rows.ENDED
            await store.end(ref.tenant_id, ref.rollout_id, state)
            run = await store.get(ref.tenant_id, ref.rollout_id)
            log.info(
                "run ended tenant_id=%s rollout_id=%s code=%s", ref.tenant_id, ref.rollout_id, code
            )
            if code == LISTED:
                return
            if run is None:  # it failed before it could take the thread
                at = activity.info().scheduled_time
                run = Rollout(
                    ref.tenant_id,
                    ref.rollout_id,
                    ctx.agent_id,
                    at,
                    at,
                    state,
                    channel=ctx.channel,
                    thread_ts=ctx.thread_ts,
                )
            if code == CLOSED or run.state != rows.ENDED:  # replaced while it failed
                if run.state == rows.REPLACED and run.decision is None:
                    await self._redraw(run, words.REPLACED)
                return
            agents = await turn.agents.published_all(ref.tenant_id)
            agent = agents.get(run.agent_id)
            text = _why_it_ended(code, "This agent" if agent is None else agent.name)
            if code == NO_BUDGET and turn.budgets is not None and agent is not None:
                stopped = await turn.budgets.stop_response(ref.tenant_id, run.agent_id, agent.name)
                text = (stopped and stopped.text) or text
            if run.decision is not None or not await self._redraw(run, text):
                await self._post(run, ids.rollout_notice_key(ref.rollout_id), text)


def _wait_for(err: SlackLookupError) -> ApplicationError:
    """The failure that has Temporal try again, when Slack said to if it did."""
    if err.retry_after is None:
        return _again(err)
    return ApplicationError(
        "Slack asked to wait",
        type="SlackLookupError",
        next_retry_delay=timedelta(seconds=err.retry_after),
    )


def _answer(run: Rollout, row: dict) -> Decision | None:
    """The decision in a form's row, when the row is this run's and its values hold."""
    if row.get("kind") != _ANSWER_KIND or row.get("rollout_id") != run.rollout_id:
        return None
    if row.get("user_id") != run.requester_user_id or not row.get("fields"):
        return None
    what, old, new = (row["fields"].get(name) or "" for name in ("what", "old", "new"))
    if decision_thread.form_problems(what, old, new):
        return None
    return decision_thread.typed_decision(what, old, new)


def _why_it_ended(code: str, agent_name: str) -> str:
    if code == "AgentOff":
        return agent_off_text(agent_name)
    if code == "AgentUnavailable":
        return agent_unavailable_text(agent_name)
    if code == PAUSED:
        return paused_text(agent_name)
    fixed = {
        NOT_LIVE: words.NOT_ON,
        ACTION_OFF: words.NOT_ON,
        NO_ACCESS: words.NO_ACCESS,
        EXPIRED: words.EXPIRED,
        CUT_OFF: words.CUT_OFF,
    }
    return fixed.get(code, words.FAILED)
