"""TaskWorkflow: one unit of real work, from approval card to follow-up.

Rules this workflow keeps:

* Writes never run without approval, unless an admin turned approval off for that
  low-risk action (D-43): a comment on an item the requester filed then runs without
  a card, behind the ``approval-policy`` marker, and the thread line says so. Only the
  requester can approve, and the approval nonce on the click must match the one on the
  card. Anything else is ignored and the workflow keeps waiting.
* A change an agent proposed by itself (``TaskSpec.set_up_by``) has no requester. The approver
  an admin named is the only one who can let it run (``_run_proposed``): no policy skips them,
  and with nobody named nothing runs. Nothing is watched afterwards.
* What was approved is exactly what runs: the payload is frozen before the card is posted,
  as revision 1 of the task's draft in Postgres (``task_drafts``); the spec carries the
  reference (``draft_ref``, ``revision``) and the nonce, never the text. The only thing that
  changes it is an edit by the requester, which stores the next revision, issues a new nonce
  (so a click on an older version of the card no longer matches) and needs a fresh approval.
  An approval binds to one (revision, nonce): the write activities read that revision, and
  a decision that arrives while an edit is being stored is ignored. At most ``MAX_EDITS``
  edits are accepted per task, and the expiry and reminder window starts again from each
  edit. A task recorded before drafts were stored carries its payload in the spec and runs
  the way it did then.
* A carded write stopped because its connector is broken (D-55) does not end the task: it
  waits for the connector's health row to clear, up to the approval expiry, then posts a new
  card with a new nonce for the same draft. Nothing ever runs on the old approval.
* A comment may only target a page in a database the agent was granted. That
  is checked before the card is posted and again before the comment is made.
* Exactly once, by the write activities and their lease in Postgres (see
  ``agentos.activities``): one attempt at a time writes, and a retry returns what the
  earlier attempt stored or finds it by its key (``{task_id}:create``, a comment
  ``{task_id}:comment``). This workflow adds the last step. When the activity's retries
  run out, a failure may still hide a write that happened, so the task looks for the
  item a few times, with timers between, before it speaks. If it is found, the task
  carries on as filed. If it is not, the task says it could not confirm and points to
  the tracker. It never says nothing was filed after retries ran out.
* A long watch continues as new, carrying a ``WatchState`` of IDs, times and flags, and a burst
  of pokes is answered at most once per ``POKE_GAP``.
* An uninstalled tenant ends the task cleanly: the runtime reports it disabled (a
  non-retryable refusal), and the task stops with no Slack post — the token is deleted —
  recording its final state for ``my_tasks``. A tenant not loaded yet stays retryable.
  Behind the ``tenant-disabled`` marker; older histories replay without it.
* Logs carry IDs only, never the comment, the title or the details.
* History stays small and free of content: after creation the workflow keeps only the item's
  page ID and last status. The lines posted in the thread that name the title, the comment
  or a link are written by the ``post_task_notice`` activity from the stored draft.
"""

from __future__ import annotations

import dataclasses
import re
from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.workflow import ParentClosePolicy

with workflow.unsafe.imports_passed_through():
    from agentos import custom_writes, ids, proposals, task_notices

    # Read from the sandbox's own modules when an ``AgentVersion`` with triggers is decoded.
    from agentos import triggers as _triggers  # noqa: F401
    from agentos.activities import AgentActivities
    from agentos.agent_health import agent_unavailable_text
    from agentos.config import AgentVersion
    from agentos.connectors.drive import DOC_MOVED_TEXT
    from agentos.connectors.notion import normalize_id
    from agentos.models import (
        CALL_TOOL,
        EDITABLE_FIELDS,
        EVENT_KINDS,
        MOVE_EVENT,
        REPLACE_SLIDE_TEXT,
        VIEW_ONLY_ERROR,
        ApprovalDecision,
        ApproverCard,
        ApproverCheck,
        ApproverDecision,
        DraftOutcome,
        DraftView,
        EditRequest,
        EventOutcome,
        ExternalUpdate,
        NotionItem,
        NudgeDone,
        NudgePrepared,
        NudgeRequest,
        TaskSpec,
        WatchState,
        check_field,
    )
    from agentos.recorded_tools import RECORDED_TOOLS
    from agentos.switches import DRIVE, NOTION, agent_off_card_text, agent_off_text
    from agentos.tasks import UNTRACKED
    from agentos.workflows import (
        ACTIVITY_TIMEOUT,
        CUSTOM_READ_TIMEOUT,
        CUSTOM_WRITE_TIMEOUT,
        POKE_GAP,
        RECONCILE_INTERVAL,
        RECONCILE_TRIES,
        RETRY,
        SETTLE_FOR,
        SETTLE_RETRY,
        TENANT_DISABLED_PATCH,
        WATCH_HISTORY_BOUND,
        WRITE_HEARTBEAT_TIMEOUT,
        WRITE_TIMEOUT,
        is_tenant_disabled,
    )

MAX_EDITS = 5

# Histories recorded before the reconcile step ran the write with no heartbeat and
# reported every exhausted retry as a failure. They replay on that path.
RECONCILE_PATCH = "reconcile-on-exhaustion"
# Histories recorded before the pre-write check never ask it, so they replay without it.
PRE_WRITE_PATCH = "pre-write-audience"
# Histories recorded before a task's payload was stored in Postgres carry it in the spec.
DRAFT_REFS_PATCH = "draft-refs"
# Histories recorded before it never continue as new and answer every poke at once.
CONTINUE_AS_NEW_PATCH = "task-continue-as-new"
# Histories recorded before a closed approval was audited close it with no audit row.
PATCH_APPROVAL_CLOSED = "approval-closed-audit"
# Histories recorded before agent health existed never see an unavailable agent; they
# replay without its clean stop. A watch is not covered: an unavailable agent's poll
# fails retryably, so the watch keeps polling with no workflow change.
AGENT_UNAVAILABLE_PATCH = "agent-unavailable"
# Histories recorded before the task store existed never record their state; they
# replay without the record activity, and those tasks simply have no row.
TASK_RECORD_PATCH = "task-record"
# Histories recorded before the nudge existed never offer one: their stale notice is
# the plain line, their watch never wakes for a nudge, and they carry no nudge state.
NUDGE_PATCH = "nudge"
# Histories recorded before the approval policy existed never ask it: every comment
# shows its card, as it did then.
APPROVAL_POLICY_PATCH = "approval-policy"
# Histories recorded before a suggested edit could be relaxed never ask: every suggestion
# shows its card, as it did then.
SUGGEST_APPROVAL_POLICY_PATCH = "suggest-approval-policy"
# Histories recorded before it end a task whose write met a broken connector; they never
# wait for the reconnect or post a second card.
REOFFER_PATCH = "reoffer-after-reconnect"
# Histories recorded before a second person could be asked never ask who that is. A write of
# theirs is still refused when one must approve now (``check_before_write``).
SECOND_APPROVER_PATCH = "second-approver"
# The requester's part of the approval window ends this long before the window does, or at
# half of a window shorter than twice this; the approver has the rest.
APPROVER_PART = timedelta(hours=24)
# The change of approver, while one offer is open, that ends the request.
MAX_APPROVER_CHANGES = 3
# How often the approver of a change nobody asked for is looked up while it waits.
LOOK_AGAIN = timedelta(days=1)
# What the approver's part needs is tried again after a pause, doubling up to the longest,
# until the window ends: Slack being down never decides a request.
ASK_AGAIN_FIRST = timedelta(minutes=1)
ASK_AGAIN_LONGEST = timedelta(hours=1)
# As many as 50 cards, each a few Slack calls; it heartbeats between them.
APPROVER_CARDS_TIMEOUT = timedelta(minutes=5)
# No card is posted before it is known who must approve; a Slack that can't say is asked this long.
ASK_BEFORE_CARD_FOR = timedelta(hours=1)
APPROVER_UNCHECKED_TEXT = (
    "I couldn't check who else must approve this. Nothing was changed. Please ask me again."
)
APPROVER_CHANGED_TEXT = (
    "Who must approve this was changed several times, so I closed the request. "
    "Nothing was changed. Please ask me again."
)
APPROVER_NOT_REACHED_TEXT = (
    "I couldn't send this to anyone who can approve it. Nothing was changed. "
    "Ask an admin to choose who approves this agent's changes."
)
# How often a task waiting for a reconnect reads the connector's health, and for how long
# it uses the first interval.
RECONNECT_POLL = timedelta(minutes=5)
RECONNECT_SLOW_POLL = timedelta(minutes=15)
RECONNECT_FAST_FOR = timedelta(hours=1)
REOFFER_PROMISE = "I'll offer it again once it is connected."
# Once a write had started, a lost connection leaves its outcome unknown: the card and the
# closing lines say so instead of "Nothing was changed." (``_closing``).
NOTHING_CHANGED = " Nothing was changed."
WRITE_UNCONFIRMED = "I couldn't confirm whether it was written."
# A switch refused the write, not the connection: these end the task as before.
_SWITCH_REFUSALS = ("WritesOff", "ConnectorOff")
UNCHECKED_CARD_TEXT = "I couldn't confirm you can still make this request; nothing was changed."
# One look per call: this workflow owns the retries, with a timer between.
RECONCILE_RETRY = RetryPolicy(maximum_attempts=1)

STATES = ("awaiting_approval", "executing", "watching", "done", "cancelled", "expired", "failed")


class _Reoffer(Exception):
    """A write met a broken connection: ``line`` is its refusal, to be offered again."""

    def __init__(self, line: str):
        super().__init__(line)
        self.line = line


@workflow.defn(name="TaskWorkflow")
class TaskWorkflow:
    @workflow.init
    def __init__(self, spec: TaskSpec) -> None:
        self._spec = spec
        # A task whose payload is a stored draft: the spec names the revision, not the text.
        self._refs = bool(spec.draft_ref)
        # An edit being stored; while it is, a decision or a second edit is ignored.
        self._edit_pending: EditRequest | None = None
        self._state = "drafted"
        self._decision: ApprovalDecision | None = None
        # Clicks on the approvers' cards of ``spec.approver_nonce``, in order, one per person.
        self._clicks: list[ApproverDecision] = []
        self._approver_asked = False
        self._page_key: str | None = None
        self._poked = False
        self._edits = 0
        # How many times the draft was offered again after a reconnect.
        self._offers = 0
        # When the write was first refused for a lost connection; no wait runs past it plus
        # the approval expiry, so a task gains at most two approval windows.
        self._refused_at: datetime | None = None
        self._refresh_due = False
        # The nudge offer's nonce, the nudge task in flight and a click or report the
        # watch loop has not applied yet survive a hop in the WatchState; the loop
        # applies them, never here.
        resume = spec.resume
        self._nudge_nonce = resume.nudge_nonce if resume is not None else ""
        self._nudge_child = resume.nudge_child if resume is not None else ""
        self._nudge_requested = resume.nudge_requested if resume is not None else False
        self._nudge_done = resume.nudge_done if resume is not None else False
        if spec.resume is not None:
            self._state = "watching"

    @workflow.query(name="draft")
    def draft(self) -> DraftView:
        spec = self._spec
        return DraftView(
            tool_name=spec.tool_name,
            fields={}
            if self._refs
            else {k: spec.payload[k] for k in EDITABLE_FIELDS.get(spec.tool_name, {})},
            nonce=spec.approval_nonce,
            requester_user_id=spec.ctx.requester_user_id,
            editable=self._can_edit(),
            revision=spec.revision,
            approver_nonce=spec.approver_nonce if self._approver_asked else "",
        )

    def _can_edit(self) -> bool:
        return (
            self._state == "awaiting_approval"
            and self._decision is None
            and self._edit_pending is None
            and not self._spec.no_edit
            and not self._spec.set_up_by
            and self._spec.tool_name != CALL_TOOL
            and self._edits < MAX_EDITS
        )

    @workflow.signal(name="edit")
    def edit(self, e: EditRequest) -> None:
        """Replace the draft with the requester's edit and issue a new nonce."""
        spec = self._spec
        if not self._can_edit():
            workflow.logger.warning("ignored edit: the draft can no longer be edited")
            return
        if e.nonce != spec.approval_nonce:
            workflow.logger.warning("ignored edit: nonce does not match")
            return
        if e.user_id != spec.ctx.requester_user_id:
            workflow.logger.warning("ignored edit: sender is not the requester")
            return
        if self._refs or e.edit_id:
            if self._refs and e.edit_id:
                # The values are in ``inbound_events``; ``apply_edit`` checks and stores them.
                self._edit_pending = e
            else:
                workflow.logger.warning("ignored edit: it does not match how this draft is kept")
            return
        limits = EDITABLE_FIELDS.get(spec.tool_name, {})
        fields = e.fields if isinstance(e.fields, dict) else {}
        if set(fields) != set(limits):
            workflow.logger.warning("ignored edit: fields are not the editable ones")
            return
        clean: dict = {}
        for key, value in fields.items():
            text = value.strip() if isinstance(value, str) else ""
            if not text or check_field(spec.tool_name, key, text):
                workflow.logger.warning("ignored edit: invalid value for a field")
                return
            clean[key] = text
        self._spec = dataclasses.replace(
            spec,
            payload={**spec.payload, **clean},
            approval_nonce=str(workflow.uuid4()),
        )
        self._edits += 1
        self._refresh_due = True

    @workflow.query(name="state")
    def state(self) -> str:
        return self._state

    @workflow.signal(name="decision")
    def decision(self, d: ApprovalDecision) -> None:
        if self._decision is not None:
            return
        if self._edit_pending is not None:
            workflow.logger.warning("ignored decision: an edit is being saved")
            return
        # Only the requester may decide, and only with the nonce from the card.
        # The channel a click came from proves nothing, so it is not checked.
        if self._spec.set_up_by:
            workflow.logger.warning("ignored decision: nobody asked for this change")
            return
        if d.nonce != self._spec.approval_nonce:
            workflow.logger.warning("ignored decision: nonce does not match")
            return
        if d.user_id != self._spec.ctx.requester_user_id:
            workflow.logger.warning("ignored decision: clicker is not the requester")
            return
        self._decision = d

    @workflow.signal(name="approver_decision")
    def approver_decision(self, d: ApproverDecision) -> None:
        """Queue a click on an approver's card. Who may decide is asked before it counts."""
        if not self._spec.approver_nonce or d.nonce != self._spec.approver_nonce:
            workflow.logger.warning("ignored approver decision: nonce does not match")
            return
        if any(click.user_id == d.user_id for click in self._clicks):
            workflow.logger.warning("ignored approver decision: this person already clicked")
            return
        self._clicks.append(d)

    @workflow.signal(name="external_update")
    def external_update(self, u: ExternalUpdate) -> None:
        if self._page_key is not None and normalize_id(u.page_id) == self._page_key:
            self._poked = True

    @workflow.signal(name="nudge")
    def nudge(self, r: NudgeRequest) -> None:
        """A click on the stale notice's nudge button: only the requester, only the
        live offer's nonce, only while watching with no nudge already in flight.

        An accepted click spends the offer at once: the nonce is cleared here, so a
        second click on the same button is ignored even while the nudge is drafted.
        """
        if self._state != "watching":
            workflow.logger.warning("ignored nudge click: the task is not watching")
            return
        if not self._nudge_nonce or r.nonce != self._nudge_nonce:
            workflow.logger.warning("ignored nudge click: nonce does not match the offer")
            return
        if r.user_id != self._spec.ctx.requester_user_id:
            workflow.logger.warning("ignored nudge click: clicker is not the requester")
            return
        if self._nudge_child:
            workflow.logger.warning("ignored nudge click: a nudge is already in flight")
            return
        self._nudge_requested = True
        self._nudge_nonce = ""

    @workflow.signal(name="nudge_done")
    def nudge_done(self, d: NudgeDone) -> None:
        """The nudge task reports its comment landed; the watch restarts the stale clock."""
        if self._nudge_child and d.child_id == self._nudge_child:
            self._nudge_done = True

    @workflow.run
    async def run(self, spec: TaskSpec) -> str:
        if bool(spec.ctx.requester_user_id) == bool(spec.set_up_by):
            raise ApplicationError(
                "a task needs somebody who asked for it, or the work that proposed it",
                type="ValueError",
                non_retryable=True,
            )
        if self._refs:
            workflow.patched(DRAFT_REFS_PATCH)
        try:
            return await self._run(spec)
        except ActivityError as err:
            # Before approval nothing has been written, so a terminal failure
            # ends the task with one line. After it, the failure paths below
            # decide what to say, and anything else is raised.
            if self._state not in ("drafted", "awaiting_approval"):
                raise
            task_id = workflow.info().workflow_id
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                # The activity's message is the fixed unavailable reply, built from the
                # agent's name: a clean stop, not a failure. Nothing was written.
                await self._say(
                    self._act,
                    self._closing(_reason(err)),
                    f"{task_id}:failed",
                )
                self._state = "cancelled"
                await self._record()
                return self._state
            await self._notice(task_notices.CARRY_ON_FAILED, f"{task_id}:failed", task_id)
            self._state = "failed"
            await self._record()
            return self._state

    async def _run(self, spec: TaskSpec) -> str:
        task_id = workflow.info().workflow_id
        ctx = spec.ctx

        agent: AgentVersion = await self._act(
            AgentActivities.load_agent, ctx.tenant_id, ctx.agent_id
        )
        if spec.resume is not None:
            # A continue-as-new of a watching task: approval and the write are long done.
            resume = spec.resume
            database_id = spec.database_id if self._refs else spec.payload["database_id"]
            item = NotionItem(page_id=resume.page_id, url="", title="", status=resume.last_status)
            return await self._watch(task_id, agent, item, database_id, resume)
        if spec.tool_name == "add_comment":
            # Resolve the item and check its database is granted before any card.
            try:
                if self._refs:
                    resolved: DraftOutcome = await self._act(
                        AgentActivities.prepare_stored_comment, spec
                    )
                else:
                    payload: dict = await self._act(AgentActivities.prepare_comment, spec)
            except ActivityError as err:
                if _is_agent_off(err):
                    await self._say(
                        self._act,
                        agent_off_text(agent.name),
                        f"{task_id}:failed",
                    )
                    self._state = "cancelled"
                    await self._record()
                    return self._state
                if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                    await self._say(
                        self._act,
                        agent_unavailable_text(agent.name),
                        f"{task_id}:failed",
                    )
                    self._state = "cancelled"
                    await self._record()
                    return self._state
                named = RECORDED_TOOLS.get(spec.tool or spec.tool_name, ("", ""))
                connector = spec.connector or named[0]
                if connector == DRIVE:
                    refusal = (
                        "I can't comment on that file: I couldn't find it, or it isn't in a "
                        "folder I have access to."
                    )
                elif connector != NOTION:
                    refusal = "I can't comment there: I couldn't find it, or I have no access."
                else:
                    refusal = (
                        "I can't comment on that item: I couldn't find it, or it isn't in a "
                        "database I have access to."
                    )
                await self._say(
                    self._act,
                    refusal,
                    f"{task_id}:failed",
                )
                self._state = "failed"
                await self._record()
                return self._state
            if self._refs:
                self._spec = dataclasses.replace(
                    spec, revision=resolved.revision, database_id=resolved.database_id
                )
            else:
                self._spec = dataclasses.replace(spec, payload=payload)
        elif spec.tool_name == "append_row":
            # Resolve the granted sheet before any card (D-48). An append is always a stored
            # draft, as a Drive comment is; there is no legacy inline shape to carry.
            try:
                appended: DraftOutcome = await self._act(
                    AgentActivities.prepare_stored_append, spec
                )
            except ActivityError as err:
                if _is_agent_off(err):
                    await self._say(
                        self._act,
                        agent_off_text(agent.name),
                        f"{task_id}:failed",
                    )
                    self._state = "cancelled"
                    await self._record()
                    return self._state
                if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                    await self._say(
                        self._act,
                        agent_unavailable_text(agent.name),
                        f"{task_id}:failed",
                    )
                    self._state = "cancelled"
                    await self._record()
                    return self._state
                await self._say(
                    self._act,
                    "I can't append to that sheet: I couldn't find it, or it isn't a sheet "
                    "I have access to.",
                    f"{task_id}:failed",
                )
                self._state = "failed"
                await self._record()
                return self._state
            self._spec = dataclasses.replace(spec, revision=appended.revision)
        elif spec.tool_name == "create_doc":
            # Check the template grant and resolve its folder before any card (D-49). A
            # create-from-template is always a stored draft; there is no legacy inline shape.
            try:
                prepared: DraftOutcome = await self._act(
                    AgentActivities.prepare_stored_create_doc, spec
                )
            except ActivityError as err:
                if _is_agent_off(err):
                    await self._say(
                        self._act,
                        agent_off_text(agent.name),
                        f"{task_id}:failed",
                    )
                    self._state = "cancelled"
                    await self._record()
                    return self._state
                if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                    await self._say(
                        self._act,
                        agent_unavailable_text(agent.name),
                        f"{task_id}:failed",
                    )
                    self._state = "cancelled"
                    await self._record()
                    return self._state
                what = "deck" if spec.tool == "create_slides_from_template" else "Doc"
                await self._say(
                    self._act,
                    f"I can't create a {what} from that template: I couldn't find it, or it "
                    "isn't a template I have access to.",
                    f"{task_id}:failed",
                )
                self._state = "failed"
                await self._record()
                return self._state
            self._spec = dataclasses.replace(spec, revision=prepared.revision)
        elif spec.tool_name in ("replace_section", "suggest_doc_edit"):
            # Check the section grant and read the heading's text and the Doc's revision before
            # any card (D-50). A section replace is always a stored draft; no legacy inline shape.
            # Suggested edits anywhere in a Doc take the same steps (D-62).
            try:
                section: DraftOutcome = await self._act(
                    AgentActivities.prepare_stored_replace_section, spec
                )
            except ActivityError as err:
                if _is_agent_off(err):
                    await self._say(
                        self._act,
                        agent_off_text(agent.name),
                        f"{task_id}:failed",
                    )
                    self._state = "cancelled"
                    await self._record()
                    return self._state
                if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                    await self._say(
                        self._act,
                        agent_unavailable_text(agent.name),
                        f"{task_id}:failed",
                    )
                    self._state = "cancelled"
                    await self._record()
                    return self._state
                line = (
                    "I can't replace that section: I couldn't find the Doc or the heading, "
                    "or it isn't a section I have access to."
                )
                if spec.tool_name == "suggest_doc_edit":
                    # The activity's refusals never quote the Doc or the draft.
                    line = f"I can't suggest that edit. {_reason(err)}"
                if _is_view_only(err):
                    suggests = spec.tool in ("suggest_edit", "suggest_doc_edit")
                    verb = "suggest an edit there" if suggests else "change it"
                    line = f"I can't {verb}. {_reason(err)}"
                await self._say(self._act, line, f"{task_id}:failed")
                self._state = "failed"
                await self._record()
                return self._state
            self._spec = dataclasses.replace(spec, revision=section.revision)
        if spec.set_up_by:
            return await self._run_proposed(task_id, agent)
        # Somebody else may have to approve too. Then nothing runs without a card, whatever
        # the policy below says, and a change nobody else could approve gets no card at all.
        if workflow.patched(SECOND_APPROVER_PATCH):
            check: ApproverCheck | None = await self._until(
                workflow.now() + ASK_BEFORE_CARD_FOR, AgentActivities.approver_for, self._spec
            )
            refusal = APPROVER_UNCHECKED_TEXT if check is None else check.refusal
            if check is None or refusal:
                await self._say(self._act, refusal, f"{task_id}:failed")
                self._state = "failed"
                await self._record()
                return self._state
            self._spec = dataclasses.replace(self._spec, approver=check.approver)
        # The policy may let this comment run without a card (D-43): the activity reads
        # the tenant's setting and the platform's own record of who filed the item.
        # Histories recorded before the policy never ask and always show the card.
        if (
            workflow.patched(APPROVAL_POLICY_PATCH)
            and spec.tool_name == "add_comment"
            and not self._spec.approver
            and await self._act(AgentActivities.comment_approval_policy, self._spec)
        ):
            self._spec = dataclasses.replace(self._spec, under_policy=True)
            return await self._run_comment_under_policy(self._spec, task_id, agent.name)
        # A suggested edit may run without a card too (D-43, D-54): the Doc's owner still
        # accepts or rejects it. Histories recorded before this never ask.
        if (
            spec.tool == "suggest_edit"
            and workflow.patched(SUGGEST_APPROVAL_POLICY_PATCH)
            and not self._spec.approver
            and await self._act(AgentActivities.suggest_approval_policy, self._spec)
        ):
            self._spec = dataclasses.replace(self._spec, under_policy=True)
            return await self._run_suggest_under_policy(self._spec, task_id, agent.name)
        card_ts: str = await self._act(AgentActivities.post_approval_card, self._spec, task_id)
        self._state = "awaiting_approval"
        await self._record()

        write_started = False
        while True:
            try:
                return await self._decide_and_write(task_id, agent, card_ts)
            except _Reoffer as stop:
                # Raised out of the write itself, the draft may already have landed.
                write_started = write_started or self._state == "executing"
                offered = await self._offer_again(task_id, agent, card_ts, stop.line, write_started)
                if offered is None:
                    return self._state
                card_ts = offered

    async def _run_proposed(self, task_id: str, agent: AgentVersion) -> str:
        """A change nobody asked for: the approver's yes is the only one, and nothing happens
        without it. There is no requester to ask, no edit, no policy that skips approval, and
        nothing is watched afterwards."""
        self._state = "awaiting_approval"
        await self._record()
        window = timedelta(hours=agent.approval.expires_after_hours)
        write_started = False
        while True:
            if not await self._await_approver(task_id, agent, "", workflow.now() + window):
                return self._state
            try:
                return await self._check_and_write(task_id, agent, "")
            except _Reoffer as stop:
                write_started = write_started or self._state == "executing"
                again = await self._offer_again(task_id, agent, "", stop.line, write_started)
                if again is None:
                    return self._state

    async def _decide_and_write(self, task_id: str, agent: AgentVersion, card_ts: str) -> str:
        """Wait for the requester's decision on one card, and for the second person's when one
        must approve, then run what they approved."""
        ends = await self._await_requester(task_id, agent, card_ts)
        spec = self._spec
        if self._decision is None:
            return await self._expire(spec, task_id, card_ts)

        if not self._decision.approved:
            if workflow.patched(PATCH_APPROVAL_CLOSED):
                await self._try(AgentActivities.record_approval_closed, spec, task_id, "declined")
            closed = f"Cancelled ({task_notices.MAY_BE_WRITTEN})" if spec.no_edit else "Cancelled"
            await self._try(AgentActivities.update_card, spec, task_id, card_ts, closed)
            self._state = "cancelled"
            await self._record()
            return self._state

        if workflow.patched(SECOND_APPROVER_PATCH) and not await self._await_approver(
            task_id, agent, card_ts, ends
        ):
            return self._state
        return await self._check_and_write(task_id, agent, card_ts)

    async def _check_and_write(self, task_id: str, agent: AgentVersion, card_ts: str) -> str:
        """Ask once more whether the approved change may still be made, then make it."""
        spec = self._spec
        if workflow.patched(PRE_WRITE_PATCH):
            # Pending cards do not outlive what let them run: an agent turned off, a channel
            # paused or an audience changed since the card was shown stops the write here.
            try:
                stopped = await self._act(AgentActivities.check_before_write, spec, task_id)
            except ActivityError as err:
                if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                    return await self._stop_for_tenant_disabled(spec, task_id)
                # The check could not be completed: fail closed, take the buttons off.
                stopped = UNCHECKED_CARD_TEXT
            if (
                stopped is not None
                and workflow.patched(REOFFER_PATCH)
                and stopped == await self._broken_line(spec)
            ):
                raise _Reoffer(stopped)
            if stopped is not None:
                await self._try(
                    AgentActivities.update_card_line,
                    spec,
                    task_id,
                    card_ts,
                    self._closing(stopped),
                )
                await self._say_call_stopped(spec, task_id, stopped)
                self._state = "cancelled"
                await self._record()
                return self._state

        return await self._execute(spec, task_id, card_ts, agent)

    async def _await_requester(self, task_id: str, agent: AgentVersion, card_ts: str) -> datetime:
        """Wait for a valid decision, with one reminder. Returns when the approval window ends,
        counted from the card or its last edit: the approver's part ends there too."""
        window = timedelta(hours=agent.approval.expires_after_hours)
        expires = window
        remind = timedelta(hours=agent.approval.reminder_after_hours)
        if self._spec.approver:
            expires = window - min(APPROVER_PART, window / 2)
            if remind >= expires:
                remind = expires / 2
        started = workflow.now()
        reminded = remind >= expires
        reminder_key = f"{task_id}:reminder"
        if self._offers:
            reminder_key = f"{reminder_key}:offer{self._offers}"
        while self._decision is None:
            if self._edit_pending is not None:
                await self._store_edit(self._edit_pending)
                continue
            if self._refresh_due:
                # An edit was accepted: redraw the card with the new nonce and
                # restart the expiry and reminder window from now.
                self._refresh_due = False
                await self._act(AgentActivities.refresh_card, self._spec, task_id, card_ts)
                started = workflow.now()
                reminded = remind >= expires
                reminder_key = f"{task_id}:reminder:{self._edits}"
                if self._offers:
                    reminder_key = f"{reminder_key}:offer{self._offers}"
                continue
            elapsed = workflow.now() - started
            if elapsed >= expires:
                if expires < window and await self._approver_gone():
                    # Nobody else has to approve any more, so the requester has all of it.
                    expires = window
                    continue
                break
            next_stop = expires if reminded else remind
            try:
                await workflow.wait_condition(
                    lambda: (
                        self._decision is not None
                        or self._refresh_due
                        or self._edit_pending is not None
                    ),
                    timeout=next_stop - elapsed,
                )
            except TimeoutError:
                if not reminded and workflow.now() - started >= remind:
                    reminded = True
                    await self._notice(task_notices.REMINDER, reminder_key, task_id)
        return started + window

    async def _await_approver(
        self, task_id: str, agent: AgentVersion, card_ts: str, ends: datetime
    ) -> bool:
        """After the requester's yes: get the second person's, when one must approve now.

        True means the write may go on. False means the task ended here, with its state set.
        Every way out takes the buttons off the approvers' cards first, except a removed
        tenant's, whose Slack token is gone.
        """
        try:
            return await self._ask_approvers(task_id, card_ts, ends)
        except ActivityError as err:
            if is_tenant_disabled(err):
                await self._stop_for_tenant_disabled(self._spec, task_id)
                return False
            await self._close_approvers(task_id, [], "Closed")
            if _is_agent_off(err):
                await self._stop_for_agent_off(self._spec, task_id, card_ts, agent.name)
                return False
            if _is_agent_unavailable(err):
                await self._stop_for_agent_unavailable(self._spec, task_id, card_ts, agent.name)
                return False
            # Anything else no retry can fix: say so, so the request never stays open unseen.
            return await self._stop_approval(task_id, card_ts, APPROVER_UNCHECKED_TEXT)

    async def _ask_approvers(self, task_id: str, card_ts: str, ends: datetime) -> bool:
        changes = 0
        while True:
            # Asked again even when nobody had to approve as the card was posted: an admin may
            # have named somebody since.
            check: ApproverCheck | None = await self._until(
                ends, AgentActivities.approver_for, self._spec
            )
            if check is None:
                return await self._expire_at_approver(task_id, card_ts, [])
            if check.refusal:
                return await self._stop_approval(task_id, card_ts, check.refusal)
            self._clicks = []
            self._approver_asked = bool(check.approver)
            self._spec = dataclasses.replace(
                self._spec,
                approver=check.approver,
                approver_nonce=str(workflow.uuid4()) if check.approver else "",
                approved_by="",
            )
            if not check.approver:
                if self._spec.set_up_by:
                    return await self._stop_approval(task_id, card_ts, proposals.NOBODY_NAMED)
                return True
            cards: list[ApproverCard] | None = await self._until(
                ends,
                AgentActivities.open_approver_stage,
                self._spec,
                task_id,
                timeout=APPROVER_CARDS_TIMEOUT,
            )
            if cards is None:
                return await self._expire_at_approver(task_id, card_ts, [])
            if not cards:
                return await self._stop_approval(task_id, card_ts, APPROVER_NOT_REACHED_TEXT)
            await self._try(
                AgentActivities.update_card,
                self._spec,
                task_id,
                card_ts,
                "Submitted, waiting for the second approval",
            )
            await self._record()
            answer, click = await self._approver_answer(task_id, cards, ends)
            self._approver_asked = False
            if answer == "expired":
                return await self._expire_at_approver(task_id, card_ts, cards)
            if answer == "changed":
                closed = "The approver was changed"
                if self._spec.set_up_by:
                    now: ApproverCheck | None = await self._until(
                        ends, AgentActivities.approver_for, self._spec
                    )
                    if now is not None and now.refusal:
                        await self._close_approvers(task_id, cards, now.refusal)
                        return await self._stop_approval(task_id, card_ts, now.refusal)
                await self._close_approvers(task_id, cards, closed)
                changes += 1
                if changes >= MAX_APPROVER_CHANGES:
                    return await self._stop_approval(task_id, card_ts, APPROVER_CHANGED_TEXT)
                continue
            if not click.approved:
                return await self._decline(task_id, card_ts, cards, click)
            self._spec = dataclasses.replace(self._spec, approved_by=click.user_id)
            await self._close_approvers(task_id, cards, f"Approved by <@{click.user_id}>")
            return True

    async def _approver_answer(
        self, task_id: str, cards: list[ApproverCard], ends: datetime
    ) -> tuple[str, ApproverDecision | None]:
        """The first click by somebody who may decide, ``changed`` when an admin named another
        approver, or ``expired``.

        Clicks are asked about in order. One that Slack can't say anything about yet stays
        first, and is asked about again until the window ends. Nobody waits for a change that
        nobody asked for, so who must approve it is looked up once a day as well.
        """
        remind_at: datetime | None = workflow.now() + (ends - workflow.now()) / 2
        ask_at: datetime | None = None
        look_at = workflow.now() + LOOK_AGAIN if self._spec.set_up_by else None
        pause = ASK_AGAIN_FIRST
        while (now := workflow.now()) < ends:
            if self._clicks and (ask_at is None or now >= ask_at):
                click = self._clicks[0]
                answer = await self._may_decide(click)
                if answer == "yes":
                    return "decided", click
                if answer == "changed":
                    return "changed", None
                if answer == "no":
                    self._clicks.pop(0)
                    ask_at, pause = None, ASK_AGAIN_FIRST
                    continue
                ask_at, pause = workflow.now() + pause, min(pause * 2, ASK_AGAIN_LONGEST)
                continue
            if remind_at is not None and now >= remind_at:
                remind_at = None
                # Whoever was named since has no card yet, so ask that before reminding.
                if await self._approver_changed():
                    return "changed", None
                await self._remind_approvers(task_id, cards)
                continue
            if look_at is not None and now >= look_at:
                look_at = now + LOOK_AGAIN
                if await self._approver_changed():
                    return "changed", None
                continue
            stops = [at for at in (ends, remind_at, ask_at, look_at) if at is not None]
            try:
                await workflow.wait_condition(
                    lambda: bool(self._clicks) and ask_at is None,  # noqa: B023 - awaited here
                    timeout=min(stops) - now,
                )
            except TimeoutError:
                pass
        return "expired", None

    async def _remind_approvers(self, task_id: str, cards: list[ApproverCard]) -> None:
        try:
            await self._act(
                AgentActivities.remind_approvers,
                self._spec,
                task_id,
                cards,
                timeout=APPROVER_CARDS_TIMEOUT,
            )
        except ActivityError as err:
            # An agent turned off ends the wait here; a reminder Slack didn't take does not.
            if _is_permanent(err):
                raise

    async def _may_decide(self, click: ApproverDecision) -> str:
        try:
            return await self._act(AgentActivities.may_decide, self._spec, click.user_id)
        except ActivityError as err:
            if _is_permanent(err):
                raise
            return "unknown"

    async def _approver_changed(self) -> bool:
        try:
            check: ApproverCheck = await self._act(AgentActivities.approver_for, self._spec)
        except ActivityError as err:
            if _is_permanent(err):
                raise
            return False
        return bool(check.refusal) or check.approver != self._spec.approver

    async def _approver_gone(self) -> bool:
        """Whether an admin took the second approval away. Not known counts as no."""
        try:
            check: ApproverCheck = await self._act(AgentActivities.approver_for, self._spec)
        except ActivityError:
            return False
        return not check.approver and not check.refusal

    async def _until(self, ends: datetime, method, *args, timeout: timedelta = ACTIVITY_TIMEOUT):
        """Run an activity, and again after a pause while it fails for now. None once ``ends``
        passed; a failure no retry can fix is raised."""
        pause = ASK_AGAIN_FIRST
        while True:
            try:
                return await self._act(method, *args, timeout=timeout)
            except ActivityError as err:
                if _is_permanent(err):
                    raise
            left = ends - workflow.now()
            if left <= timedelta(0):
                return None
            await workflow.sleep(min(pause, left))
            pause = min(pause * 2, ASK_AGAIN_LONGEST)

    async def _close_approvers(self, task_id: str, cards: list[ApproverCard], line: str) -> None:
        self._approver_asked = False
        if self._spec.approver_nonce:
            await self._try(
                AgentActivities.close_approver_cards,
                self._spec,
                task_id,
                cards,
                line,
                timeout=APPROVER_CARDS_TIMEOUT,
            )

    async def _decline(
        self, task_id: str, card_ts: str, cards: list[ApproverCard], click: ApproverDecision
    ) -> bool:
        """The approver said no. Why is moved and shown by activities; only its ID is here."""
        await self._try(
            AgentActivities.close_at_approver,
            self._spec,
            task_id,
            "declined_by_approver",
            click.user_id,
            click.reason_id,
        )
        await self._close_approvers(task_id, cards, f"Declined by <@{click.user_id}>")
        closed = "Declined by the second approver"
        if self._spec.no_edit:
            closed = f"{closed} ({task_notices.MAY_BE_WRITTEN})"
        await self._try(AgentActivities.update_card, self._spec, task_id, card_ts, closed)
        await self._try(
            AgentActivities.post_task_notice,
            self._spec,
            task_id,
            task_notices.DECLINED_BY_APPROVER,
            f"{task_id}:declined",
            "",
            click.user_id,
            0,
        )
        self._state = "cancelled"
        await self._record()
        return False

    async def _expire_at_approver(
        self, task_id: str, card_ts: str, cards: list[ApproverCard]
    ) -> bool:
        """The window ended without a decision by the second person."""
        await self._try(
            AgentActivities.close_at_approver,
            self._spec,
            task_id,
            "expired_at_approver",
            "",
            "",
        )
        await self._close_approvers(task_id, cards, "Expired")
        await self._try(AgentActivities.update_card, self._spec, task_id, card_ts, "Expired")
        await self._try(
            AgentActivities.post_task_notice,
            self._spec,
            task_id,
            task_notices.EXPIRED_AT_APPROVER,
            f"{task_id}:expired",
            "",
            "",
            0,
        )
        self._state = "expired"
        await self._record()
        return False

    async def _stop_approval(self, task_id: str, card_ts: str, line: str) -> bool:
        """Nobody can give the second approval: say why, on the card and in the thread."""
        self._approver_asked = False
        line = self._closing(line)
        await self._try(AgentActivities.update_card_line, self._spec, task_id, card_ts, line)
        await self._say(self._try, line, f"{task_id}:failed")
        self._state = "cancelled"
        await self._record()
        return False

    async def _execute(
        self, spec: TaskSpec, task_id: str, card_ts: str, agent: AgentVersion
    ) -> str:
        """Run the approved write, and watch what it created."""
        if spec.tool_name == "add_comment":
            return await self._run_comment(spec, task_id, card_ts, agent.name)
        if spec.tool_name == "append_row":
            return await self._run_append(spec, task_id, card_ts, agent.name)
        if spec.tool_name == "create_doc":
            return await self._run_create_doc(spec, task_id, card_ts, agent.name)
        if spec.tool_name in ("replace_section", "suggest_doc_edit", REPLACE_SLIDE_TEXT):
            return await self._run_replace_section(spec, task_id, card_ts, agent.name)
        if spec.tool_name == "nudge":
            return await self._run_nudge(spec, task_id, card_ts, agent.name)
        if spec.tool_name in EVENT_KINDS:
            return await self._run_event(spec, task_id, card_ts, agent.name)
        if spec.tool_name == CALL_TOOL:
            return await self._run_call(spec, task_id, card_ts)
        if spec.tool_name != "create_item":
            # No write of this release: refused, never run as a new Notion item.
            line = "Failed: this change is of a kind I can't make."
            await self._try(AgentActivities.update_card_line, spec, task_id, card_ts, line)
            self._state = "failed"
            await self._record()
            return self._state

        title = "" if self._refs else spec.payload["title"]
        database_id = spec.database_id if self._refs else spec.payload["database_id"]

        # --- execute exactly once ------------------------------------------------
        self._state = "executing"
        await self._record()
        try:
            item: NotionItem = await self._act_write(
                AgentActivities.create_notion_item, spec, task_id
            )
        except ActivityError as err:
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            if _is_agent_off(err):
                return await self._stop_for_agent_off(spec, task_id, card_ts, agent.name)
            if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                return await self._stop_for_agent_unavailable(spec, task_id, card_ts, agent.name)
            await self._raise_if_broken(spec, err)
            found = None
            if workflow.patched(RECONCILE_PATCH) and not _is_permanent(err):
                found = await self._reconcile(AgentActivities.reconcile_notion_item, spec, task_id)
                if found is None:
                    tracker = f"https://www.notion.so/{normalize_id(database_id)}"
                    await self._try(
                        AgentActivities.update_card, spec, task_id, card_ts, "Not confirmed"
                    )
                    await self._say(
                        self._try,
                        f"I couldn't confirm whether it was filed; please check {tracker}",
                        f"{task_id}:failed",
                        task_notices.PROPOSAL_UNSURE,
                    )
                    self._state = "failed"
                    await self._record()
                    return self._state
            if found is None:
                reason = self._closing(_reason(err))
                await self._try(
                    AgentActivities.update_card, spec, task_id, card_ts, f"Failed: {reason}"
                )
                await self._notice(
                    task_notices.FAILED_CREATE,
                    f"{task_id}:failed",
                    task_id,
                    subject=title,
                    reason=reason,
                )
                self._state = "failed"
                await self._record()
                return self._state
            item = found

        await self._try(AgentActivities.update_card, spec, task_id, card_ts, "Submitted")
        await self._notice(
            task_notices.FILED, f"{task_id}:filed", task_id, subject=item.title, url=item.url
        )
        if spec.set_up_by:
            self._state = "done"
            await self._record(item.status or "")
            return self._state

        # --- watch until done ----------------------------------------------------
        now = workflow.now()
        state = WatchState(
            page_id=item.page_id,
            last_status=item.status,
            last_change=now,
            stale_sent=False,
            deadline=now + timedelta(days=agent.follow_up.max_watch_days),
        )
        return await self._watch(task_id, agent, item, database_id, state)

    async def _broken_line(self, spec: TaskSpec) -> str | None:
        """The refusal of the write's connector while the platform holds it broken, else None."""
        try:
            return await self._act(AgentActivities.connector_broken, spec)
        except ActivityError:
            return None

    async def _raise_if_broken(self, spec: TaskSpec, err: ActivityError) -> None:
        """After a failed carded write: offer it again when the connection is what broke."""
        cause = err.cause
        if isinstance(cause, ApplicationError) and cause.type in _SWITCH_REFUSALS:
            return
        if not workflow.patched(REOFFER_PATCH):
            return
        if isinstance(cause, ApplicationError) and cause.type == "ConnectorBroken":
            # The write was refused for it: enough, even if the connection is back already.
            raise _Reoffer(cause.message)
        line = await self._broken_line(spec)
        if line is not None:
            raise _Reoffer(line)

    async def _offer_again(
        self, task_id: str, agent: AgentVersion, card_ts: str, line: str, write_started: bool
    ) -> str | None:
        """Wait for the reconnect, then post a new card for the same draft.

        The old approval is spent here: the nonce changes and the decision is dropped, so
        nothing runs without a click on the new card. The write keeps its key, so one an
        earlier attempt landed is found; because of that, a draft whose write had started
        is not editable. Returns the new card's ts, or None when the task ended.
        """
        self._spec = dataclasses.replace(
            self._spec,
            approval_nonce=str(workflow.uuid4()),
            no_edit=write_started,
            reoffered=True,
            approver_nonce="",
            approved_by="",
        )
        spec = self._spec
        self._decision = None
        self._clicks = []
        self._offers += 1
        self._state = "awaiting_approval"
        await self._record()
        refused = workflow.now()
        if self._refused_at is None:
            self._refused_at = refused
        deadline = self._refused_at + timedelta(hours=agent.approval.expires_after_hours)
        if refused >= deadline:
            await self._expire(spec, task_id, card_ts)
            return None
        if write_started:
            line = f"{line.removesuffix(NOTHING_CHANGED)} {WRITE_UNCONFIRMED}"
        await self._try(
            AgentActivities.update_card_line,
            spec,
            task_id,
            card_ts,
            f"{line} {REOFFER_PROMISE}",
        )
        if spec.set_up_by:
            await self._notice(
                task_notices.PROPOSAL_WAITS,
                f"{task_id}:waits:{self._offers}",
                task_id,
                reason=f"{line} I'll ask for approval again once it is connected.",
            )
        while True:
            now = workflow.now()
            if now >= deadline:
                await self._expire(spec, task_id, card_ts)
                return None
            poll = RECONNECT_POLL if now - refused < RECONNECT_FAST_FOR else RECONNECT_SLOW_POLL
            await workflow.sleep(min(poll, deadline - now))
            if workflow.now() >= deadline:
                continue
            try:
                if await self._act(AgentActivities.connector_broken, spec) is not None:
                    continue
            except ActivityError as err:
                if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                    await self._stop_for_tenant_disabled(spec, task_id)
                    return None
                continue
            if spec.set_up_by:
                return card_ts  # its approver is asked again, with a new nonce
            try:
                if workflow.patched(SECOND_APPROVER_PATCH):
                    check = await self._until(deadline, AgentActivities.approver_for, spec)
                    if check is None:
                        continue
                    if check.refusal:
                        await self._stop_approval(task_id, card_ts, check.refusal)
                        return None
                    spec = self._spec = dataclasses.replace(spec, approver=check.approver)
                return await self._act(AgentActivities.post_offer_card, spec, task_id)
            except ActivityError as err:
                if _is_agent_off(err):
                    await self._stop_for_agent_off(spec, task_id, card_ts, agent.name)
                    return None
                if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                    await self._stop_for_tenant_disabled(spec, task_id)
                    return None
                # An agent marked unavailable by the break is checked again shortly after a
                # reconnect: not back yet, so keep waiting.
                if not _is_agent_unavailable(err):
                    raise

    def _closing(self, line: str) -> str:
        """A line that ends the task, honest about a write that had started."""
        return task_notices.after_write_started(line) if self._spec.no_edit else line

    async def _expire(self, spec: TaskSpec, task_id: str, card_ts: str) -> str:
        """Close a request nobody approved in time."""
        if spec.set_up_by:
            await self._expire_at_approver(task_id, card_ts, [])
            return self._state
        if workflow.patched(PATCH_APPROVAL_CLOSED):
            await self._try(AgentActivities.record_approval_closed, spec, task_id, "expired")
        await self._try(AgentActivities.update_card, spec, task_id, card_ts, "Expired")
        await self._say(
            self._try,
            "The request expired without approval."
            + (f" Please check: {task_notices.MAY_BE_WRITTEN}." if spec.no_edit else ""),
            f"{task_id}:expired",
        )
        self._state = "expired"
        await self._record()
        return self._state

    async def _watch(
        self,
        task_id: str,
        agent: AgentVersion,
        item: NotionItem,
        database_id: str,
        state: WatchState,
    ) -> str:
        """Poll the item until it is done, the watch runs out or the agent is turned off.

        A long watch continues as new, carrying ``state``, so no run's history grows without
        bound. Pokes are answered at most once per ``POKE_GAP``.
        """
        ctx = self._spec.ctx
        self._state = "watching"
        await self._record(state.last_status or "")
        self._page_key = normalize_id(item.page_id)
        self._poked = state.poked
        done_values = _done_values(agent, database_id)
        poll = timedelta(minutes=agent.follow_up.poll_interval_minutes)
        stale_after = timedelta(days=agent.follow_up.stale_after_days)
        deadline = state.deadline
        last_status = state.last_status
        last_change = state.last_change
        stale_sent = state.stale_sent
        nudges_used = state.nudges_used
        # Histories recorded before this patch neither hop nor space out pokes.
        hop = workflow.patched(CONTINUE_AS_NEW_PATCH)
        # Histories recorded before the nudge never offer one and never wake for one.
        nudge_on = workflow.patched(NUDGE_PATCH)
        last_poll = None

        while True:
            remaining = deadline - workflow.now()
            if remaining <= timedelta(0):
                await self._notice(
                    task_notices.STOPPED_WATCH, f"{task_id}:stopped", task_id, subject=item.title
                )
                self._state = "done"
                await self._record(last_status or "", listed=UNTRACKED)
                return self._state
            if hop and _hop_due():
                # Signals that arrive after this point make Temporal refuse the hop and run
                # their handlers first, so a poke is never lost; one already received is carried.
                await workflow.wait_condition(workflow.all_handlers_finished)
                resume = WatchState(
                    page_id=item.page_id,
                    last_status=last_status,
                    last_change=last_change,
                    stale_sent=stale_sent,
                    deadline=deadline,
                    poked=self._poked,
                    nudges_used=nudges_used,
                    nudge_nonce=self._nudge_nonce,
                    nudge_child=self._nudge_child,
                    nudge_requested=self._nudge_requested,
                    nudge_done=self._nudge_done,
                )
                workflow.continue_as_new(dataclasses.replace(self._spec, resume=resume))
            woken_by_poke = True
            try:
                await workflow.wait_condition(
                    lambda: (
                        self._poked or (nudge_on and (self._nudge_requested or self._nudge_done))
                    ),
                    timeout=min(poll, remaining),
                )
                if nudge_on:
                    # A nudge click or report is not a poke: it neither spaces out the
                    # next poll nor asks for a fresh-status report.
                    woken_by_poke = self._poked
            except TimeoutError:
                woken_by_poke = False
            if hop and woken_by_poke and last_poll is not None:
                wait = POKE_GAP - (workflow.now() - last_poll)
                if wait > timedelta(0):
                    await workflow.sleep(wait)
            self._poked = False
            last_poll = workflow.now()

            if nudge_on:
                if self._nudge_done:
                    # The nudge ran: the stale clock restarts from now, and a later
                    # stale period may offer another, up to max_nudges. The spent
                    # offer's button goes first, under the key its notice was posted.
                    self._nudge_done = False
                    self._nudge_child = ""
                    self._nudge_nonce = ""
                    await self._try(
                        AgentActivities.clear_stale_offer,
                        self._spec,
                        task_id,
                        f"{task_id}:stale:{nudges_used}",
                        agent.follow_up.stale_after_days,
                    )
                    nudges_used += 1
                    last_change = workflow.now()
                    stale_sent = False
                if self._nudge_requested:
                    self._nudge_requested = False
                    await self._try(
                        AgentActivities.clear_stale_offer,
                        self._spec,
                        task_id,
                        f"{task_id}:stale:{nudges_used}",
                        agent.follow_up.stale_after_days,
                    )
                    await self._start_nudge(
                        task_id, item, database_id, nudges_used, agent.follow_up.stale_after_days
                    )

            try:
                current: NotionItem = await self._act(
                    AgentActivities.watch_notion_item
                    if self._refs
                    else AgentActivities.get_notion_item,
                    ctx.tenant_id,
                    ctx.agent_id,
                    item.page_id,
                )
            except ActivityError as err:
                if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                    # The app was uninstalled: the watch ends here, with no post.
                    return await self._stop_for_tenant_disabled(
                        self._spec, task_id, last_status or ""
                    )
                if _is_agent_off(err):
                    # An admin turned the agent off: the watch ends here, with no post.
                    self._state = "cancelled"
                    await self._record(last_status or "")
                    return self._state
                if _is_permanent(err):
                    await self._notice(
                        task_notices.STOPPED_UNREADABLE,
                        f"{task_id}:stopped",
                        task_id,
                        subject=item.title,
                    )
                    self._state = "done"
                    await self._record(last_status or "", listed=UNTRACKED)
                    return self._state
                workflow.logger.warning("watch poll failed after retries; still watching")
                continue
            if current.status in done_values:
                await self._notice(
                    task_notices.DONE,
                    f"{task_id}:done",
                    task_id,
                    subject=current.title,
                    status=current.status or "",
                )
                self._state = "done"
                await self._record(current.status or "")
                return self._state
            now = workflow.now()
            if current.status != last_status:
                last_status = current.status
                last_change = now
                await self._record(current.status or "")
            else:
                if woken_by_poke:
                    # A poke asked for a fresh look: report the check even when nothing
                    # moved, so a my_tasks wait in the thread sees the refresh land.
                    await self._record(current.status or "")
                if not stale_sent and now - last_change >= stale_after:
                    stale_sent = True
                    if nudge_on:
                        # One offer per stale period: the button lives on this notice
                        # alone, and only a nudge that runs starts the next period.
                        nonce = ""
                        if agent.follow_up.nudge and nudges_used < agent.follow_up.max_nudges:
                            offer = False
                            try:
                                offer = await self._act(
                                    AgentActivities.nudge_offer, self._spec, task_id, item.page_id
                                )
                            except ActivityError as err:
                                error_type, slack_code = _failure_cause(err)
                                workflow.logger.warning(
                                    "activity nudge_offer failed after retries; continuing "
                                    "tenant_id=%s task_id=%s error=%s slack_code=%s",
                                    ctx.tenant_id,
                                    task_id,
                                    error_type,
                                    slack_code,
                                )
                            if offer:
                                nonce = str(workflow.uuid4())
                                self._nudge_nonce = nonce
                        await self._try(
                            AgentActivities.post_stale_notice,
                            self._spec,
                            task_id,
                            f"{task_id}:stale:{nudges_used}",
                            agent.follow_up.stale_after_days,
                            nonce,
                        )
                    else:
                        await self._notice(
                            task_notices.STALE,
                            f"{task_id}:stale",
                            task_id,
                            subject=current.title,
                            days=agent.follow_up.stale_after_days,
                        )
            item = NotionItem(
                page_id=item.page_id, url=item.url, title=current.title, status=current.status
            )

    async def _stop_for_tenant_disabled(
        self, spec: TaskSpec, task_id: str, status: str = ""
    ) -> str:
        """The tenant's app was uninstalled: end cleanly with no Slack post.

        The token is deleted, so no card redraw or thread line can land; the task's
        final state is still recorded for ``my_tasks``. A write in flight when the
        uninstall landed cannot be confirmed either way (the runtime is gone); the
        task says nothing rather than claim it was not filed.
        """
        workflow.logger.info(
            "task ended: tenant uninstalled tenant_id=%s task_id=%s",
            spec.ctx.tenant_id,
            task_id,
        )
        self._state = "cancelled"
        await self._record(status)
        return self._state

    async def _stop_for_agent_off(
        self, spec: TaskSpec, task_id: str, card_ts: str, agent_name: str
    ) -> str:
        """The agent was turned off after the approval and before the write: nothing was written."""
        await self._try(
            AgentActivities.update_card_line,
            spec,
            task_id,
            card_ts,
            self._closing(agent_off_card_text(agent_name)),
        )
        await self._say_call_stopped(spec, task_id, agent_off_card_text(agent_name))
        self._state = "cancelled"
        await self._record()
        return self._state

    async def _stop_for_agent_unavailable(
        self, spec: TaskSpec, task_id: str, card_ts: str, agent_name: str
    ) -> str:
        """The agent's grants broke after the approval and before the write: nothing was written."""
        await self._try(
            AgentActivities.update_card_line,
            spec,
            task_id,
            card_ts,
            self._closing(agent_unavailable_text(agent_name)),
        )
        await self._say_call_stopped(spec, task_id, agent_unavailable_text(agent_name))
        self._state = "cancelled"
        await self._record()
        return self._state

    async def _run_comment(
        self, spec: TaskSpec, task_id: str, card_ts: str, agent_name: str
    ) -> str:
        """Post the approved comment once. There is nothing to watch afterwards."""
        self._state = "executing"
        await self._record()
        payload = {} if self._refs else spec.payload
        title, item_url = payload.get("item_title", ""), payload.get("item_url", "")
        try:
            await self._act_write(AgentActivities.add_notion_comment, spec, task_id)
        except ActivityError as err:
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            if _is_agent_off(err):
                return await self._stop_for_agent_off(spec, task_id, card_ts, agent_name)
            if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                return await self._stop_for_agent_unavailable(spec, task_id, card_ts, agent_name)
            await self._raise_if_broken(spec, err)
            if workflow.patched(RECONCILE_PATCH) and not _is_permanent(err):
                found = await self._reconcile(
                    AgentActivities.reconcile_notion_comment, spec, task_id
                )
                if found is None:
                    await self._try(
                        AgentActivities.update_card, spec, task_id, card_ts, "Not confirmed"
                    )
                    await self._notice(
                        task_notices.NOT_CONFIRMED_COMMENT,
                        f"{task_id}:failed",
                        task_id,
                        url=item_url,
                    )
                    self._state = "failed"
                    await self._record()
                    return self._state
            else:
                reason = self._closing(_reason(err))
                await self._try(
                    AgentActivities.update_card, spec, task_id, card_ts, f"Failed: {reason}"
                )
                await self._notice(
                    task_notices.FAILED_COMMENT,
                    f"{task_id}:failed",
                    task_id,
                    subject=title,
                    reason=reason,
                )
                self._state = "failed"
                await self._record()
                return self._state
        await self._try(AgentActivities.update_card, spec, task_id, card_ts, "Commented")
        await self._notice(
            task_notices.COMMENTED,
            f"{task_id}:commented",
            task_id,
            subject=title,
            url=item_url,
        )
        self._state = "done"
        await self._record()
        return self._state

    async def _run_append(self, spec: TaskSpec, task_id: str, card_ts: str, agent_name: str) -> str:
        """Append the approved row to the granted Sheet once (D-48). Nothing to watch after."""
        self._state = "executing"
        await self._record()
        payload = {} if self._refs else spec.payload
        title, item_url = payload.get("item_title", ""), payload.get("item_url", "")
        try:
            await self._act_write(AgentActivities.append_sheet_row, spec, task_id)
        except ActivityError as err:
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            if _is_agent_off(err):
                return await self._stop_for_agent_off(spec, task_id, card_ts, agent_name)
            if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                return await self._stop_for_agent_unavailable(spec, task_id, card_ts, agent_name)
            await self._raise_if_broken(spec, err)
            if workflow.patched(RECONCILE_PATCH) and not _is_permanent(err):
                found = await self._reconcile(AgentActivities.reconcile_sheet_append, spec, task_id)
                if found is None:
                    await self._try(
                        AgentActivities.update_card, spec, task_id, card_ts, "Not confirmed"
                    )
                    await self._notice(
                        task_notices.NOT_CONFIRMED_APPEND,
                        f"{task_id}:failed",
                        task_id,
                        url=item_url,
                    )
                    self._state = "failed"
                    await self._record()
                    return self._state
            else:
                reason = self._closing(_reason(err))
                await self._try(
                    AgentActivities.update_card, spec, task_id, card_ts, f"Failed: {reason}"
                )
                await self._notice(
                    task_notices.FAILED_APPEND,
                    f"{task_id}:failed",
                    task_id,
                    subject=title,
                    reason=reason,
                )
                self._state = "failed"
                await self._record()
                return self._state
        await self._try(AgentActivities.update_card, spec, task_id, card_ts, "Appended")
        await self._notice(
            task_notices.APPENDED,
            f"{task_id}:appended",
            task_id,
            subject=title,
            url=item_url,
        )
        self._state = "done"
        await self._record()
        return self._state

    async def _run_create_doc(
        self, spec: TaskSpec, task_id: str, card_ts: str, agent_name: str
    ) -> str:
        """Copy the approved template into its folder once (D-49). Nothing to watch after."""
        self._state = "executing"
        await self._record()
        payload = {} if self._refs else spec.payload
        title, item_url = payload.get("item_title", ""), payload.get("item_url", "")
        try:
            await self._act_write(AgentActivities.create_drive_doc, spec, task_id)
        except ActivityError as err:
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            if _is_agent_off(err):
                return await self._stop_for_agent_off(spec, task_id, card_ts, agent_name)
            if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                return await self._stop_for_agent_unavailable(spec, task_id, card_ts, agent_name)
            await self._raise_if_broken(spec, err)
            if workflow.patched(RECONCILE_PATCH) and not _is_permanent(err):
                found = await self._reconcile(AgentActivities.reconcile_drive_doc, spec, task_id)
                if found is None:
                    await self._try(
                        AgentActivities.update_card, spec, task_id, card_ts, "Not confirmed"
                    )
                    await self._notice(
                        task_notices.NOT_CONFIRMED_CREATE_DOC,
                        f"{task_id}:failed",
                        task_id,
                        url=item_url,
                    )
                    self._state = "failed"
                    await self._record()
                    return self._state
            else:
                reason = self._closing(_reason(err))
                await self._try(
                    AgentActivities.update_card, spec, task_id, card_ts, f"Failed: {reason}"
                )
                await self._notice(
                    task_notices.FAILED_CREATE_DOC,
                    f"{task_id}:failed",
                    task_id,
                    subject=title,
                    reason=reason,
                )
                self._state = "failed"
                await self._record()
                return self._state
        await self._try(AgentActivities.update_card, spec, task_id, card_ts, "Created")
        await self._notice(
            task_notices.CREATED,
            f"{task_id}:created",
            task_id,
            subject=title,
            url=item_url,
        )
        self._state = "done"
        await self._record()
        return self._state

    async def _run_replace_section(
        self, spec: TaskSpec, task_id: str, card_ts: str, agent_name: str
    ) -> str:
        """Replace the approved section of the granted Doc once (D-50). Nothing to watch after.

        The revision is the lock: a Doc that moved since the read refuses with nothing written
        (a permanent refusal, the thread carries the reason); a retry after a lost response finds
        the section already holding the approved text. When the retries run out and the look
        cannot confirm, the task says so and points to the Doc, never that nothing was written.

        A task whose tool is ``suggest_edit`` (D-54) runs the same steps and says "suggested"
        where this one says "replaced": the activities read the tool, so only the lines differ.
        A task made before the tool existed never has that tool, so its commands are unchanged.
        Suggested edits anywhere in a Doc (``suggest_doc_edit``, D-62) say so in their own lines,
        as a change to a slide does, which ``notice_text`` tells apart by the kind of task.
        """
        self._state = "executing"
        await self._record()
        anywhere = spec.tool_name == "suggest_doc_edit"
        suggest = anywhere or spec.tool == "suggest_edit"
        payload = {} if self._refs else spec.payload
        title, item_url = payload.get("item_title", ""), payload.get("item_url", "")
        done_ref = None
        try:
            done_ref = await self._act_write(AgentActivities.replace_doc_section, spec, task_id)
        except ActivityError as err:
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            if _is_agent_off(err):
                return await self._stop_for_agent_off(spec, task_id, card_ts, agent_name)
            if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                return await self._stop_for_agent_unavailable(spec, task_id, card_ts, agent_name)
            await self._raise_if_broken(spec, err)
            if workflow.patched(RECONCILE_PATCH) and not _is_permanent(err):
                found = await self._reconcile(
                    AgentActivities.reconcile_drive_section, spec, task_id
                )
                if found is None:
                    await self._try(
                        AgentActivities.update_card, spec, task_id, card_ts, "Not confirmed"
                    )
                    await self._notice(
                        task_notices.NOT_CONFIRMED_SUGGEST_EDIT
                        if suggest
                        else task_notices.NOT_CONFIRMED_REPLACE_SECTION,
                        f"{task_id}:failed",
                        task_id,
                        url=item_url,
                    )
                    self._state = "failed"
                    await self._record()
                    return self._state
                done_ref = found
            else:
                reason = self._closing(_reason(err))
                await self._try(
                    AgentActivities.update_card, spec, task_id, card_ts, f"Failed: {reason}"
                )
                await self._notice(
                    task_notices.FAILED_SUGGEST_EDIT
                    if suggest
                    else task_notices.FAILED_REPLACE_SECTION,
                    f"{task_id}:failed",
                    task_id,
                    subject=title,
                    reason=reason,
                )
                self._state = "failed"
                await self._record()
                return self._state
        # A suggested edit whose section already read as approved (the owner accepted the
        # suggestion before a retry looked) has no suggestion to point to: it says so (D-54).
        accepted = suggest and done_ref == ""
        done_line = task_notices.REPLACED
        if anywhere:
            done_line = (
                task_notices.SUGGEST_IN_DOC_ALREADY_ACCEPTED
                if accepted
                else task_notices.SUGGESTED_IN_DOC
            )
        elif suggest:
            done_line = (
                task_notices.SUGGEST_ALREADY_ACCEPTED if accepted else task_notices.SUGGESTED
            )
        await self._try(
            AgentActivities.update_card,
            spec,
            task_id,
            card_ts,
            "Changed"
            if spec.tool_name == REPLACE_SLIDE_TEXT
            else "Suggested"
            if suggest and not accepted
            else "Replaced"
            if not suggest
            else "Accepted",
        )
        await self._notice(
            done_line,
            f"{task_id}:replaced",
            task_id,
            subject=title,
            url=item_url,
        )
        self._state = "done"
        await self._record()
        return self._state

    async def _run_event(self, spec: TaskSpec, task_id: str, card_ts: str, agent_name: str) -> str:
        """Make the approved change to the calendar once. Nothing to watch after."""
        self._state = "executing"
        await self._record()
        outcome: EventOutcome | None
        try:
            outcome = await self._act_write(AgentActivities.write_calendar_event, spec, task_id)
        except ActivityError as err:
            if is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            if _is_agent_off(err):
                return await self._stop_for_agent_off(spec, task_id, card_ts, agent_name)
            if _is_agent_unavailable(err):
                return await self._stop_for_agent_unavailable(spec, task_id, card_ts, agent_name)
            await self._raise_if_broken(spec, err)
            if _is_permanent(err):
                reason = self._closing(_reason(err))
                return await self._end_event(
                    task_id, card_ts, f"Failed: {reason}", task_notices.FAILED_EVENT, reason
                )
            outcome = await self._reconcile(AgentActivities.reconcile_calendar_event, spec, task_id)
            if outcome is None:
                return await self._end_event(
                    task_id, card_ts, "Not confirmed", task_notices.NOT_CONFIRMED_EVENT
                )
        return await self._end_event(
            task_id,
            card_ts,
            "Moved" if spec.tool_name == MOVE_EVENT else "Created",
            task_notices.EVENT_SINCE_DELETED if outcome.deleted else task_notices.EVENT_WRITTEN,
            state="done",
        )

    async def _end_event(
        self,
        task_id: str,
        card_ts: str,
        card: str,
        notice: str,
        reason: str = "",
        state: str = "failed",
    ) -> str:
        await self._try(AgentActivities.update_card, self._spec, task_id, card_ts, card)
        await self._notice(notice, f"{task_id}:{state}", task_id, reason=reason)
        self._state = state
        await self._record()
        return state

    async def _run_call(self, spec: TaskSpec, task_id: str, card_ts: str) -> str:
        """Send the approved change to a system of the tenant's own, at most once.

        Nothing is tried twice once it may have been sent, so a failure of the sending is never
        retried and never offered again: ``settle_call`` finds out what is known of it.
        """
        try:
            why = await self._act(
                AgentActivities.prepare_call, spec, task_id, timeout=CUSTOM_READ_TIMEOUT
            )
            verdict = custom_writes.unsent(why)
            if not why:
                self._state = "executing"
                await self._record()
                verdict = await workflow.execute_activity_method(
                    AgentActivities.send_call,
                    args=[spec, task_id],
                    start_to_close_timeout=CUSTOM_WRITE_TIMEOUT,
                    heartbeat_timeout=WRITE_HEARTBEAT_TIMEOUT,
                    retry_policy=RetryPolicy(maximum_attempts=1),
                )
        except ActivityError as err:
            if is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            verdict = await self._settle_call(spec, task_id)
        if verdict == custom_writes.unsent(custom_writes.SIGNED_OUT):
            line = await self._broken_line(spec)
            if line is not None:
                # Offered again as a change that was never started: nothing was sent.
                self._state = "awaiting_approval"
                raise _Reoffer(line)
            # The connection is back already: the task ends, so its change is closed for good.
            verdict = await self._settle_call(spec, task_id)
        await self._try(
            AgentActivities.update_card, spec, task_id, card_ts, custom_writes.card_line(verdict)
        )
        await self._notice(task_notices.CALL_ENDED, f"{task_id}:ended", task_id, status=verdict)
        self._state = "done" if verdict == custom_writes.DONE else "failed"
        unknown = verdict == custom_writes.UNKNOWN
        await self._record(custom_writes.UNKNOWN_STATUS if unknown else "")
        return self._state

    async def _settle_call(self, spec: TaskSpec, task_id: str) -> str:
        """What is known of a call whose sender didn't say. Asked until no sender can be left."""
        try:
            return await workflow.execute_activity_method(
                AgentActivities.settle_call,
                args=[spec, task_id],
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                schedule_to_close_timeout=SETTLE_FOR,
                retry_policy=SETTLE_RETRY,
            )
        except ActivityError:
            return custom_writes.UNKNOWN

    async def _say_call_stopped(self, spec: TaskSpec, task_id: str, line: str) -> None:
        """An approved change that was stopped is named in the thread too, where no card says
        so (a change nobody asked for) or its kind calls for it."""
        if spec.set_up_by:
            await self._say(self._try, self._closing(line), f"{task_id}:ended")
        elif spec.tool_name == CALL_TOOL:
            await self._notice(task_notices.CALL_STOPPED, f"{task_id}:ended", task_id, reason=line)

    async def _run_comment_under_policy(self, spec: TaskSpec, task_id: str, agent_name: str) -> str:
        """Post the comment the tenant's policy allows, without a card (D-43).

        The write is the same exactly-once comment write, with no approval row and
        outcome 'policy'. The same pre-write re-check a carded write gets runs first,
        without the approval row: a channel paused or an audience lost since the turn's
        check stops the comment, and the thread carries the line the card would show.
        There is no card to update, so a refusal or a failure says so in the thread.
        There is nothing to watch afterwards.
        """
        try:
            stopped = await self._act(AgentActivities.check_before_write, spec, task_id)
        except ActivityError as err:
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            # The check could not be completed: fail closed, nothing is written.
            stopped = UNCHECKED_CARD_TEXT
        if stopped is not None:
            await self._notice(
                task_notices.STOPPED_COMMENT, f"{task_id}:failed", task_id, reason=stopped
            )
            self._state = "cancelled"
            await self._record()
            return self._state
        self._state = "executing"
        await self._record()
        payload = {} if self._refs else spec.payload
        title, item_url = payload.get("item_title", ""), payload.get("item_url", "")
        try:
            await self._act_write(AgentActivities.add_notion_comment, spec, task_id)
        except ActivityError as err:
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            stopped_text = None
            if _is_agent_off(err):
                stopped_text = agent_off_text(agent_name)
            elif workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                stopped_text = agent_unavailable_text(agent_name)
            if stopped_text is not None:
                await self._notice(
                    task_notices.FAILED_COMMENT,
                    f"{task_id}:failed",
                    task_id,
                    subject=title,
                    reason=stopped_text,
                )
                self._state = "cancelled"
                await self._record()
                return self._state
            if workflow.patched(RECONCILE_PATCH) and not _is_permanent(err):
                found = await self._reconcile(
                    AgentActivities.reconcile_notion_comment, spec, task_id
                )
                if found is None:
                    await self._notice(
                        task_notices.NOT_CONFIRMED_COMMENT,
                        f"{task_id}:failed",
                        task_id,
                        url=item_url,
                    )
                    self._state = "failed"
                    await self._record()
                    return self._state
            else:
                reason = self._closing(_reason(err))
                await self._notice(
                    task_notices.FAILED_COMMENT,
                    f"{task_id}:failed",
                    task_id,
                    subject=title,
                    reason=reason,
                )
                self._state = "failed"
                await self._record()
                return self._state
        await self._notice(
            task_notices.COMMENTED_NO_APPROVAL,
            f"{task_id}:commented",
            task_id,
            subject=title,
            url=item_url,
        )
        self._state = "done"
        await self._record()
        return self._state

    async def _run_suggest_under_policy(self, spec: TaskSpec, task_id: str, agent_name: str) -> str:
        """Suggest the edit the tenant's policy allows, without a card (D-43, D-54).

        The same exactly-once suggest write as an approved one, with no approval row and
        outcome 'policy', behind the same pre-write re-check. There is no card to update,
        so a refusal or a failure says so in the thread. Nothing to watch afterwards.
        """
        try:
            stopped = await self._act(AgentActivities.check_before_write, spec, task_id)
        except ActivityError as err:
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            # The check could not be completed: fail closed, nothing is written.
            stopped = UNCHECKED_CARD_TEXT
        if stopped is not None:
            await self._notice(
                task_notices.STOPPED_COMMENT, f"{task_id}:failed", task_id, reason=stopped
            )
            self._state = "cancelled"
            await self._record()
            return self._state
        self._state = "executing"
        await self._record()
        payload = {} if self._refs else spec.payload
        title, item_url = payload.get("item_title", ""), payload.get("item_url", "")
        done_ref = None
        try:
            done_ref = await self._act_write(AgentActivities.replace_doc_section, spec, task_id)
        except ActivityError as err:
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            stopped_text = None
            if _is_agent_off(err):
                stopped_text = agent_off_text(agent_name)
            elif workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                stopped_text = agent_unavailable_text(agent_name)
            if stopped_text is not None:
                await self._notice(
                    task_notices.FAILED_SUGGEST_EDIT,
                    f"{task_id}:failed",
                    task_id,
                    subject=title,
                    reason=stopped_text,
                )
                self._state = "cancelled"
                await self._record()
                return self._state
            if workflow.patched(RECONCILE_PATCH) and not _is_permanent(err):
                done_ref = await self._reconcile(
                    AgentActivities.reconcile_drive_section, spec, task_id
                )
                if done_ref is None:
                    await self._notice(
                        task_notices.NOT_CONFIRMED_SUGGEST_EDIT,
                        f"{task_id}:failed",
                        task_id,
                        url=item_url,
                    )
                    self._state = "failed"
                    await self._record()
                    return self._state
            else:
                reason = self._closing(_reason(err))
                # "since you approved" is wrong with no card: say what happened instead.
                if DOC_MOVED_TEXT in reason:
                    reason = task_notices.DOC_MOVED_NO_APPROVAL_TEXT
                await self._notice(
                    task_notices.FAILED_SUGGEST_EDIT,
                    f"{task_id}:failed",
                    task_id,
                    subject=title,
                    reason=reason,
                )
                self._state = "failed"
                await self._record()
                return self._state
        await self._notice(
            task_notices.SUGGEST_ALREADY_ACCEPTED
            if done_ref == ""
            else task_notices.SUGGESTED_NO_APPROVAL,
            f"{task_id}:replaced",
            task_id,
            subject=title,
            url=item_url,
        )
        self._state = "done"
        await self._record()
        return self._state

    async def _start_nudge(
        self, task_id: str, item: NotionItem, database_id: str, nudges_used: int, stale_days: int
    ) -> None:
        """Draft the nudge and start its task: one approval card for both effects.

        The watch keeps watching while the card waits. The nudge task reports back
        when its comment lands; only then does the stale clock restart. A nudge that
        is declined, expires or fails reports nothing: the period's offer is spent.
        """
        ctx = self._spec.ctx
        child_id = ids.task_id(ctx.tenant_id, str(workflow.uuid4()))
        try:
            prepared: NudgePrepared = await self._act(
                AgentActivities.prepare_nudge, self._spec, task_id, item.page_id, child_id
            )
        except ActivityError as err:
            error_type, slack_code = _failure_cause(err)
            workflow.logger.warning(
                "activity prepare_nudge failed after retries; continuing "
                "tenant_id=%s task_id=%s error=%s slack_code=%s",
                ctx.tenant_id,
                task_id,
                error_type,
                slack_code,
            )
            self._nudge_nonce = ""
            await self._try(
                AgentActivities.clear_stale_offer,
                self._spec,
                task_id,
                f"{task_id}:stale:{nudges_used}",
                stale_days,
            )
            await self._notice(
                task_notices.NUDGE_PREPARE_FAILED,
                f"{task_id}:nudge-failed:{nudges_used}",
                task_id,
                subject=item.title,
            )
            return
        self._nudge_nonce = ""
        if prepared.refused:
            await self._notice(
                task_notices.NUDGE_SELF,
                f"{task_id}:nudge-self:{nudges_used}",
                task_id,
                subject=item.title,
            )
            return
        spec = TaskSpec(
            ctx=ctx,
            tool_name="nudge",
            payload={},
            approval_nonce=str(workflow.uuid4()),
            draft_ref=child_id,
            revision=1,
            database_id=database_id,
            parent_id=task_id,
            nudge_dm=prepared.dm,
            connector=NOTION,
        )
        await workflow.start_child_workflow(
            TaskWorkflow.run, spec, id=child_id, parent_close_policy=ParentClosePolicy.ABANDON
        )
        self._nudge_child = child_id

    async def _run_nudge(self, spec: TaskSpec, task_id: str, card_ts: str, agent_name: str) -> str:
        """Run the approved nudge: the comment first, then the DM, each exactly once.

        A DM failure after the comment reports "commented, couldn't DM" and never
        retries the comment. The watch that started this task is told the comment
        landed, so its stale clock restarts from the nudge.
        """
        self._state = "executing"
        await self._record()
        payload = {} if self._refs else spec.payload
        title, item_url = payload.get("item_title", ""), payload.get("item_url", "")
        try:
            await self._act_write(AgentActivities.nudge_comment, spec, task_id)
        except ActivityError as err:
            if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                return await self._stop_for_tenant_disabled(spec, task_id)
            if _is_agent_off(err):
                return await self._stop_for_agent_off(spec, task_id, card_ts, agent_name)
            if workflow.patched(AGENT_UNAVAILABLE_PATCH) and _is_agent_unavailable(err):
                return await self._stop_for_agent_unavailable(spec, task_id, card_ts, agent_name)
            await self._raise_if_broken(spec, err)
            if workflow.patched(RECONCILE_PATCH) and not _is_permanent(err):
                found = await self._reconcile(
                    AgentActivities.reconcile_notion_comment, spec, task_id
                )
                if found is None:
                    await self._try(
                        AgentActivities.update_card, spec, task_id, card_ts, "Not confirmed"
                    )
                    await self._notice(
                        task_notices.NOT_CONFIRMED_COMMENT,
                        f"{task_id}:failed",
                        task_id,
                        url=item_url,
                    )
                    self._state = "failed"
                    await self._record()
                    return self._state
            else:
                reason = self._closing(_reason(err))
                await self._try(
                    AgentActivities.update_card, spec, task_id, card_ts, f"Failed: {reason}"
                )
                await self._notice(
                    task_notices.FAILED_COMMENT,
                    f"{task_id}:failed",
                    task_id,
                    subject=title,
                    reason=reason,
                )
                self._state = "failed"
                await self._record()
                return self._state
        # The comment landed. The DM runs once; whatever happens to it, the comment
        # is never attempted again. A nudge with no Slack match has no DM to run.
        dm_ts = ""
        if spec.nudge_dm:
            try:
                dm_ts = await self._act_write(AgentActivities.nudge_dm, spec, task_id)
            except ActivityError as err:
                if workflow.patched(TENANT_DISABLED_PATCH) and is_tenant_disabled(err):
                    return await self._stop_for_tenant_disabled(spec, task_id)
                await self._try(
                    AgentActivities.update_card, spec, task_id, card_ts, "Commented, DM failed"
                )
                await self._notice(
                    task_notices.NUDGE_NO_DM, f"{task_id}:nudge-no-dm", task_id, subject=title
                )
                await self._report_nudge_done(spec, task_id)
                self._state = "done"
                await self._record()
                return self._state
        await self._try(
            AgentActivities.update_card, spec, task_id, card_ts, "Nudged" if dm_ts else "Commented"
        )
        await self._notice(
            task_notices.NUDGED if dm_ts else task_notices.NUDGE_COMMENTED,
            f"{task_id}:nudged",
            task_id,
            subject=title,
        )
        await self._report_nudge_done(spec, task_id)
        self._state = "done"
        await self._record()
        return self._state

    async def _report_nudge_done(self, spec: TaskSpec, task_id: str) -> None:
        """Tell the watch the nudge's comment landed, so it restarts the stale clock.

        Best-effort: the watch may have ended while the card waited (the item is done
        or the watch ran out); the nudge still ran, and the report is then dropped.
        """
        if not spec.parent_id:
            return
        try:
            await workflow.get_external_workflow_handle(spec.parent_id).signal(
                "nudge_done", NudgeDone(task_id)
            )
        except Exception:  # noqa: BLE001 - the report is best-effort; the nudge already ran
            workflow.logger.warning(
                "nudge report not delivered tenant_id=%s task_id=%s parent_id=%s",
                spec.ctx.tenant_id,
                task_id,
                spec.parent_id,
            )

    async def _store_edit(self, e: EditRequest) -> None:
        """Store the saved edit as the next revision of the draft, then redraw the card.

        The new revision and its nonce replace the old only once the activity has stored
        it, and a decision is ignored until then (see ``decision``).
        """
        try:
            applied: bool = await self._act(AgentActivities.apply_edit, self._spec, e.edit_id)
        except ActivityError:
            applied = False
        self._edit_pending = None
        if not applied:
            workflow.logger.warning("ignored edit: the stored values were not accepted")
            return
        self._spec = dataclasses.replace(
            self._spec,
            revision=self._spec.revision + 1,
            approval_nonce=str(workflow.uuid4()),
        )
        self._edits += 1
        self._refresh_due = True

    async def _notice(
        self,
        kind: str,
        idem_key: str,
        task_id: str,
        *,
        subject: str = "",
        reason: str = "",
        url: str = "",
        status: str = "",
        days: int = 0,
    ) -> None:
        """Post one of the task's thread lines; a failure to post does not end the task.

        A task with a stored draft names only the kind: ``post_task_notice`` reads the title
        or comment it mentions. A task that carries its payload writes the line here, from
        ``subject`` and ``url``.
        """
        ctx = self._spec.ctx
        if self._refs:
            await self._try(
                AgentActivities.post_task_notice,
                self._spec,
                task_id,
                kind,
                idem_key,
                reason,
                status,
                days,
            )
            return
        text = task_notices.notice_text(
            kind,
            subject=subject or _subject(self._spec),
            reason=reason,
            url=url,
            status=status,
            requester=ctx.requester_user_id,
            days=days,
            write_started=self._spec.no_edit,
        )
        await self._try(AgentActivities.post_in_thread, ctx, text, idem_key)

    async def _say(self, run, line: str, idem_key: str, kind: str = "") -> None:
        """Post ``line`` in the thread. ``run`` is ``_act`` or ``_try``. For a change nobody
        asked for the words around it are ``agentos.proposals``' own, for ``kind``."""
        if self._spec.set_up_by:
            task_id = workflow.info().workflow_id
            kind = kind or task_notices.PROPOSAL_STOPPED
            await self._notice(kind, idem_key, task_id, reason=line)
            return
        await run(AgentActivities.post_in_thread, self._spec.ctx, line, idem_key)

    async def _record(self, status: str = "", listed: str = "") -> None:
        """Record the task's state in the platform's store, for the asker's ``my_tasks``.

        Best-effort: a failed record never ends the task. The activity reads the item's
        title and link from the stored draft or the write's result; the workflow carries
        only its state, the status and the time. Histories recorded before the store
        existed never record (the patch marker is absent). ``listed`` records another
        state than the workflow's own (a watch that ended without the item being done is
        ``untracked``, while the workflow still returns ``done``).
        """
        if not workflow.patched(TASK_RECORD_PATCH):
            return
        await self._try(
            AgentActivities.record_task_state,
            self._spec,
            workflow.info().workflow_id,
            listed or self._state,
            status,
            workflow.now(),
        )

    async def _try(self, method, *args, timeout: timedelta = ACTIVITY_TIMEOUT) -> None:
        """Run an activity whose failure must not end the task (a card redraw, a notice)."""
        try:
            await self._act(method, *args, timeout=timeout)
        except ActivityError as err:
            error_type, slack_code = _failure_cause(err)
            workflow.logger.warning(
                "activity %s failed after retries; continuing tenant_id=%s task_id=%s error=%s slack_code=%s",
                method.__name__,
                self._spec.ctx.tenant_id,
                workflow.info().workflow_id,
                error_type,
                slack_code,
            )

    async def _act_write(self, method, *args):
        """Run an approved write. New histories heartbeat it, so a stuck attempt is cancelled."""
        if not workflow.patched(RECONCILE_PATCH):
            return await self._act(method, *args)
        return await workflow.execute_activity_method(
            method,
            args=list(args),
            start_to_close_timeout=WRITE_TIMEOUT,
            heartbeat_timeout=WRITE_HEARTBEAT_TIMEOUT,
            retry_policy=RETRY,
        )

    async def _reconcile(self, method, spec: TaskSpec, task_id: str):
        """Look for a write whose retries ran out: a few tries, a timer between them.

        Returns what the activity found, or None when no look found it. A look that fails
        counts as not found: the answer is then "could not confirm", never "not filed".
        """
        for attempt in range(RECONCILE_TRIES):
            if attempt:
                await workflow.sleep(RECONCILE_INTERVAL)
            try:
                found = await workflow.execute_activity_method(
                    method,
                    args=[spec, task_id],
                    start_to_close_timeout=ACTIVITY_TIMEOUT,
                    retry_policy=RECONCILE_RETRY,
                )
            except ActivityError:
                continue
            if found is not None:
                return found
        return None

    async def _act(self, method, *args, timeout: timedelta = ACTIVITY_TIMEOUT):
        """Run an activity. One given longer than usual heartbeats, so a stuck try ends early."""
        return await workflow.execute_activity_method(
            method,
            args=list(args),
            start_to_close_timeout=timeout,
            heartbeat_timeout=None if timeout == ACTIVITY_TIMEOUT else WRITE_HEARTBEAT_TIMEOUT,
            retry_policy=RETRY,
        )


def _hop_due() -> bool:
    """True when this run's history is long enough that the watch should start a new run."""
    info = workflow.info()
    return info.is_continue_as_new_suggested() or info.get_current_history_length() >= (
        WATCH_HISTORY_BOUND
    )


def _subject(spec: TaskSpec) -> str:
    """The title a task that carries its payload is about (empty for one with a stored draft)."""
    return task_notices.subject(spec.tool_name, spec.payload)


def _is_permanent(err: ActivityError) -> bool:
    """True when a retry cannot help: the activity said so, rather than running out of tries."""
    cause = err.cause
    return isinstance(cause, ApplicationError) and cause.non_retryable


def _is_agent_off(err: ActivityError) -> bool:
    """True when the activity refused because an admin turned the agent off."""
    cause = err.cause
    return isinstance(cause, ApplicationError) and cause.type == "AgentOff"


def _is_view_only(err: ActivityError) -> bool:
    """True when the Doc can be read but not written: the message says who to share it with."""
    cause = err.cause
    return isinstance(cause, ApplicationError) and cause.type == VIEW_ONLY_ERROR


def _is_agent_unavailable(err: ActivityError) -> bool:
    """True when the activity refused because the agent's grant check failed.

    A watch never matches this: its poll fails retryably, so the watch keeps polling
    and resumes when a check passes. The draft, card and write paths stop clean.
    """
    cause = err.cause
    return isinstance(cause, ApplicationError) and cause.type == "AgentUnavailable"


def _reason(err: ActivityError) -> str:
    cause = err.cause
    if isinstance(cause, ApplicationError):
        return cause.message
    return str(cause or err)


def _failure_cause(err: ActivityError) -> tuple[str, str]:
    """The failure's exception type and, for a Slack API failure, Slack's error code.

    The innermost application error in the cause chain names the type. A Slack code is
    read out of its message, which is never logged itself: it can quote card or payload
    text. Only names, IDs and codes reach the log.
    """
    app: ApplicationError | None = None
    cause: BaseException | None = err.cause
    while cause is not None:
        if isinstance(cause, ApplicationError):
            app = cause
        cause = cause.__cause__
    if app is None:
        return type(err.cause or err).__name__, ""
    error_type = app.type or type(app).__name__
    code = ""
    if error_type == "SlackApiError":
        match = re.search(r"'error': '([a-z_]+)'", app.message)
        code = match.group(1) if match else ""
    return error_type, code


def _done_values(agent: AgentVersion, database_id: str) -> list[str]:
    for grant in agent.grants.notion_databases:
        if normalize_id(grant.id) == normalize_id(database_id):
            return list(grant.done_values)
    return []
