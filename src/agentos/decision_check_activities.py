"""The steps of a check of a draft on its decisions. ``workflows.decision_check`` calls them.

Each decision is a search like any other, for a version that is tried, without a channel. It is
opened here with the typed words in place of a thread, and closed here as codes and keys.

* A check that was asked to stop, or that somebody closed, does nothing more: every step of its
  searches looks at its row first, and so does each paid call.
* A result is stored before the search's words are deleted, and only once. So a step whose answer
  was lost may run again, when nothing is left to count.
* No words of a decision or a document stay in the search's rows after a check, however it ended.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field

from temporalio import activity

from agentos import decision_checks as checks
from agentos import ids
from agentos import rollout_store as rows
from agentos.activities import AgentActivities
from agentos.connectors.notion import normalize_id
from agentos.decision_activities import DecisionActivities, _ended
from agentos.decision_checks import CaseOutcome, DecisionCheckStore, DecisionRun, place_key
from agentos.decision_thread import NO_MODEL, Thread
from agentos.finding import Verdict
from agentos.knowledge.drive_search import connector_of
from agentos.knowledge.reads import KnowledgeReadStore
from agentos.knowledge.search import readable_roots
from agentos.rollout_activities import DRAFT_CHANGED, NOT_LIVE, FindRef, _Now, _step
from agentos.rollout_store import Rollout, RolloutClosed, RolloutStore
from agentos.slack_format import name_as_code
from agentos.switches import NOTION, read_state
from agentos.test_sets import run_definition_sha256

log = logging.getLogger("agentos.rollouts")


@dataclass
class CheckLoad:
    """What a check goes through: the version and the IDs of its decisions."""

    version: int
    case_ids: list[str] = field(default_factory=list)


class DecisionCheckActivities(DecisionActivities):
    """The steps of a check, those of its searches included."""

    def __init__(
        self,
        turn: AgentActivities,
        store: RolloutStore,
        reads: KnowledgeReadStore,
        checked: DecisionCheckStore,
        **more: Callable[[], float],
    ):
        super().__init__(turn, store, reads, **more)
        self._checks = checked

    def all(self) -> list:
        return [
            *super().all(),
            self.load_check,
            self.open_case,
            self.finish_case,
            self.close_check,
            self.tell_check,
        ]

    async def _begin(
        self,
        ref: FindRef,
        states: tuple[str, ...] = (rows.FINDING,),
        until: float | None = None,
    ) -> _Now:
        """Also ends a check whose draft was changed. Who may see its results follows from what
        the draft read when it began, so it must not read by any other grants."""
        run = await self._going(ref.tenant_id, ref.test_run_id) if ref.test_run_id else None
        now = await super()._begin(ref, states, until)
        if run is not None and run_definition_sha256(now.agent) != run.definition_sha256:
            raise _ended(DRAFT_CHANGED)
        return now

    async def _going(self, tenant_id: str, run_id: str) -> DecisionRun:
        """The check. Raises ``RolloutClosed`` when it is over or is to stop."""
        run = await self._checks.get_run(tenant_id, run_id)
        if run is None or run.status != checks.RUNNING or run.stop_asked_at is not None:
            raise RolloutClosed(run_id)
        return run

    @activity.defn(name="load_decision_check")
    async def load_check(self, tenant_id: str, run_id: str) -> CheckLoad:
        async with _step(FindRef(tenant_id, run_id)):
            self.turn.registry.get(tenant_id)
            run = await self._going(tenant_id, run_id)
            return CheckLoad(run.version, list(run.case_ids))

    @activity.defn(name="open_decision_case")
    async def open_case(self, ref: FindRef, case_id: str) -> str:
        """Open the search of a decision, with its words as the message of who started the check.
        Returns the hash of those words, or "" when the decision was removed."""
        async with _step(ref):
            run = await self._going(ref.tenant_id, ref.test_run_id)
            cases = await self._checks.cases(ref.tenant_id, run.agent_id, run.version)
            case = next((c for c in cases if c.case_id == case_id), None)
            if case is None:
                return ""
            now = self.turn.clock()
            await self._store.open(
                Rollout(
                    ref.tenant_id,
                    ref.rollout_id,
                    run.agent_id,
                    now,
                    now,
                    requester_user_id=run.started_by,
                    asked_text=case.decision,
                    thread=Thread(tag_ts=f"{now.timestamp():.6f}", complete=True),
                )
            )
            # The words of the first attempt count: the decision may have been changed since.
            search = await self._store.get(ref.tenant_id, ref.rollout_id)
            return checks.text_sha256(case.decision if search is None else search.asked_text)

    @activity.defn(name="finish_decision_case")
    async def finish_case(
        self, ref: FindRef, case_id: str, decision_sha256: str, code: str, cut: list[str]
    ) -> None:
        """Store what a decision's search came to, then delete its words. It looks at no switch:
        the result of a check that a switch ended is stored too."""
        async with _step(ref):
            tenant_id, rollout_id = ref.tenant_id, ref.rollout_id
            run = await self._checks.get_run(tenant_id, ref.test_run_id)
            if run is not None and case_id not in run.results:
                result = CaseOutcome(decision_sha256, code, tuple(dict.fromkeys(cut)))
                if code == checks.CHECKED:
                    result = await self._count_case(ref, run, case_id, result)
                elif code == checks.UNCLEAR:
                    search = await self._store.get(tenant_id, rollout_id)
                    if search and search.thread and search.thread.why == NO_MODEL:
                        result = CaseOutcome(decision_sha256, checks.NOT_UNDERSTOOD)
                await self._checks.save_result(tenant_id, ref.test_run_id, case_id, result)
            await self._store.stop(tenant_id, rollout_id)

    async def _count_case(
        self, ref: FindRef, run: DecisionRun, case_id: str, result: CaseOutcome
    ) -> CaseOutcome:
        """``result`` with what was listed, and why each expected document was not."""
        turn, store, tenant_id, rollout_id = self.turn, self._store, ref.tenant_id, ref.rollout_id
        record = await turn.agents.get_version(tenant_id, run.agent_id, run.version)
        search = await store.get(tenant_id, rollout_id)
        if record is None or search is None:
            return CaseOutcome(result.decision_sha256, NOT_LIVE)
        agent = record.agent()
        if run_definition_sha256(agent) != run.definition_sha256:
            return CaseOutcome(result.decision_sha256, DRAFT_CHANGED)
        state = await read_state(turn.switches, tenant_id)
        roots = readable_roots(agent, state)
        off = state.connector_off(NOTION)
        lists = set() if off else {normalize_id(g.id) for g in agent.grants.notion_databases}

        verdicts: dict[str, set[str]] = {}
        for place in await store.places(tenant_id, rollout_id):
            verdicts.setdefault(place_key(place.connector, place.page_id), set()).add(place.verdict)
        shown = {Verdict.CHANGE, Verdict.UNSURE}
        listed = tuple(key for key, met in verdicts.items() if met & shown)
        not_judged = tuple(
            key for key, met in verdicts.items() if Verdict.NOT_JUDGED in met and not met & shown
        )

        cases = await self._checks.cases(tenant_id, run.agent_id, run.version)
        expected = [p for c in cases if c.case_id == case_id for p in c.places]
        absent = [p for p in expected if p.key not in listed]
        found = await store.documents(tenant_id, rollout_id, [p.id for p in absent])
        pages = {place_key(p.connector, p.page_id): p for p in found}
        missed = {}
        for place in absent:
            page = pages.get(place.key)
            scopes = [scope for scope in roots if connector_of(scope) == place.connector]
            stored = turn.knowledge is not None and await turn.knowledge.page_meta(
                tenant_id, scopes, [place.id]
            )
            missed[place.key] = checks.why_missed(
                place,
                page,
                verdicts.get(place.key, ()),
                may_read=page is None
                or page.list_id in lists
                or any(scope in roots for scope in page.scopes),
                source_off=state.connector_off(place.connector),
                indexed=bool(stored),
                lists=search.progress.lists,
            )
        cost = ""
        if turn.usage is not None and not search.spend_unknown:
            spent, unpriced = await turn.usage.spend_for_conversations(tenant_id, [rollout_id])
            cost = "" if unpriced else str(spent)
        return CaseOutcome(
            result.decision_sha256, result.code, result.cut, cost, listed, not_judged, missed
        )

    @activity.defn(name="close_decision_check")
    async def close_check(self, tenant_id: str, run_id: str, failed: bool) -> str:
        """Close the check and delete the words of all its searches, also of one whose last step
        never came. ``failed``: it did not go through all its decisions, because it was asked to
        stop or for another reason. Returns what it is closed as, maybe by somebody else."""
        async with _step(FindRef(tenant_id, run_id)):
            run = await self._checks.get_run(tenant_id, run_id)
            if run is None:
                return checks.FAILED
            for case_id in run.case_ids:
                search = ids.decision_check_rollout_id(tenant_id, run_id, case_id)
                await self._store.stop(tenant_id, search)
            status = checks.DONE
            if failed:
                status = checks.FAILED if run.stop_asked_at is None else checks.STOPPED
            await self._checks.close_run(tenant_id, run_id, status)
            closed = await self._checks.get_run(tenant_id, run_id)
            return status if closed is None else closed.status

    @activity.defn(name="tell_decision_check")
    async def tell_check(self, tenant_id: str, run_id: str, page_url: str) -> None:
        """Tell who started the check that it ended: counts and a link, never a decision."""
        async with _step(FindRef(tenant_id, run_id)):
            self.turn.registry.get(tenant_id)
            run = await self._checks.get_run(tenant_id, run_id)
            if run is None or run.status == checks.RUNNING:
                return
            cases = await self._checks.cases(tenant_id, run.agent_id, run.version)
            await self.turn.tell_starter(
                tenant_id,
                run.started_by,
                (run.agent_id, run.version),
                ids.decision_check_notice_key(run_id),
                lambda name: _ended_text(run, checks.tally(cases, run), name, page_url),
            )


_ENDED = {
    checks.DONE: "is finished",
    checks.STOPPED: "was stopped",
    checks.FAILED: "did not finish",
}


def _ended_text(
    run: DecisionRun, tally: list[tuple[int, str]], agent_name: str, page_url: str
) -> str:
    counts = ", ".join(f"{count} {words}" for count, words in tally)
    text = f"The check of {name_as_code(agent_name)} on decisions {_ENDED[run.status]}: {counts}."
    return f"{text} <{page_url}|See the results>" if page_url else text
