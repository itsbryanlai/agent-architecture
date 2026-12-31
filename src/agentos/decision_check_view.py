"""How the decisions of a version and their latest check read on its page."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass

from agentos import decision_checks as checks
from agentos.decision_checks import DecisionCase, DecisionReview, ExpectedPlace
from agentos.rollout_store import (
    ACTION_OFF,
    BUDGET,
    CAP,
    DRAFT_CHANGED,
    NO_BUDGET,
    NOT_LIVE,
)

# Stands for a question or a decision in a refusal's ``case_id``: what was refused is the run.
RUN_REFUSED = "run"

_STATES = {
    checks.PASSED: ("Passed", "ok"),
    checks.NOT_PASSED: ("Failed", "bad"),
    checks.UNFINISHED: ("Did not finish", "warn"),
}

# Why a decision came to no search, or to one that says nothing of the draft.
_WHY = {
    checks.UNCLEAR: "It isn't clear what changes from what to what. In Slack the agent would ask.",
    checks.CASE_FAILED: "A step failed or it took too long. Run it again.",
    ACTION_OFF: "'List what a decision affects' was turned off while it ran.",
    DRAFT_CHANGED: "This draft was changed while it ran. Run it again.",
    NOT_LIVE: "This version was gone while it ran.",
    NO_BUDGET: "The budget for this agent is used up.",
    "AgentOff": "This agent is turned off.",
    "AgentUnavailable": "This agent can't be used just now.",
}
_NOT_UNDERSTOOD = "The model gave no answer, so the decision was not read. Run it again."

_CUT = {
    "time": "It stopped looking after 10 minutes.",
    CAP: "It stopped judging, because this decision reached its $0.20 or its cost isn't known.",
    BUDGET: "It stopped judging, because the budget for this agent is used up.",
}
_STEP_FAILED = "A step of the search failed, so places may be missing."


@dataclass(frozen=True)
class DecisionRefusal:
    """A refused form of the decisions, and what was typed in it."""

    case_id: str  # "" is the form that adds a decision
    decision: str = ""
    links: str = ""
    of_links: bool = False
    text: str = ""


@dataclass(frozen=True)
class DecisionRow:
    """One decision. ``state`` is its word and tone, "" before a run. ``also`` are the listed
    documents that nobody expected: key, title and address."""

    case: DecisionCase
    hidden: int
    state: tuple[str, str] = ("", "")
    counts: str = ""
    why: str = ""
    error: bool = False
    cut: tuple[str, ...] = ()
    changes: tuple[tuple[str, str], ...] = ()
    unknown_before: tuple[str, ...] = ()
    missed: tuple[tuple[ExpectedPlace, str], ...] = ()
    also: tuple[tuple[str, str, str], ...] = ()
    not_judged: int = 0
    old: bool = False

    @property
    def links(self) -> str:
        return "\n".join(p.url for p in self.case.places)


def decision_rows(review: DecisionReview) -> list[DecisionRow]:
    return [_row(review, case) for case in review.cases]


def _row(review: DecisionReview, case: DecisionCase) -> DecisionRow:
    run, hidden = review.run, review.hidden.get(case.case_id, 0)
    if run is None or not review.sees or case.case_id not in run.case_ids:
        return DecisionRow(case, hidden)
    result = run.results.get(case.case_id)
    if result is None:
        waits = run.status == checks.RUNNING
        return DecisionRow(case, hidden, ("Waiting" if waits else "Not run", ""))
    search = review.searches.get(case.case_id, checks.Search())
    understood = search.decision.changes if search.decision else ()
    changes = tuple((c.old, c.new) for c in understood)
    unknown = search.decision.unknown_before if search.decision else ()
    old = case.case_id in review.old
    if result.code == checks.CASE_STOPPED:
        return DecisionRow(
            case, hidden, ("Stopped", ""), changes=changes, unknown_before=unknown, old=old
        )
    cut = tuple(dict.fromkeys(_CUT.get(code, _STEP_FAILED) for code in result.cut))
    if result.code != checks.CHECKED:
        unread = result.code == checks.NOT_UNDERSTOOD
        why = _NOT_UNDERSTOOD if unread else _WHY.get(result.code, "It could not be checked.")
        # An unclear text is for the person to word better; the others ended the search.
        word = "Not clear" if result.code == checks.UNCLEAR else "Did not finish"
        return DecisionRow(
            case,
            hidden,
            (word, "warn"),
            why="" if cut else why,
            error=unread,
            cut=cut,
            changes=changes,
            unknown_before=unknown,
            old=old,
        )
    score = checks.score(case.places, result)
    counts = f"Found {len(score.found)} of {len(case.places)} · also listed {len(score.also)}"
    return DecisionRow(
        case,
        hidden,
        _STATES[score.verdict],
        counts,
        cut=cut,
        changes=changes,
        unknown_before=unknown,
        missed=tuple((p, checks.MISSED_TEXT.get(code, "")) for p, code in score.missed),
        also=tuple((key, *search.pages.get(key, ("", ""))) for key in score.also),
        not_judged=len(result.not_judged),
        old=old,
    )


def check_doubts(review: DecisionReview | None) -> list[str]:
    """What the approver should know of the check beside the publish button; empty when every
    decision passed on what would be published, and for a version that can't list anything."""
    if review is None or not review.ticked:
        return []
    run = review.run
    if run is None or not review.cases:
        return ["Nobody has checked on an example whether it finds what a decision affects."]
    if run.status == checks.RUNNING:
        return ["The check on decisions is still going."]
    rows = decision_rows(review)
    count = Counter(row.state[0] for row in rows)
    said = [f"{n} {word}" for n, word in _counts(count)]
    doubts = [f"Decisions to check: {', '.join(said)}."] if said else []
    old = sum(row.old for row in rows)
    if old:
        doubts.append(
            f"{old} {'result is' if old == 1 else 'results are'} older than this version or its "
            "decisions."
        )
    return doubts


def _counts(count: Counter) -> list[tuple[int, str]]:
    ended = count["Did not finish"] + count["Stopped"]
    not_run = count["Not run"] + count[""]
    all_words = (
        (count["Failed"], "failed"),
        (ended, "did not finish"),
        (count["Not clear"], "not clear"),
        (not_run, "not run"),
    )
    return [(n, word) for n, word in all_words if n]
