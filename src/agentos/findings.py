"""What goes wrong in an agent's use: the signals, the rules, the words and both tables.

A finding is one thing that went wrong at least ``NEEDED`` times in the last ``WINDOW``. It is
counted from rows other modules already store (the audit log, the answer votes, the stored
history and the drafts of the approval cards) each time it is asked for, and is never stored, so the
page and the data cannot disagree. Stored are only what the weekly message told and what a
person closed (``agent_findings``) and the week's messages (``finding_messages``).

No model call. Nothing here holds or returns who asked, who approved or who voted. A
question's text is returned only for the two kinds whose questions the Feedback page already
shows, and it never goes into a message, a stored row or a log line. The name of an edited
field does.

Rules kept here:

* Closed as fixed: only what happened afterwards counts. Closed as not a problem: it is back
  when its count has doubled. Closing forgets that it was told, so a finding that comes back
  is said again.
* A message names a finding that was never told, or whose count has doubled since. What does
  not fit in a message is not marked as told, and leads the next one.
* Told means delivered: what a message named and its person did not get is told again.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from typing import Any, Protocol
from urllib.parse import urlsplit

from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.agent_feedback import (
    NO_ANSWER_SHA256,
    NO_MATCH_SHA256,
    QUESTION_JOIN,
    is_question,
)
from agentos.connectors.google_slides import SLIDES
from agentos.hidden_text import mark_hidden
from agentos.slack_format import escape_slack, name_as_code
from agentos.stores import STARTS_A_TURN, joined_transaction, tenant_transaction
from agentos.unit_of_work import TENANT_LOCK_SQL

WINDOW = timedelta(days=28)
NEEDED = 5
# A count this many times the one before is news again.
GROWN = 2
EXAMPLES = 5
QUESTIONS_READ = 2000
AGENTS_IN_MESSAGE = 10
FINDINGS_PER_AGENT = 3

NO_ANSWER = "no_answer"
CARD_EDITED = "card_edited"
CARD_DECLINED = "card_declined"
CARD_EXPIRED = "card_expired"
CARD_REFUSED = "card_declined_by_approver"
# How a card can close without a write. ``expired_at_approver`` is no signal: the requester
# wanted the change, and that the approver never answered says nothing about the agent.
CARD_CLOSED = ("declined", "expired", "declined_by_approver", "expired_at_approver")
TURN_FAILED = "turn_failed"
VOTED_DOWN = "voted_down"
ASKED_AGAIN = "asked_again"

FIXED = "fixed"
NOT_A_PROBLEM = "not_a_problem"
CLOSED_WHY = (FIXED, NOT_A_PROBLEM)

WAITING = "waiting"
SENT = "sent"
REFUSED = "refused"
NOTHING_LEFT = "nothing_left"

# The person of the row that says a week was composed.
_WEEK_ROW = ""

NUDGE = "nudge"
SECTION_CHANGE = "section_change"

FindingKey = tuple[str, str]  # kind, subject


def week_of(at: datetime) -> str:
    """The ISO week ``at`` is in, in UTC. Its year is the week's, not the date's."""
    year, week, _ = at.astimezone(UTC).isocalendar()
    return f"{year}-W{week:02d}"


@dataclass(frozen=True)
class Signal:
    """One thing that went wrong once. ``key`` names it within its kind and subject."""

    kind: str
    subject: str
    key: str
    at: datetime
    version: int | None
    question: str | None = None


@dataclass(frozen=True)
class Signals:
    """One agent's signals since a time. ``approved`` is every approved card, as its action and
    the time of its first draft. ``questions_cut`` says only the newest ``QUESTIONS_READ``
    questions were looked at for ``ASKED_AGAIN``."""

    items: tuple[Signal, ...] = ()
    approved: tuple[tuple[str, datetime], ...] = ()
    questions_cut: bool = False


@dataclass(frozen=True)
class Finding:
    """``of`` is how many there were in all, where that is known."""

    kind: str
    subject: str
    count: int
    of: int | None = None
    versions: tuple[int, ...] = ()
    examples: tuple[Signal, ...] = ()

    @property
    def key(self) -> FindingKey:
        return self.kind, self.subject


@dataclass(frozen=True)
class Mark:
    """What is stored about a finding: when it was told and how it was closed."""

    told_count: int | None = None
    told_at: datetime | None = None
    closed_why: str | None = None
    closed_count: int | None = None
    closed_at: datetime | None = None


# --- rules ----------------------------------------------------------------------------


def _by_key(signals: Signals) -> dict[FindingKey, list[Signal]]:
    found: dict[FindingKey, list[Signal]] = defaultdict(list)
    for signal in signals.items:
        found[signal.kind, signal.subject].append(signal)
    return found


def open_findings(signals: Signals, marks: Mapping[FindingKey, Mark]) -> list[Finding]:
    """What went wrong often enough and is not closed, an edited card first (it holds the
    right answer), then by count."""
    found = []
    for (kind, subject), group in _by_key(signals).items():
        mark = marks.get((kind, subject), Mark())
        after = mark.closed_at if mark.closed_why == FIXED else None
        if after is not None:
            group = [s for s in group if s.at > after]
        count = len(group)
        if count < NEEDED:
            continue
        if mark.closed_why == NOT_A_PROBLEM and count < GROWN * (mark.closed_count or 0):
            continue
        of = None
        if kind == CARD_EDITED:
            action = action_of(subject)
            of = sum(a == action and (after is None or at > after) for a, at in signals.approved)
        elif kind == ASKED_AGAIN and signals.questions_cut:
            of = QUESTIONS_READ
        found.append(
            Finding(
                kind,
                subject,
                count,
                of,
                tuple(sorted({s.version for s in group if s.version})),
                tuple(sorted(group, key=lambda s: (s.at, s.key), reverse=True)[:EXAMPLES]),
            )
        )
    return sorted(found, key=lambda f: (f.kind != CARD_EDITED, -f.count, f.key))


@dataclass(frozen=True)
class MessageItem:
    """One finding as a message names it: a stored row holds exactly this."""

    agent_id: str
    kind: str
    subject: str
    count: int
    of: int | None = None

    @property
    def key(self) -> FindingKey:
        return self.kind, self.subject

    def finding(self) -> Finding:
        return Finding(self.kind, self.subject, self.count, self.of)


@dataclass(frozen=True)
class Message:
    week: str
    person: str
    items: tuple[MessageItem, ...]
    state: str
    created_at: datetime


@dataclass(frozen=True)
class CountedAgent:
    """An agent whose signals were read. ``maker`` is None when its maker can't be told."""

    agent_id: str
    signals: Signals
    maker: str | None


@dataclass(frozen=True)
class WeekPlan:
    """What a week's messages say. ``silent`` are the findings with no signal left at all,
    whose told mark goes."""

    messages: Mapping[str, tuple[MessageItem, ...]] = field(default_factory=dict)
    silent: tuple[tuple[str, FindingKey], ...] = ()


AgentMarks = Mapping[str, Mapping[FindingKey, Mark]]  # by agent


def _news(finding: Finding, mark: Mark) -> bool:
    return mark.told_count is None or finding.count >= GROWN * mark.told_count


def plan_week(
    agents: Iterable[CountedAgent],
    admins: Collection[str],
    marks: AgentMarks,
    unreachable: Collection[str],
) -> WeekPlan:
    """Who is told what. An agent goes to its maker, else to the admins; ``unreachable`` are
    the people Slack refused the last time."""
    reachable_admins = [a for a in admins if a not in unreachable] or list(admins)
    silent: list[tuple[str, FindingKey]] = []
    # person -> (nothing new, -count, agent ID, what to say), so the first that sort lead.
    said: dict[str, list[tuple[bool, int, str, list[Finding]]]] = defaultdict(list)
    for agent in agents:
        theirs = marks.get(agent.agent_id, {})
        present = _by_key(agent.signals)
        silent += [
            (agent.agent_id, key)
            for key, mark in theirs.items()
            if mark.told_at is not None and key not in present
        ]
        news = [
            f for f in open_findings(agent.signals, theirs) if _news(f, theirs.get(f.key, Mark()))
        ]
        if not news:
            continue

        def told(finding: Finding, theirs: Mapping[FindingKey, Mark] = theirs) -> bool:
            return theirs.get(finding.key, Mark()).told_count is not None

        news.sort(key=told)  # stable: never told first, then the page's order
        entry = (told(news[0]), -max(f.count for f in news), agent.agent_id, news)
        makers = [agent.maker] if agent.maker and agent.maker not in unreachable else []
        for person in makers or reachable_admins:
            said[person].append(entry)
    messages = {
        person: tuple(
            MessageItem(agent_id, f.kind, f.subject, f.count, f.of)
            for _, _, agent_id, news in sorted(entries, key=lambda e: e[:3])[:AGENTS_IN_MESSAGE]
            for f in news[:FINDINGS_PER_AGENT]
        )
        for person, entries in said.items()
    }
    return WeekPlan(messages, tuple(silent))


# --- words ----------------------------------------------------------------------------

# What a person calls the changes an action asks approval for.
_CARDS = {
    "create_item": "requests",
    "add_comment": "comments",
    "comment_on_file": "file comments",
    "append_row": "new sheet rows",
    "create_doc_from_template": "new documents",
    "create_slides_from_template": "new decks",
    "replace_slide_text": "changes to slides",
    "replace_section": "section replacements",
    "suggest_edit": "suggested section changes",
    "suggest_doc_edit": "suggested document changes",
    "create_event": "new events",
    "invite_to_event": "new events with guests",
    "move_event": "moved events",
    SECTION_CHANGE: "section changes",
    NUDGE: "reminders",
}
# The fields every card of a kind has. A column or a blank is named by its own name.
_FIELDS = {
    "title": "Title",
    "details": "Details",
    "comment": "Comment",
    "text": "New text",
    "start": "Start",
    "end": "End",
    "place": "Where",
    "description": "Description",
    "guests": "Guests",
}
FIELD_NAME_MAX = 80


def action_of(subject: str) -> str:
    """The action in the subject of a card's finding."""
    return subject.partition(":")[0]


def _cards(subject: str) -> str:
    return _CARDS.get(action_of(subject), "changes")


def _field(subject: str) -> str:
    name = subject.partition(":")[2]
    return _FIELDS.get(name) or mark_hidden(name)


def sentence(finding: Finding) -> str:
    """The finding in one plain sentence. It is not escaped: the page and the message each
    escape it for where it goes."""
    n = finding.count
    match finding.kind:
        case "no_answer":
            return f"{n} questions found no answer."
        case "card_edited":
            changed = f'People changed "{_field(finding.subject)}" on {n}'
            of = f" of {finding.of}" if finding.of is not None else ""
            return f"{changed}{of} {_cards(finding.subject)} before approving."
        case "card_declined":
            return f"People declined {n} {_cards(finding.subject)}."
        case "card_declined_by_approver":
            return f"The approver declined {n} {_cards(finding.subject)}."
        case "card_expired":
            return f"{n} {_cards(finding.subject)} expired because nobody approved them."
        case "turn_failed" if finding.subject == "step_limit":
            return f"{n} questions were stopped because they took too many steps."
        case "turn_failed":
            return f"{n} questions ended with an error."
        case "voted_down":
            return f"{n} answers got a 👎."
        case "asked_again":
            of = (
                f" of the last {finding.of:,} questions" if finding.of is not None else " questions"
            )
            return f"{n}{of} were asked again right after the answer."
    raise ValueError(f"no words for a finding of kind {finding.kind!r}")


def message_text(
    items: Iterable[MessageItem], names: Mapping[str, str], link: Callable[[str], str | None]
) -> str:
    """The weekly message in Slack's markup. ``link`` gives the address of an agent's page."""
    lines = [f"What to fix in your agents, from the last {WINDOW.days // 7} weeks"]
    by_agent: dict[str, list[MessageItem]] = {}
    for item in items:
        by_agent.setdefault(item.agent_id, []).append(item)
    for agent_id, theirs in by_agent.items():
        said = " ".join(escape_slack(sentence(item.finding())) for item in theirs)
        url = link(agent_id)
        more = f" <{url}|See what to fix>" if url else ""
        lines.append(f"{name_as_code(names.get(agent_id, agent_id))}: {said}{more}")
    return "\n".join(lines)


# --- signals from stored rows ---------------------------------------------------------
# Each store reads the same few rows; what they mean is decided once, here.


@dataclass(frozen=True)
class _Turn:
    """An answer without an answer, a search that found nothing, or a failed turn, with its
    question while that is stored."""

    at: datetime
    version: int | None
    kind: str
    tool: str | None
    event_key: str
    conversation_id: str
    seq: int | None
    question: str | None

    @property
    def turn(self) -> tuple[str, int | None]:
        return self.conversation_id, self.seq


@dataclass(frozen=True)
class _CardEvent:
    at: datetime
    version: int | None
    kind: str  # approval | approval_closed
    tool: str | None
    target: str | None
    task_id: str


@dataclass(frozen=True)
class _Question:
    conversation_id: str
    seq: int
    at: datetime
    text: str


@dataclass(frozen=True)
class _Rows:
    since: datetime
    unanswered: list[_Turn]
    searched_well: set[tuple[str, int | None]]  # turns with a search that found something
    failed: list[_Turn]
    down: list[tuple[str, str, datetime, int]]  # conversation, answer, first 👎, version
    cards: list[_CardEvent]  # in the order recorded
    drafts: dict[str, list[tuple[datetime, dict]]]  # by task, in the order of the revisions
    questions: list[_Question]  # newest first, at most one more than QUESTIONS_READ
    answers: dict[str, list[tuple[datetime, int | None]]]  # by conversation, oldest first


def _no_answers(rows: _Rows) -> Iterable[Signal]:
    turns: dict[tuple[str, int | None], list[_Turn]] = defaultdict(list)
    for row in rows.unanswered:
        turns[row.turn].append(row)
    for turn, theirs in turns.items():
        if turn in rows.searched_well and not any(row.kind == "answer" for row in theirs):
            continue
        last = max(theirs, key=lambda row: row.at)
        key = f"{turn[0]}:{turn[1] or ''}"
        yield Signal(NO_ANSWER, "", key, last.at, last.version, last.question)


def _failures(rows: _Rows) -> Iterable[Signal]:
    for row in rows.failed:
        yield Signal(TURN_FAILED, row.tool or "", row.event_key, row.at, row.version, row.question)


def _down_votes(rows: _Rows) -> Iterable[Signal]:
    for conversation_id, answer_ts, at, version in rows.down:
        yield Signal(VOTED_DOWN, "", f"{conversation_id}:{answer_ts}", at, version)


def _drafted_action(payload: Mapping[str, Any]) -> str:
    """The action a stored draft is for, for a card that closed before its audit row named it.
    Replacing a section and suggesting a change to it look alike."""
    if any(name.startswith("assignee_") for name in payload):
        return NUDGE
    if "arguments" in payload:
        return payload["action"]
    if "template_id" in payload:
        deck = payload.get("file_type") == SLIDES
        return "create_slides_from_template" if deck else "create_doc_from_template"
    if "slide_id" in payload:
        return "replace_slide_text"
    if "sheet_id" in payload:
        return "append_row"
    if "edits" in payload:
        return "suggest_doc_edit"
    if "section_id" in payload:
        return SECTION_CHANGE
    if "event_id" in payload:
        if "etag" in payload:
            return "move_event"
        return "invite_to_event" if payload.get("guests") else "create_event"
    if "comment" in payload:
        host = urlsplit(str(payload.get("item_url") or "")).hostname or ""
        return "comment_on_file" if host.endswith(".google.com") else "add_comment"
    return "create_item" if "details" in payload else ""


def _shown(value: Any) -> str:
    """A cell as the approval form sends it back: text, with nothing at its ends."""
    return "" if value is None else str(value).strip()


def _new_texts(payload: Mapping[str, Any]) -> list[Any]:
    return [edit.get("replace") for edit in payload.get("edits") or [] if isinstance(edit, dict)]


def edited_fields(drafts: list[dict]) -> set[str]:
    """The fields a person changed: where the approved draft, the last one, differs from the
    first one they were shown. That is the first with the same keys: preparing a card stores a
    fuller draft by itself, and nobody edited that."""
    if not drafts:
        return set()
    last = drafts[-1]
    first = next(d for d in drafts if d.keys() == last.keys())
    changed = {name for name in _FIELDS if _shown(first.get(name)) != _shown(last.get(name))}
    for box in ("row", "values"):
        before, after = first.get(box) or {}, last.get(box) or {}
        changed |= {
            name
            for name in {*before, *after}
            if _shown(before.get(name)) != _shown(after.get(name))
        }
    if _new_texts(first) != _new_texts(last):
        changed.add("text")
    return changed


def _field_subject(action: str, name: str) -> str:
    """On one line and short, because a column may be named anything."""
    shown = " ".join(name.split())
    if len(shown) > FIELD_NAME_MAX:
        shown = shown[: FIELD_NAME_MAX - 1] + "…"
    return f"{action}:{shown}"


def _card_signals(rows: _Rows) -> tuple[list[Signal], list[tuple[str, datetime]]]:
    """The signals of the approval cards, each at the time of its first draft, and every
    approved card."""
    signals, approved = [], []
    tasks: dict[str, list[_CardEvent]] = defaultdict(list)
    for event in rows.cards:
        tasks[event.task_id].append(event)
    for task_id, events in tasks.items():
        stored = rows.drafts.get(task_id, [])
        drafts = [payload for _, payload in stored]
        at = stored[0][0] if stored else events[0].at
        if at < rows.since:
            continue
        # How the second approval ended beats the requester's yes before it.
        if any(e.tool == "expired_at_approver" for e in events):
            continue
        refused = [e for e in events if e.tool == "declined_by_approver"]
        if refused:
            action = refused[-1].target or ""
            signals.append(Signal(CARD_REFUSED, action, task_id, at, refused[-1].version))
            continue
        approvals = [e for e in events if e.kind == "approval"]
        event = (approvals or events)[-1]
        named = event.tool if approvals else event.target
        action = named or (_drafted_action(drafts[-1]) if drafts else "")
        if action.startswith(f"{NUDGE}_"):
            action = NUDGE  # one card, whose comment and message are approved together
        if not approvals:
            kind = CARD_DECLINED if event.tool == "declined" else CARD_EXPIRED
            signals.append(Signal(kind, action, task_id, at, event.version))
            continue
        approved.append((action, at))
        subjects = {_field_subject(action, name) for name in edited_fields(drafts)}
        signals += [Signal(CARD_EDITED, s, task_id, at, event.version) for s in sorted(subjects)]
    return signals, approved


_WORD = re.compile(r"\w+")


def _word_set(text: str) -> frozenset[str]:
    return frozenset(_WORD.findall(text.lower()))


# Words that say nothing about what is asked, with yes, no and thanks.
_COMMON = _word_set("""
    a about ahead all also am an and any are as at be been but by can could did do does don for
    from get give go good got great had has have hello help hey hi how i if in is it its just
    know let like me my need no nope not now of off ok okay on one or our out please re right s
    show so some sure t tell thank thanks that the their them then there these they this to too
    up us use want was we were what when where which who why will with would yeah yep yes you
    your
""")
_WORDS_NEEDED = 3


def _words(text: str) -> frozenset[str]:
    return _word_set(text) - _COMMON


def repeats(question: str, next_question: str) -> bool:
    """Whether the next question asks the same thing: one's words contain the other's. Asking
    it in other words is missed on purpose, since the count is shown as a fact."""
    a, b = _words(question), _words(next_question)
    return min(len(a), len(b)) >= _WORDS_NEEDED and (a <= b or b <= a)


def _asked_again(rows: _Rows) -> Iterable[Signal]:
    """A repeat belongs to the answer between the two questions, so to the agent and version
    that gave it. A question that got no answer was not asked again because of one."""
    threads: dict[str, list[_Question]] = defaultdict(list)
    for question in reversed(rows.questions[:QUESTIONS_READ]):
        threads[question.conversation_id].append(question)
    for conversation_id, asked in threads.items():
        asked.sort(key=lambda q: q.seq)
        for question, following in pairwise(asked):
            between = [
                answer
                for answer in rows.answers.get(conversation_id, [])
                if question.at <= answer[0] < following.at
            ]
            if between and repeats(question.text, following.text):
                at, version = between[-1]
                yield Signal(ASKED_AGAIN, "", f"{conversation_id}:{question.seq}", at, version)


def _signals_of(rows: _Rows) -> Signals:
    cards, approved = _card_signals(rows)
    items = (*_no_answers(rows), *_failures(rows), *_down_votes(rows), *cards, *_asked_again(rows))
    return Signals(items, tuple(approved), len(rows.questions) > QUESTIONS_READ)


# --- stores ---------------------------------------------------------------------------


class FindingsStore(Protocol):
    async def signals(self, tenant_id: str, agent_id: str, since: datetime) -> Signals:
        """What went wrong in the agent's use since ``since``."""
        ...

    async def marks(
        self, tenant_id: str, agent_id: str, conn: Any = None
    ) -> dict[FindingKey, Mark]: ...

    async def close(
        self,
        tenant_id: str,
        agent_id: str,
        key: FindingKey,
        why: str,
        count: int,
        by: str,
        at: datetime,
        conn: Any = None,
    ) -> None:
        """Store why a finding was closed and at which count, and forget that it was told."""
        ...

    async def waiting(self, tenant_id: str, week: str) -> list[str] | None:
        """The people whose message of the week is still to be sent. None: not composed yet."""
        ...

    async def compose(
        self,
        tenant_id: str,
        week: str,
        at: datetime,
        build: Callable[[AgentMarks, Collection[str]], WeekPlan],
    ) -> list[str]:
        """Store the week's messages once, with the told marks of what they name, and return
        the people still to be told.

        ``build`` gets the marks by agent and the people Slack refused in the newest composed
        week. It is not called when the week was composed before. A message of an earlier week
        still waiting is dropped, and what it named counts as not told.
        """
        ...

    async def message(self, tenant_id: str, week: str, person: str) -> Message | None: ...

    async def keep(
        self, tenant_id: str, week: str, person: str, items: Collection[MessageItem]
    ) -> None:
        """Reduce a waiting message to ``items``. What it no longer names counts as not told."""
        ...

    async def settle(self, tenant_id: str, week: str, person: str, state: str) -> None:
        """End a waiting message as sent or refused. What a refused one named counts as not
        told, unless someone else is told the same."""
        ...


# Leaves out the runs and asks in which no person asked anything (``ids.no_question_prefixes``).
_A_PERSON_ASKED = """NOT EXISTS (SELECT 1 FROM unnest(%(no_question)s::text[]) p
                  WHERE starts_with(e.conversation_id, p))"""

_UNANSWERED_SQL = f"""
SELECT e.at, e.agent_version, e.kind, e.tool, e.event_key, e.conversation_id, q.seq, q.question
FROM audit_events e
{QUESTION_JOIN}
WHERE e.tenant_id = %(t)s AND e.agent_id = %(a)s AND e.at >= %(since)s
  AND e.conversation_id IS NOT NULL
  AND {_A_PERSON_ASKED}
  AND ((e.kind = 'tool_call' AND e.tool = 'search_knowledge' AND e.output_sha256 = %(no_match)s)
       OR (e.kind = 'answer' AND e.output_sha256 = %(no_answer)s))
"""

# Every agent's searches: one that found something after a hand-off answers the turn too.
_SEARCHED_WELL_SQL = f"""
SELECT DISTINCT e.conversation_id, q.seq
FROM audit_events e
{QUESTION_JOIN}
WHERE e.tenant_id = %(t)s AND e.at >= %(since)s AND e.conversation_id = ANY(%(conversations)s)
  AND e.kind = 'tool_call' AND e.tool = 'search_knowledge'
  AND e.output_sha256 IS DISTINCT FROM %(no_match)s
"""

_FAILED_SQL = f"""
SELECT e.at, e.agent_version, e.kind, e.tool, e.event_key, coalesce(e.conversation_id, ''),
       q.seq, q.question
FROM audit_events e
{QUESTION_JOIN}
WHERE e.tenant_id = %(t)s AND e.agent_id = %(a)s AND e.at >= %(since)s
  AND e.kind = 'notice' AND e.tool IN ('failure', 'step_limit') AND {_A_PERSON_ASKED}
"""

_DOWN_SQL = """
SELECT conversation_id, answer_ts, min(at), max(agent_version)
FROM answer_feedback
WHERE tenant_id = %(t)s AND agent_id = %(a)s AND at >= %(since)s AND vote = 'down'
GROUP BY conversation_id, answer_ts
"""

_CARDS_SQL = """
SELECT at, agent_version, kind, tool, target, task_id
FROM audit_events
WHERE tenant_id = %(t)s AND agent_id = %(a)s AND at >= %(since)s AND task_id IS NOT NULL
  AND requester_user_id <> ''
  AND (kind = 'approval' OR (kind = 'approval_closed' AND tool = ANY(%(closed)s)))
ORDER BY at, seq
"""

_QUESTIONS_SQL = f"""
SELECT m.conversation_id, m.seq, m.created_at,
       (SELECT b ->> 'text' FROM jsonb_array_elements(m.content) b
        WHERE b ->> 'type' = 'text' LIMIT 1)
FROM conversation_messages m
WHERE m.tenant_id = %(t)s AND m.created_at >= %(since)s
  AND m.conversation_id = ANY(%(conversations)s) AND {STARTS_A_TURN}
ORDER BY m.created_at DESC, m.seq DESC
LIMIT %(limit)s
"""

# A mark goes only if the message that made it did, and nobody else is told the same.
_FORGET_SQL = """
UPDATE agent_findings f SET told_count = NULL, told_at = NULL
WHERE f.tenant_id = %(t)s AND f.agent_id = %(a)s AND f.kind = %(kind)s
  AND f.subject = %(subject)s AND f.told_at = %(at)s
  AND NOT EXISTS (
    SELECT 1 FROM finding_messages m
    WHERE m.tenant_id = f.tenant_id AND m.week = %(week)s AND m.person <> %(person)s
      AND m.state IN ('waiting', 'sent') AND m.items @> %(named)s)
"""


def _stored(items: Iterable[MessageItem]) -> Jsonb:
    return Jsonb(
        [
            {
                "agent": i.agent_id,
                "kind": i.kind,
                "subject": i.subject,
                "count": i.count,
                "of": i.of,
            }
            for i in items
        ]
    )


def _items(stored: list[dict]) -> tuple[MessageItem, ...]:
    return tuple(
        MessageItem(i["agent"], i["kind"], i["subject"], i["count"], i["of"]) for i in stored
    )


class PostgresFindingsStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def signals(self, tenant_id: str, agent_id: str, since: datetime) -> Signals:
        params: dict[str, Any] = {
            "t": tenant_id,
            "a": agent_id,
            "since": since,
            "no_match": NO_MATCH_SHA256,
            "no_answer": NO_ANSWER_SHA256,
            "no_question": ids.no_question_prefixes(tenant_id),
            "limit": QUESTIONS_READ + 1,
            "closed": list(CARD_CLOSED),
        }
        async with tenant_transaction(self._pool, tenant_id) as conn:

            async def read(sql: str, **more: Any) -> list[tuple]:
                return await (await conn.execute(sql, params | more)).fetchall()

            unanswered = [_Turn(*row) for row in await read(_UNANSWERED_SQL)]
            searched = {row.conversation_id for row in unanswered if row.kind == "tool_call"}
            searched_well = set()
            if searched:
                searched_well = set(await read(_SEARCHED_WELL_SQL, conversations=list(searched)))
            failed = [_Turn(*row) for row in await read(_FAILED_SQL)]
            down = await read(_DOWN_SQL)
            cards = [_CardEvent(*row) for row in await read(_CARDS_SQL)]
            drafts: dict[str, list[tuple[datetime, dict]]] = defaultdict(list)
            for task_id, at, payload in await read(
                "SELECT task_id, created_at, payload FROM task_drafts"
                " WHERE tenant_id = %(t)s AND task_id = ANY(%(tasks)s) ORDER BY task_id, revision",
                tasks=list({card.task_id for card in cards}),
            ):
                drafts[task_id].append((at, payload))
            answers: dict[str, list[tuple[datetime, int | None]]] = defaultdict(list)
            for conversation_id, at, version in await read(
                "SELECT conversation_id, at, agent_version FROM audit_events"
                " WHERE tenant_id = %(t)s AND agent_id = %(a)s AND at >= %(since)s"
                " AND kind = 'answer' AND conversation_id IS NOT NULL ORDER BY at, seq"
            ):
                answers[conversation_id].append((at, version))
            questions = [
                _Question(*row) for row in await read(_QUESTIONS_SQL, conversations=list(answers))
            ]
        return _signals_of(
            _Rows(since, unanswered, searched_well, failed, down, cards, drafts, questions, answers)
        )

    async def marks(self, tenant_id, agent_id, conn=None) -> dict[FindingKey, Mark]:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            return (await self._all_marks(db, tenant_id, agent_id)).get(agent_id, {})

    async def _all_marks(
        self, conn: Any, tenant_id: str, agent_id: str | None = None
    ) -> dict[str, dict[FindingKey, Mark]]:
        cur = await conn.execute(
            """
            SELECT agent_id, kind, subject, told_count, told_at, closed_why, closed_count, closed_at
            FROM agent_findings
            WHERE tenant_id = %(t)s AND (%(a)s::text IS NULL OR agent_id = %(a)s)
            """,
            {"t": tenant_id, "a": agent_id},
        )
        marks: dict[str, dict[FindingKey, Mark]] = defaultdict(dict)
        for agent, kind, subject, *stored in await cur.fetchall():
            marks[agent][kind, subject] = Mark(*stored)
        return marks

    async def close(self, tenant_id, agent_id, key, why, count, by, at, conn=None) -> None:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await db.execute(
                """
                INSERT INTO agent_findings
                  (tenant_id, agent_id, kind, subject, closed_why, closed_count, closed_at, closed_by)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, agent_id, kind, subject) DO UPDATE SET
                  told_count = NULL, told_at = NULL, closed_why = excluded.closed_why,
                  closed_count = excluded.closed_count, closed_at = excluded.closed_at,
                  closed_by = excluded.closed_by
                """,
                (tenant_id, agent_id, *key, why, count, at, by),
            )

    async def waiting(self, tenant_id, week) -> list[str] | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            return await self._waiting(conn, tenant_id, week)

    async def _waiting(self, conn: Any, tenant_id: str, week: str) -> list[str] | None:
        cur = await conn.execute(
            "SELECT person, state FROM finding_messages"
            " WHERE tenant_id = %s AND week = %s ORDER BY person",
            (tenant_id, week),
        )
        rows = await cur.fetchall()
        return [p for p, state in rows if p != _WEEK_ROW and state == WAITING] if rows else None

    async def compose(self, tenant_id, week, at, build) -> list[str]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(TENANT_LOCK_SQL, (tenant_id,))
            waiting = await self._waiting(conn, tenant_id, week)
            if waiting is not None:
                return waiting
            cur = await conn.execute(
                """
                SELECT person FROM finding_messages
                WHERE tenant_id = %(t)s AND state = 'refused' AND week = (
                  SELECT week FROM finding_messages WHERE tenant_id = %(t)s AND person = ''
                  ORDER BY created_at DESC LIMIT 1)
                """,
                {"t": tenant_id},
            )
            unreachable = {person for (person,) in await cur.fetchall()}
            cur = await conn.execute(
                "UPDATE finding_messages SET state = 'nothing_left'"
                " WHERE tenant_id = %s AND state = 'waiting' RETURNING week, person, items, created_at",
                (tenant_id,),
            )
            for old_week, person, items, created_at in await cur.fetchall():
                await self._forget(conn, tenant_id, old_week, person, created_at, _items(items))
            plan = build(await self._all_marks(conn, tenant_id), unreachable)
            for agent_id, key in plan.silent:
                await conn.execute(
                    "UPDATE agent_findings SET told_count = NULL, told_at = NULL"
                    " WHERE tenant_id = %s AND agent_id = %s AND kind = %s AND subject = %s",
                    (tenant_id, agent_id, *key),
                )
            for person, items in {_WEEK_ROW: (), **plan.messages}.items():
                await conn.execute(
                    "INSERT INTO finding_messages (tenant_id, week, person, items, state, created_at)"
                    " VALUES (%s, %s, %s, %s, %s, %s)",
                    (
                        tenant_id,
                        week,
                        person,
                        _stored(items),
                        WAITING if person != _WEEK_ROW else NOTHING_LEFT,
                        at,
                    ),
                )
            for item in {i for items in plan.messages.values() for i in items}:
                await conn.execute(
                    """
                    INSERT INTO agent_findings
                      (tenant_id, agent_id, kind, subject, told_count, told_at)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (tenant_id, agent_id, kind, subject) DO UPDATE SET
                      told_count = excluded.told_count, told_at = excluded.told_at
                    """,
                    (tenant_id, item.agent_id, *item.key, item.count, at),
                )
            return sorted(plan.messages)

    async def _forget(
        self,
        conn: Any,
        tenant_id: str,
        week: str,
        person: str,
        at: datetime,
        items: Iterable[MessageItem],
    ) -> None:
        for item in items:
            named = Jsonb([{"agent": item.agent_id, "kind": item.kind, "subject": item.subject}])
            await conn.execute(
                _FORGET_SQL,
                {
                    "t": tenant_id,
                    "a": item.agent_id,
                    "kind": item.kind,
                    "subject": item.subject,
                    "at": at,
                    "week": week,
                    "person": person,
                    "named": named,
                },
            )

    async def _message(self, conn: Any, tenant_id: str, week: str, person: str) -> Message | None:
        cur = await conn.execute(
            "SELECT items, state, created_at FROM finding_messages"
            " WHERE tenant_id = %s AND week = %s AND person = %s",
            (tenant_id, week, person),
        )
        row = await cur.fetchone()
        return None if row is None else Message(week, person, _items(row[0]), row[1], row[2])

    async def message(self, tenant_id, week, person) -> Message | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            return await self._message(conn, tenant_id, week, person)

    async def keep(self, tenant_id, week, person, items) -> None:
        await self._change(tenant_id, week, person, items, WAITING if items else NOTHING_LEFT)

    async def settle(self, tenant_id, week, person, state) -> None:
        await self._change(tenant_id, week, person, None, state)

    async def _change(
        self,
        tenant_id: str,
        week: str,
        person: str,
        kept: Collection[MessageItem] | None,
        state: str,
    ) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(TENANT_LOCK_SQL, (tenant_id,))
            message = await self._message(conn, tenant_id, week, person)
            if message is None or message.state != WAITING:
                return
            items = message.items if kept is None else tuple(kept)
            await conn.execute(
                "UPDATE finding_messages SET items = %s, state = %s"
                " WHERE tenant_id = %s AND week = %s AND person = %s",
                (_stored(items), state, tenant_id, week, person),
            )
            untold = message.items if state == REFUSED else set(message.items) - set(items)
            await self._forget(conn, tenant_id, week, person, message.created_at, untold)


class InMemoryFindingsStore:
    """The same over the in-memory twins of the tables it reads. For tests."""

    def __init__(self, audit, feedback, history, content):
        self._audit, self._feedback = audit, feedback
        self._history, self._content = history, content
        self._marks: dict[tuple[str, str, FindingKey], Mark] = {}
        self._messages: dict[tuple[str, str, str], Message] = {}

    def snapshot(self) -> tuple[dict, dict]:
        return dict(self._marks), dict(self._messages)

    def restore(self, state: tuple[dict, dict]) -> None:
        self._marks, self._messages = dict(state[0]), dict(state[1])

    def _question(self, event) -> tuple[int | None, str | None]:
        """The turn's question: the newest one stored no later than the event."""
        if event.kind == "notice" and not (event.agent_version or 0) > 0:
            return None, None
        key = (event.tenant_id, event.conversation_id)
        messages, times = self._history.messages.get(key, []), self._history.times.get(key, [])
        for i in range(len(messages) - 1, -1, -1):
            if times[i] <= event.at and is_question(messages[i]):
                return i + 1, _text(messages[i])
        return None, None

    async def signals(self, tenant_id, agent_id, since) -> Signals:
        def turn(e) -> _Turn:
            seq, question = self._question(e)
            conversation_id = e.conversation_id or ""
            return _Turn(
                e.at, e.agent_version, e.kind, e.tool, e.event_key, conversation_id, seq, question
            )

        every = [
            e
            for e in self._audit.events
            if e.tenant_id == tenant_id
            and e.at >= since
            and not ids.holds_no_question(tenant_id, e.conversation_id or "")
        ]
        events = sorted((e for e in every if e.agent_id == agent_id), key=lambda e: (e.at, e.seq))
        searches = [
            e
            for e in every
            if e.kind == "tool_call" and e.tool == "search_knowledge" and e.conversation_id
        ]
        unanswered = [
            turn(e)
            for e in events
            if (e in searches and e.output_sha256 == NO_MATCH_SHA256)
            or (e.kind == "answer" and e.conversation_id and e.output_sha256 == NO_ANSWER_SHA256)
        ]
        failed = [
            turn(e) for e in events if e.kind == "notice" and e.tool in ("failure", "step_limit")
        ]
        down: dict[tuple[str, str], list] = defaultdict(list)
        for vote in self._feedback.snapshot().values():
            theirs = (vote.tenant_id, vote.agent_id, vote.vote) == (tenant_id, agent_id, "down")
            if theirs and vote.at >= since:
                down[vote.conversation_id, vote.answer_ts].append(vote)
        cards = [
            _CardEvent(e.at, e.agent_version, e.kind, e.tool, e.target, e.task_id)
            for e in events
            if e.task_id
            and e.requester_user_id  # what an agent proposed by itself is nobody's request
            and (e.kind == "approval" or (e.kind == "approval_closed" and e.tool in CARD_CLOSED))
        ]
        drafts: dict[str, list[tuple[datetime, dict]]] = defaultdict(list)
        for key, payload in sorted(self._content.drafts.items(), key=lambda kv: kv[0]):
            if key[0] == tenant_id:
                drafts[key[1]].append((self._content.draft_times[key], payload))
        answers: dict[str, list[tuple[datetime, int | None]]] = defaultdict(list)
        for e in events:
            if e.kind == "answer" and e.conversation_id:
                answers[e.conversation_id].append((e.at, e.agent_version))
        questions = [
            _Question(conversation_id, i + 1, at, _text(message) or "")
            for conversation_id in answers
            for i, (message, at) in enumerate(
                zip(
                    self._history.messages.get((tenant_id, conversation_id), []),
                    self._history.times.get((tenant_id, conversation_id), []),
                )
            )
            if at >= since and is_question(message)
        ]
        questions.sort(key=lambda q: (q.at, q.seq), reverse=True)
        return _signals_of(
            _Rows(
                since,
                unanswered,
                {turn(e).turn for e in searches if e.output_sha256 != NO_MATCH_SHA256},
                failed,
                [
                    (*key, min(v.at for v in votes), max(v.agent_version for v in votes))
                    for key, votes in down.items()
                ],
                cards,
                drafts,
                questions[: QUESTIONS_READ + 1],
                answers,
            )
        )

    def _mark(self, tenant_id: str, agent_id: str, key: FindingKey, **changes: Any) -> None:
        at = (tenant_id, agent_id, key)
        self._marks[at] = replace(self._marks.get(at, Mark()), **changes)

    def _all_marks(self, tenant_id: str) -> dict[str, dict[FindingKey, Mark]]:
        marks: dict[str, dict[FindingKey, Mark]] = defaultdict(dict)
        for (tenant, agent_id, key), mark in self._marks.items():
            if tenant == tenant_id:
                marks[agent_id][key] = mark
        return marks

    async def marks(self, tenant_id, agent_id, conn=None) -> dict[FindingKey, Mark]:
        return self._all_marks(tenant_id).get(agent_id, {})

    async def close(self, tenant_id, agent_id, key, why, count, by, at, conn=None) -> None:
        self._marks[tenant_id, agent_id, key] = Mark(None, None, why, count, at)

    async def waiting(self, tenant_id, week) -> list[str] | None:
        rows = [m for (t, w, _), m in self._messages.items() if (t, w) == (tenant_id, week)]
        if not rows:
            return None
        return sorted(m.person for m in rows if m.person != _WEEK_ROW and m.state == WAITING)

    async def compose(self, tenant_id, week, at, build) -> list[str]:
        waiting = await self.waiting(tenant_id, week)
        if waiting is not None:
            return waiting
        rows = {key: m for key, m in self._messages.items() if key[0] == tenant_id}
        composed = [m for m in rows.values() if m.person == _WEEK_ROW]
        newest = max(composed, key=lambda m: m.created_at).week if composed else ""
        unreachable = {m.person for m in rows.values() if (m.week, m.state) == (newest, REFUSED)}
        dropped = {key: m for key, m in rows.items() if m.state == WAITING}
        for key, message in dropped.items():
            self._messages[key] = replace(message, state=NOTHING_LEFT)
        for message in dropped.values():
            self._forget(tenant_id, message, message.items)
        plan = build(self._all_marks(tenant_id), unreachable)
        for agent_id, key in plan.silent:
            self._mark(tenant_id, agent_id, key, told_count=None, told_at=None)
        self._messages[tenant_id, week, _WEEK_ROW] = Message(week, _WEEK_ROW, (), NOTHING_LEFT, at)
        for person, items in plan.messages.items():
            self._messages[tenant_id, week, person] = Message(week, person, items, WAITING, at)
            for item in items:
                self._mark(tenant_id, item.agent_id, item.key, told_count=item.count, told_at=at)
        return sorted(plan.messages)

    def _forget(self, tenant_id: str, message: Message, items: Iterable[MessageItem]) -> None:
        others = {
            (i.agent_id, i.key)
            for (t, w, person), m in self._messages.items()
            if (t, w) == (tenant_id, message.week)
            and person != message.person
            and m.state in (WAITING, SENT)
            for i in m.items
        }
        for item in items:
            mark = self._marks.get((tenant_id, item.agent_id, item.key))
            told_then = mark is not None and mark.told_at == message.created_at
            if told_then and (item.agent_id, item.key) not in others:
                self._mark(tenant_id, item.agent_id, item.key, told_count=None, told_at=None)

    async def message(self, tenant_id, week, person) -> Message | None:
        return self._messages.get((tenant_id, week, person))

    async def keep(self, tenant_id, week, person, items) -> None:
        self._change(tenant_id, week, person, tuple(items), WAITING if items else NOTHING_LEFT)

    async def settle(self, tenant_id, week, person, state) -> None:
        self._change(tenant_id, week, person, None, state)

    def _change(self, tenant_id, week, person, kept, state) -> None:
        message = self._messages.get((tenant_id, week, person))
        if message is None or message.state != WAITING:
            return
        items = message.items if kept is None else kept
        self._messages[tenant_id, week, person] = replace(message, items=items, state=state)
        untold = message.items if state == REFUSED else set(message.items) - set(items)
        self._forget(tenant_id, message, untold)


def _text(message: dict) -> str | None:
    return next((b["text"] for b in message["content"] if b.get("type") == "text"), None)
