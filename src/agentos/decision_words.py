"""What people read in Slack of a run that lists what a decision affects: its question, how that
ends, and the list. Pure: no I/O.

* What documents, people and models wrote is escaped, and every section is ``verbatim``: Slack
  makes no mention, channel or link of it. Nobody is notified.
* What was checked comes from ``Coverage``, never from a model. What is not known is said as not
  known, and nothing here claims to be complete.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import quote as quote_url

from agentos import finding
from agentos.decision_thread import (
    NO_MODEL,
    NOT_CLEAR,
    REFUSED,
    SOMEONE,
    TOO_LONG,
    TOO_SLOW,
    Thread,
)
from agentos.finding import Change, Coverage, Decision, ListChecked, Place, SourceChecked, Verdict
from agentos.hidden_text import mark_hidden
from agentos.rollout_store import PageKey, RolloutPage
from agentos.slack_format import escape_slack
from agentos.switches import DRIVE

ANSWER_ACTION = "decision_answer"
ANSWER_CALLBACK = "decision_form"
START_ACTION = "decision_start"

MAX_PLACES = 50
PART_BLOCKS = 40
PART_CHARS = 12_000
SECTION_CHARS = 2900
PASSAGE_CHARS = 240
TITLE_CHARS = 150

UNCHANGED = "I haven't changed anything."


@dataclass(frozen=True)
class Message:
    """One Slack message: ``text`` is what a notification shows."""

    text: str
    blocks: list[dict]


def said(text: str, limit: int) -> str:
    """What somebody wrote, on one line, as Slack shows it literally."""
    line = " ".join(text.split())
    shown = escape_slack(mark_hidden(line))
    while len(shown) > limit:  # what escaping adds counts too
        line = line[: min(len(line) - 1, len(line) * limit // len(shown))].rstrip()
        shown = escape_slack(mark_hidden(line)) + "…"
    return shown


def section(text: str) -> dict:
    return {"type": "section", "text": {"type": "mrkdwn", "text": text, "verbatim": True}}


def _count(number: int, one: str, more: str = "") -> str:
    return f"{number} {one if number == 1 else more or one + 's'}"


def _names(names: Iterable[str]) -> str:
    shown = [said(name, 80) for name in names]
    if len(shown) > 5:
        shown = [*shown[:4], _count(len(shown) - 4, "other", "others")]
    return shown[0] if len(shown) == 1 else f"{', '.join(shown[:-1])} and {shown[-1]}"


# --- the button under an answer that asks back -------------------------------------------------

LOOKING = "I'm looking for what this decision affects. The list comes in this thread."


def start_button(event_id: str, agent_id: str, agent_version: int) -> dict:
    """Starts the list for the message ``event_id``. It carries references only."""
    value = {"event_id": event_id, "agent_id": agent_id, "agent_version": agent_version}
    button = {
        "type": "button",
        "action_id": START_ACTION,
        "text": {"type": "plain_text", "text": "List what this decision affects"},
        "value": json.dumps(value),
    }
    return {"type": "actions", "elements": [button]}


def started_blocks(blocks: object) -> list[dict] | None:
    """The blocks of the answer whose button was clicked, with ``LOOKING`` in its place. None
    when they hold no such button."""
    if not isinstance(blocks, list):
        return None
    shown = [
        section(LOOKING)
        if any(e.get("action_id") == START_ACTION for e in block.get("elements") or [])
        else block
        for block in blocks
    ]
    return None if shown == blocks else shown


# --- the question ------------------------------------------------------------------------------

_WHY = {
    NOT_CLEAR: "I read this thread, but I can't tell what changes from what to what.",
    TOO_LONG: "This thread is too long for me to read, so I don't know what was decided.",
    TOO_SLOW: (
        "Slack gave me this thread too slowly to read it to its end, so I don't know what was "
        "decided."
    ),
    REFUSED: "Slack doesn't let me read this thread, so I don't know what was decided.",
    NO_MODEL: "I couldn't work out just now what was decided.",
}


def left_out_line(thread: Thread) -> str:
    """Whose messages did not count, or ""."""
    if not thread.left_out:
        return ""
    return (
        f"I left out what {_count(len(thread.left_out), 'person', 'people')} wrote: they may not "
        "use this agent, or I couldn't check whether they may."
    )


def question(rollout_id: str, thread: Thread, name: str) -> Message:
    if name == SOMEONE:
        tell, who = "Tell me", "Only the person who asked"
    else:
        tell, who = f"{said(name, 80)}, tell me", "Only you"
    asked = (
        f"{tell} what changes, and I'll look for the places that are wrong now. {who} can answer, "
        "within 24 hours."
    )
    text = " ".join(part for part in (_WHY[thread.why], left_out_line(thread), asked) if part)
    button = {
        "type": "button",
        "action_id": ANSWER_ACTION,
        "text": {"type": "plain_text", "text": "Say what changes"},
        "value": json.dumps({"rollout_id": rollout_id}),
    }
    return Message(text, [section(text), {"type": "actions", "elements": [button]}])


def form(rollout_id: str, form_id: str, draft: Change | None) -> dict:
    """The form behind the button, with what was understood already. ``form_id`` tells
    this form from others, so the same values sent twice are one answer."""

    def field(name: str, label: str, hint: str, value: str, limit: int) -> dict:
        element = {"type": "plain_text_input", "action_id": "value", "max_length": limit}
        return {
            "type": "input",
            "block_id": name,
            "label": {"type": "plain_text", "text": label},
            "hint": {"type": "plain_text", "text": hint},
            "element": element | ({"initial_value": value} if value else {}),
        }

    known = draft or Change("", "", "")
    return {
        "type": "modal",
        "callback_id": ANSWER_CALLBACK,
        "private_metadata": json.dumps({"rollout_id": rollout_id, "form_id": form_id}),
        "title": {"type": "plain_text", "text": "What changes?"},
        "submit": {"type": "plain_text", "text": "Look for places"},
        "close": {"type": "plain_text", "text": "Cancel"},
        "blocks": [
            field("what", "What changes", "Such as: launch of the new site", known.what, 200),
            field("old", "From", "As documents say it now, such as: 7 March", known.old, 200),
            field("new", "To", "Such as: 14 March", known.new, 200),
        ],
    }


def answered(decision: Decision) -> str:
    [change] = decision.changes
    what, old, new = (said(v, 400) for v in (change.what, change.old, change.new))
    return (
        f'Thanks. What changes: {what}, from "{old}" to "{new}". '
        "I'm looking for the places that are wrong now. The list comes in this thread."
    )


REPLACED = "Somebody asked again in this thread, so this question is closed."
EXPIRED = (
    "Nobody answered within 24 hours, so I stopped looking. Tag me again if you want the list."
)
FAILED = "Something went wrong, so I can't list what this decision affects. Tag me to try again."
CUT_OFF = "Something went wrong while I posted this list, so part of it may be missing."
NOT_ON = (
    "I stopped looking for what this decision affects: this agent isn't set up for that any more."
)
NO_ACCESS = (
    "I stopped looking for what this decision affects: the person who asked can't use this agent "
    "here any more."
)


def busy(name: str) -> str:
    return f"I'm already working this out for {said(name, 80)}. The list comes here."


# --- the list ----------------------------------------------------------------------------------

_LOOKS_AFTER = {
    "assignee": "it is assigned to them",
    "last_editor": "they edited it last",
    "creator": "they created it",
    "owner": "they own it",
}


def _link(page: RolloutPage) -> str:
    title = said(page.title, TITLE_CHARS) or "Untitled"
    url = escape_slack(quote_url(page.url, safe=":/?#[]@!$&'()*+,;=%-._~"))
    if not url.startswith("https://") or len(url) > 1000:
        return title
    return f"<{url}|{title}>"


def _looks_after(person: Mapping | None) -> str:
    if person is None or person.get("unknown"):
        return "I couldn't find out who looks after it."
    if not person.get("name"):
        return "I found nobody in Slack who looks after it."
    why = _LOOKS_AFTER.get(person.get("role", ""), "")
    return f"{said(person['name'], 80)} probably looks after it{f': {why}' if why else ''}."


def _excerpt(place: Place) -> str:
    """The passage, cut to the words round the old value."""
    text = " ".join(place.passage.split())
    if len(text) <= PASSAGE_CHARS:
        return text
    at = max(text.find(" ".join(place.old.split())), 0)
    start = max(0, min(at - PASSAGE_CHARS // 3, len(text) - PASSAGE_CHARS))
    end = start + PASSAGE_CHARS
    return ("…" if start else "") + text[start:end].strip() + ("…" if end < len(text) else "")


def _place_line(place: Place) -> str:
    passage = said(_excerpt(place), 600)
    old, new = said(place.old, 300), said(place.new, 300)
    where = f' (under "{said(place.heading, 80)}")' if place.heading else ""
    if place.verdict == Verdict.CHANGE:
        line = f'• "{old}" should be "{new}"{where}'
        return line if passage == old else f"{line}: {passage}"
    if old and passage != old:
        return f'• "{old}"{where}: {passage}'
    return f'• "{passage}"{where}'


def _group(title: str, places: list[Place], pages: Mapping[PageKey, RolloutPage]) -> list[str]:
    """The places of one kind, each document with its own. Every string is one section."""
    if not places:
        return []
    by_page: dict[PageKey, list[str]] = {}
    for place in places:
        key = PageKey(place.connector, place.page_id)
        by_page.setdefault(key, []).append(_place_line(place))
    texts = [title]
    for key, lines in by_page.items():
        page = pages.get(key) or RolloutPage(*vars(key).values())
        texts += _joined([f"*{_link(page)}*", _looks_after(page.person), *lines])
    return texts


def _joined(lines: Iterable[str]) -> list[str]:
    """The lines in as few texts as fit in a section."""
    texts: list[str] = []
    for line in lines:
        if texts and len(texts[-1]) + len(line) < SECTION_CHARS:
            texts[-1] += f"\n{line}"
        else:
            texts.append(line)
    return texts


def the_list(
    name: str,
    decision: Decision,
    thread: Thread,
    places: Collection[Place],
    pages: Mapping[PageKey, RolloutPage],
    coverage: Coverage,
) -> list[Message]:
    """The messages of the list, in order. ``name`` is who asked."""

    def titled(place: Place) -> tuple:
        page = pages.get(PageKey(place.connector, place.page_id))
        title = "" if page is None else page.title.casefold()
        return (title, place.connector, place.page_id, place.position, place.change_no)

    kinds = (Verdict.CHANGE, Verdict.UNSURE, Verdict.NOT_JUDGED)
    found = [[p for p in sorted(places, key=titled) if p.verdict == kind] for kind in kinds]
    total = sum(map(len, found))
    room = MAX_PLACES
    shown = []
    for some in found:
        shown.append(some[:room])
        room -= len(shown[-1])
    change, unsure, not_judged = shown
    texts = [
        *_decision(name, decision, thread),
        _result(*map(len, found), checked=_was_checked(coverage)),
        *_group("*Wrong now, as far as I can tell*", change, pages),
        *_group("*Please check:* I can't tell whether these are wrong", unsure, pages),
        *_group(
            "*Not judged:* the old value stands here, and I didn't get to check what is meant",
            not_judged,
            pages,
        ),
    ]
    if total > MAX_PLACES:
        texts.append(
            f"I show {MAX_PLACES} of {total} places. Tag me again with a narrower decision to "
            "see the others."
        )
    texts += _joined(["*What I checked*", *checked_lines(coverage)])
    texts += _joined(["*What I didn't check*", *gap_lines(coverage, decision)])
    texts.append(UNCHANGED)
    return _parts(texts, _summary(total, _was_checked(coverage)))


def _decision(name: str, decision: Decision, thread: Thread) -> list[str]:
    if thread.typed:
        origin = f"{'The person who asked' if name == SOMEONE else said(name, 80)} told me"
        head = f"*What this decision affects*\n{origin} what changes:"
    else:
        origin = f"This is what I understood from {_names(thread.said_by or (name,))}:"
        head = f"*What this decision affects*\n{origin} {said(decision.sentence, 800)}"
    lines = [
        f'• {said(c.what, 400) or "Value"}: from "{said(c.old, 400)}" to "{said(c.new, 400)}"'
        for c in decision.changes
    ]
    if decision.unknown_before:
        names = ", ".join(said(name, 400) for name in decision.unknown_before)
        lines.append(
            f"• Not looked for, because the thread doesn't say what it was before: {names}"
        )
    left_out = left_out_line(thread)
    return _joined([head, *lines, *([left_out] if left_out else [])])


def _was_checked(coverage: Coverage) -> bool:
    return any(s.documents for s in coverage.sources) or any(x.rows for x in coverage.lists)


def _result(change: int, unsure: int, not_judged: int, checked: bool) -> str:
    if not checked and not change + unsure + not_judged:
        return "I couldn't look anywhere, so I can't say what this decision affects."
    if not change + unsure + not_judged:
        return "In what I checked, I found no place that this decision makes wrong."
    parts = []
    if change:
        parts.append(
            f"{_count(change, 'place')} that {'seems' if change == 1 else 'seem'} wrong now"
        )
    if unsure:
        parts.append(f"{_count(unsure, 'place')} for you to check")
    if not_judged:
        parts.append(f"{_count(not_judged, 'place')} I didn't get to judge")
    listed = parts[0] if len(parts) == 1 else f"{', '.join(parts[:-1])} and {parts[-1]}"
    return f"I found {listed}."


def _summary(total: int, checked: bool) -> str:
    if not total and not checked:
        return f"I couldn't look for what this decision affects. {UNCHANGED}"
    if not total:
        return f"I looked for what this decision affects and found no place. {UNCHANGED}"
    return f"I looked for what this decision affects: {_count(total, 'place')}. {UNCHANGED}"


def _parts(texts: list[str], summary: str) -> list[Message]:
    parts: list[list[str]] = [[]]
    for text in texts:
        size = sum(map(len, parts[-1])) + len(text)
        if parts[-1] and (len(parts[-1]) >= PART_BLOCKS or size > PART_CHARS):
            parts.append([])
        parts[-1].append(text)
    if len(parts) == 1:
        return [Message(summary, [section(text) for text in parts[0]])]
    messages = []
    for number, some in enumerate(parts, start=1):
        note = f"Message {number} of {len(parts)}"
        blocks = [section(text) for text in [*some, note]]
        messages.append(Message(f"{summary} {note}.", blocks))
    return messages


# --- what was checked ----------------------------------------------------------------------------


def _when(stamp: str) -> str:
    at = datetime.fromisoformat(stamp).astimezone(UTC)
    return f"{at.day} {at:%B %Y, %H:%M} UTC"


def _docs(connector: str, number: int) -> str:
    return _count(number, "file" if connector == DRIVE else "page")


def _source_name(source: SourceChecked) -> str:
    where = "Google Drive" if source.connector == DRIVE else "Notion"
    return f'"{said(source.name, 80)}" in {where}'


def _list_name(checked: ListChecked) -> str:
    return f'the list "{said(checked.name, 80)}"'


def checked_lines(coverage: Coverage) -> list[str]:
    """What was looked through, and how old it was."""
    lines = []
    for source in coverage.sources:
        if source.documents is None or source.state in (finding.OFF, finding.NOT_REACHED):
            continue
        line = f"• {_source_name(source)}: {_docs(source.connector, source.documents)}"
        if source.state == finding.NOT_READ:
            line += " so far. I haven't read it to its end yet."
        elif source.read_at is None:
            line += ". I don't know how old my copy is."
        else:
            line += f". I last went through it on {_when(source.read_at)}."
        lines.append(line)
    for checked in coverage.lists:
        if checked.state != finding.READ or checked.rows is None:
            continue
        rows = _count(checked.rows, "item")
        most = f"the first {rows}" if checked.more else rows
        lines.append(f'• The list "{said(checked.name, 80)}": {most}, read just now.')
    texts = coverage.items_read + coverage.items_stored
    if texts:
        lines.append(f"• The text inside {_count(texts, 'list item')}.")
    opened = coverage.judged + coverage.not_judged + coverage.not_there
    if opened:
        lines.append(f"• I opened {_count(opened, 'document')} again to see how they are now.")
    return lines or ["• Nothing."]


_UNOPENED = {
    "moved": "gone, or no longer where I may read",
    "not_granted": "no longer among what I may read",
    "source_off": "not opened, because the connection is off",
    "refused": "not opened, because the connection was refused",
    "unreadable": "refused by Notion or Google",
    "no_answer": "not opened, because Notion or Google didn't answer",
    "kind": "of a kind I don't read",
}
_CUT = {
    "time": "I stopped looking after 30 minutes.",
    "cap": "I stopped judging, because this search reached its cost limit or its cost isn't known.",
    "budget": "I stopped judging, because the budget for this agent is used up.",
}
A_STEP_FAILED = "A step of the search failed, so places may be missing."


def gap_lines(coverage: Coverage, decision: Decision) -> list[str]:
    """What was not looked through, as far as that is known."""
    lines = [*map(_not_checked, coverage.sources), *map(_list_gap, coverage.lists)]
    for source in coverage.sources:
        lines += _source_gaps(source)
    for number, text in (
        (
            coverage.items_not_read,
            "list item: I didn't read its text.|list items: I didn't read their text.",
        ),
        (coverage.items_failed, "list item I couldn't open.|list items I couldn't open."),
        (
            coverage.items_too_deep,
            "list item has text nested too deep for me.|list items have text nested too deep for me.",
        ),
    ):
        if number:
            lines.append(_count(number, *text.split("|")))
    for reason, number in sorted(coverage.unopened.items()):
        why = _UNOPENED.get(reason, "not opened")
        lines.append(f"{_count(number, 'document')} with the old value: {why}.")
    if coverage.past_limit:
        more = _count(coverage.past_limit, "more document")
        lines.append(f"{more} with the old value: that is more than I open for one decision.")
    if coverage.not_reached:
        lines.append(f"{_count(coverage.not_reached, 'document')} with the old value: not opened.")
    if coverage.near_unopened:
        near = _count(coverage.near_unopened, "document")
        lines.append(f"{near} that may say the same in other words: not opened.")
    if not coverage.by_meaning:
        lines.append("I didn't look for places that say the same in other words.")
    for number in coverage.not_searchable:
        lines.append(f'I can\'t search for "{said(decision.changes[number - 1].old, 400)}".')
    cuts = [_CUT.get(code, A_STEP_FAILED) for code in coverage.cut]
    lines += dict.fromkeys(cuts)
    if coverage.other_systems is None:
        lines.append("I couldn't find out which other systems your organisation connected.")
    elif coverage.other_systems:
        lines.append(
            f"Other systems your organisation connected: {_names(coverage.other_systems)}."
        )
    lines.append("I don't read comments, captions or text in pictures.")
    return [f"• {line}" for line in lines if line]


def _not_checked(source: SourceChecked) -> str:
    name = _source_name(source)
    if source.state == finding.OFF:
        return f"{name}: the connection is off."
    if source.state == finding.NOT_REACHED:
        return f"{name}: I didn't get through it."
    if source.state == finding.FAILED:
        return f"{name}: my last reading of it failed, so what I searched may be out of date."
    return ""


def _list_gap(checked: ListChecked) -> str:
    name = _list_name(checked)
    name = name[0].upper() + name[1:]
    if checked.state == finding.OFF:
        return f"{name}: the connection is off."
    if checked.state == finding.NOT_REACHED:
        return f"{name}: I didn't get to it."
    if checked.state == finding.FAILED:
        return f"{name}: I couldn't read it."
    gaps = []
    if checked.more:
        gaps.append("it has more items than I read")
    if checked.unread_fields:
        shown = [said(field, 60) for field in checked.unread_fields[:10]]
        more = len(checked.unread_fields) - len(shown)
        gaps.append(
            f"I don't read the fields {', '.join(shown)}{f' and {more} more' if more else ''}"
        )
    return f"{name}: {'; '.join(gaps)}." if gaps else ""


def _source_gaps(source: SourceChecked) -> list[str]:
    if source.state in (finding.OFF, finding.NOT_REACHED):
        return []
    name, kind = _source_name(source), source.connector
    lines = []
    for number, text in (
        (source.too_deep, "with text nested too deep for me to read"),
        (source.too_deep_unknown, "where I don't know whether I read all of the text"),
        (source.headings_unknown, "where I may have missed a heading with nothing under it"),
        (source.deferred, "left out for now, because of a limit or the budget"),
        (source.failed, "I couldn't read"),
    ):
        if number:
            lines.append(f"{name}: {_docs(kind, number)} {text}.")
    if source.unread_files:
        lines.append(f"{name}: {_count(source.unread_files, 'file')} of a kind I don't read.")
    if source.too_large:
        lines.append(f"{name}: it holds more than I read.")
    if source.full:
        lines.append(f"{name}: some of it is left out, because the limit for content is reached.")
    if source.deferred is None or source.failed is None:
        lines.append(f"{name}: I don't know whether my copy leaves anything out.")
    return lines
