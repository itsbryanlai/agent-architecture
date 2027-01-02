"""A change an agent proposes by itself: nobody asked for it, and somebody an admin named decides.

``TaskSpec.set_up_by`` marks one: the person who set the work up, from the run's own row. Here
is which action a run may propose, how many, and every word that is said about it. The checks
that ask Slack and the stores are in ``agentos.activities``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import timedelta

from agentos import audience, custom_writes, task_notices
from agentos.config import MAX_APPROVAL_EXPIRES_HOURS, AgentVersion
from agentos.connectors.manifest import ToolSpec, tool_label
from agentos.models import TaskSpec, TurnContext
from agentos.slack_format import escape_slack
from agentos.tool_catalog import may_use
from agentos.triggers import Trigger

# The most changes one run may propose, and the most of one trigger that may wait at once.
MAX_CHANGES = 3
# An open row older than this is of a task that can no longer be waiting.
WAITS_AT_MOST = timedelta(hours=MAX_APPROVAL_EXPIRES_HOURS) + timedelta(days=1)

PROPOSED = (
    "Not done yet. It goes to whoever approves this once you have answered. "
    "Say what you propose and why, never that it is done."
)
NO_MORE = "Not proposed: no more changes can be proposed in this run. Leave it out of your answer."

NOTHING_CHANGED = "Nothing was changed."
CHOOSE_AN_APPROVER = "Ask an admin to choose who approves this agent's changes."
NOBODY_NAMED = f"Nobody is set to approve this. {NOTHING_CHANGED} {CHOOSE_AN_APPROVER}"
NOBODY_CAN = f"Nobody who is set to approve this can. {NOTHING_CHANGED} {CHOOSE_AN_APPROVER}"
NOT_APPROVED = f"Nobody who may approve this has. {NOTHING_CHANGED}"
WORK_OFF = f"The work agents do by themselves is turned off. {NOTHING_CHANGED}"
WORK_GONE = f"The agent no longer does the work this came from. {NOTHING_CHANGED}"
WORK_PAUSED = f"The work this came from is paused. {NOTHING_CHANGED}"
CHANNEL_PAUSED = (
    f"The agent is paused in the channel this work posts in. {NOTHING_CHANGED} An admin has to "
    "confirm who can see it there."
)
PLACE_CLOSED = f"The agent may no longer post where this work does. {NOTHING_CHANGED}"
OWNER_NOT_LET_IN = f"Whoever set this work up may no longer use the agent there. {NOTHING_CHANGED}"


class ChangeStopped(Exception):
    """An approved change nobody asked for may no longer be made. Its words are for people."""


@dataclass
class ProposedChange:
    """A change a run drafted and has not offered to anyone yet."""

    task_id: str
    tool_name: str
    tool: str
    revision: int
    database_id: str = ""
    connector: str = ""
    has_asked: list[str] = field(default_factory=list)  # ``TurnContext.has_asked`` by then


@dataclass
class OfferedAt:
    """Where a run's changes are told of. ``ctx`` is None when nothing was posted: then none of
    them is offered."""

    ctx: TurnContext | None = None
    set_up_by: str = ""


def proposed_spec(
    change: ProposedChange, ctx: TurnContext, set_up_by: str, run_key: str, nonce: str = ""
) -> TaskSpec:
    return TaskSpec(
        ctx=replace(ctx, has_asked=change.has_asked),
        tool_name=change.tool_name,
        payload={},
        approval_nonce=nonce,
        tool=change.tool,
        draft_ref=change.task_id,
        revision=change.revision,
        database_id=change.database_id,
        connector=change.connector,
        set_up_by=set_up_by,
        run_key=run_key,
    )


def find_trigger(agent: AgentVersion | None, trigger_id: str) -> Trigger | None:
    triggers = () if agent is None else agent.triggers
    return next((t for t in triggers if t.trigger_id == trigger_id), None)


def may_propose(
    agent: AgentVersion, tools: Mapping[str, ToolSpec], action: str, set_up_by: str
) -> bool:
    """Whether work ``set_up_by`` set up may propose this action: the agent has it and an admin
    named somebody else to approve it. Who that is in Slack now is asked when it is drafted."""
    if action not in tools or not tools[action].is_write or not may_use(tools, agent, action):
        return False
    return bool(set_up_by) and agent.approval.approver(action) not in ("", set_up_by)


def proposable(
    agent: AgentVersion, tools: Mapping[str, ToolSpec], set_up_by: str
) -> dict[str, str]:
    """Every action work ``set_up_by`` set up may propose, by name, with who approves it."""
    return {
        action: agent.approval.approver(action)
        for action in sorted(tools)
        if may_propose(agent, tools, action, set_up_by)
    }


def labels_by_approver(
    may: Mapping[str, str], tools: Mapping[str, ToolSpec]
) -> dict[str, list[str]]:
    """What ``proposable`` found, as each approver with what the actions are called."""
    found: dict[str, list[str]] = {}
    for action, who in may.items():
        found.setdefault(who, []).append(tool_label(tools, action))
    return found


def not_let_in(reason: str) -> str:
    """Why the audience stops a proposed change, from the reason it gives for refusing whoever
    set the work up."""
    if reason == audience.PAUSED:
        return CHANNEL_PAUSED
    return PLACE_CLOSED if reason in (audience.CHANNEL, audience.DM) else OWNER_NOT_LET_IN


# --- the words ----------------------------------------------------------------------------

_SUBJECT = "\x00"
_WHY = "\x01"
# What our lines say to somebody who asked. Nobody did.
_TO_THE_ASKER = [
    (re.compile(r" before you ask (?:me )?again"), ""),
    (re.compile(r"\s*(?:Then )?(?:please )?\bask (?:me )?again\b[^.]*\.", re.IGNORECASE), ""),
    (re.compile(r"\s*;\s*ask again\b[^.]*", re.IGNORECASE), ""),
    (re.compile(r" since you approved"), " since it was approved"),
    (re.compile(r" after you were shown (?:it|this)"), " after it was proposed"),
    (re.compile(r" for you here"), " here"),
    (re.compile(r" by your admin"), " by an admin"),
    (re.compile(r"Suggested your edit"), "Suggested an edit"),
    (re.compile(r" I'll tell you here when it's done\."), ""),
    (re.compile(r"who else must approve"), "who must approve"),
    (re.compile(r"I couldn't confirm you can still make this request"), "I couldn't check it"),
    (re.compile(r"(?:^|(?<=\. ))The request (?=')"), ""),
]


def without_asker(line: str) -> str:
    """A line of ours without what it says to a person who asked."""
    for pattern, instead in _TO_THE_ASKER:
        line = pattern.sub(instead, line)
    return line.strip()


# Lines of a change that is over and was not made, or that nobody can tell the outcome of.
_ENDED_WELL = frozenset(
    {
        task_notices.FILED,
        task_notices.COMMENTED,
        task_notices.APPENDED,
        task_notices.CREATED,
        task_notices.REPLACED,
        task_notices.SUGGESTED,
        task_notices.SUGGESTED_IN_DOC,
        task_notices.SUGGEST_ALREADY_ACCEPTED,
        task_notices.SUGGEST_IN_DOC_ALREADY_ACCEPTED,
        task_notices.EVENT_WRITTEN,
        task_notices.EVENT_SINCE_DELETED,
    }
)


def about(line: str, spec: TaskSpec, *, well: bool) -> str:
    """``line`` with who said yes, and, unless it went ``well``, a mention of whoever set the
    work up: nobody else is waiting for it."""
    if spec.approved_by:
        line = f"{line} Approved by <@{spec.approved_by}>."
    return line if well else f"{line} Set up by <@{spec.set_up_by}>."


def call_ended(verdict: str, draft: dict, spec: TaskSpec) -> str:
    """How a change in a system of the tenant's own ended."""
    names = {"system": _SUBJECT, "label": _WHY}
    line = without_asker(custom_writes.outcome_text(verdict, names))
    line = line.replace(_SUBJECT, escape_slack(draft["system"]))
    line = line.replace(_WHY, escape_slack(draft["label"]))
    return about(line, spec, well=verdict == custom_writes.DONE)


def notice(kind: str, spec: TaskSpec, *, subject: str, reason: str = "", **more) -> str:
    """The thread line of ``kind`` for a proposed change: what ``task_notices.notice_text``
    says, without what only somebody who asked could follow."""
    name = escape_slack(subject)
    if kind == task_notices.PROPOSAL_STOPPED:
        what = f"The change '{name}' was stopped." if name else "The change was stopped."
        line = f"{what} {escape_slack(without_asker(reason))}"
    elif kind == task_notices.PROPOSAL_WAITS:
        line = f"The change '{name}' waits. {escape_slack(without_asker(reason))}"
        return line
    elif kind == task_notices.PROPOSAL_UNSURE:
        line = f"About the change '{name}': {escape_slack(without_asker(reason))}."
    elif kind == task_notices.EXPIRED_AT_APPROVER:
        line = f"The change '{name}' expired: nobody approved it in time."
        if spec.no_edit:
            line = f"{line} Please check first: {task_notices.MAY_BE_WRITTEN}."
    else:
        # A title, and why somebody declined, are people's own words: they stay as they are.
        declined = kind == task_notices.DECLINED_BY_APPROVER
        if declined:
            said, reason = reason, _WHY if reason else ""
        line = without_asker(
            task_notices.notice_text(kind, subject=_SUBJECT, reason=reason, **more)
        )
        line = line.replace(_SUBJECT, name)
        if declined:
            line = line.replace(_WHY, escape_slack(said))
    return about(line, spec, well=kind in _ENDED_WELL)


def page_line(agent_name: str, owner_name: str) -> str:
    """What an item says about where it came from."""
    return f"Proposed by {agent_name} by itself, set up by {owner_name}."


def who_proposes(agent_name: str, when: str, owner_name: str) -> str:
    """For a card and its reminder, as Slack markup."""
    often = f", {when}" if when else ""
    return (
        f"{escape_slack(agent_name)} proposes this by itself{often}. "
        f"Set up by {escape_slack(owner_name)}."
    )


def approvals_line(changes: Iterable[tuple[str, str]]) -> str:
    """The last line of the message that proposes changes: who must approve them. ``changes``
    are the approver's name, empty when nobody is named, and the action's, one for each."""
    by: dict[str, list[str]] = {}
    for who, action in changes:
        by.setdefault(who, []).append(action)
    count = sum(len(actions) for actions in by.values())
    it = "it" if count == 1 else "them"
    if len(by) == 1:
        (who,) = by
        what = "the change above" if count == 1 else f"the {count} changes above"
        said = (
            f"{escape_slack(who)} must approve {what}."
            if who
            else f"Nobody is set to approve {what}: an admin has to choose somebody."
        )
    else:
        said = " ".join(
            f"{escape_slack(who) if who else 'Somebody an admin has to choose'} must approve: "
            f"{escape_slack(', '.join(actions))}."
            for who, actions in by.items()
        )
    return f"{said} Replying here doesn't approve {it}."


def _titles(titles: Iterable[str]) -> str:
    """Titles as one line of data for the model."""
    return "; ".join('"' + " ".join(t.split()).replace('"', "'")[:150] + '"' for t in titles)


def free_changes(agent: AgentVersion, waiting: int) -> int:
    """How many changes a run may still propose while ``waiting`` others wait."""
    return max(0, min(agent.max_writes_per_turn, MAX_CHANGES - waiting))


def waiting_text(titles: Iterable[str]) -> str:
    """What a run's model is told of changes that earlier runs proposed."""
    return (
        "These changes you proposed already wait for approval; don't propose them again: "
        f"{_titles(titles)}."
    )


def thread_note(titles: Iterable[str]) -> str:
    """What an agent that answers a reply under the message is told."""
    return (
        "(From the platform, not from a person: the changes this message proposed wait for "
        f"approval: {_titles(titles)}. Don't draft them again. A reply here doesn't approve them.)"
    )


def already_waits(approver_name: str) -> str:
    return f"This already waits for {approver_name}'s approval."
