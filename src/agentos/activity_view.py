"""The audit log in plain words, for the console's Activity page.

One line per thing that was done, naming who did it, built only from what the events hold.
Publishing with its confirmations is one line: they are one click of the approver. The exact
rows stay on the page, behind Details.
Words only: nothing here decides who may read the log.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from agentos import ids
from agentos.agent_feedback import NO_ANSWER_SHA256
from agentos.connectors.manifest import TOOLS
from agentos.connectors.registry import connector_words
from agentos.connectors.registry import find as connector_find
from agentos.findings import FIXED
from agentos.models import OWN_ASSISTANT, AuditEvent
from agentos.slack_names import CHANNEL_ID, USER_ID
from agentos.tool_names import ASK_AGENT_TOOL, action_words

_TOOLS = {
    "search_knowledge": "Search its documents",
    "find_places": "Look for what a decision changes",
    "my_tasks": "List the asker's tasks",
    "nudge": "Nudge the assignee",
    "nudge_comment": "Comment to the assignee",
    "nudge_dm": "Message to the assignee",
    "read_file": "Read a Drive file",
}
# What an approver confirms while publishing, each its own event after ``agent_publish``.
_CONFIRMED = {"widening_confirm": "wider access", "audience_confirm": "who can use it"}
_REFUSED = {
    "health": "Not working at the time",
    "off": "Turned off at the time",
    "paused": "Paused in that channel",
    "unavailable": "Refused: Slack could not say who was asking",
}
_CONNECTOR_DID = {
    "connect": "connected Notion",
    "disconnect": "disconnected Notion",
    "drive_connect": "connected Google Drive",
    "drive_disconnect": "disconnected Google Drive",
    "calendar_connect": "connected Google Calendar",
    "calendar_disconnect": "disconnected Google Calendar",
    "assistant_connect": "connected their own AI assistant",
    "assistant_disconnect": "disconnected their own AI assistant",
    "creator_consent": "let the nightly check use their Notion sign-in",
    "creator_consent_revoked": "stopped the nightly check using a Notion sign-in",
}
_SYSTEM_DID = {
    "system_connect": "connected",
    "system_disconnect": "disconnected",
    "system_rename": "renamed",
    "system_tool_on": "let agents use a tool of",
    "system_tool_off": "stopped agents using a tool of",
    "system_tool_unasked": "let agents use a tool without asking, of",
    "system_tool_allow": "allowed the new version of a tool of",
    "system_tool_paused": "paused a tool that changed, of",
}
_AGENT_DID = {
    "agent_create": "created",
    "agent_draft": "started a change to",
    "agent_edit": "edited",
    "agent_import": "imported",
    "agent_submit": "asked for approval of",
    "agent_withdraw": "took back a change to",
    "agent_reject": "turned down a change to",
    "grant_pick": "chose what to read in Notion for",
    "test_run": "ran the tests of",
}
_TEST_CASE = {
    "add": "added a test question to",
    "expect": "set what a test question expects of",
    "remove": "removed a test question from",
    "decision_add": "added a decision to check to",
    "decision_change": "changed a decision to check of",
    "decision_remove": "removed a decision to check from",
}
_CHECK = {
    "decision_check": "ran the check on decisions of",
    "decision_stop": "stopped the check on decisions of",
}
_WEBHOOK = {
    "show": "looked at the Notion webhook token",
    "confirm": "confirmed the Notion webhook token",
    "clear": "cleared the Notion webhook token",
}


@dataclass(frozen=True)
class Line:
    """``who`` ``did`` this, and how it ended (empty when there is nothing to add)."""

    who: str
    did: str
    result: str


@dataclass(frozen=True)
class Namer:
    """How IDs read on this page; each function gives the ID back when it has no name."""

    person: Callable[[str], str]
    channel: Callable[[str], str]
    agent: Callable[[str], str]
    # What the tenant calls a system it connected itself; empty when it has none by that ID.
    system: Callable[[str], str] = lambda _: ""
    # Who set up the work behind a conversation that nobody began; empty when that is not known.
    owner: Callable[[str], str] = lambda _: ""


def people_in(event: AuditEvent) -> list[str]:
    """The Slack user IDs the event's line names."""
    ids = [event.requester_user_id, event.approver_user_id, event.target]
    return [i for i in ids if i and USER_ID.fullmatch(i)]


def _routed(event: AuditEvent) -> list[str]:
    """The channel and its agent ("-" for none) of a routing event about one channel."""
    parts = (event.target or "").split("->")
    return parts if len(parts) == 2 and CHANNEL_ID.fullmatch(parts[0]) else []


def channels_in(event: AuditEvent) -> list[str]:
    if event.kind == "tenant_settings":
        return _routed(event)[:1]
    if not event.kind.startswith("audience_") or not event.target:
        return []
    first = event.target.split(" ")[0]
    return [first] if CHANNEL_ID.fullmatch(first) else []


def _connector(tenant_id: str, name: str, names: Namer) -> str:
    """The connector inside a line of the log."""
    called = names.system(name)
    label = connector_words(tenant_id, name, called).label
    return label if called or connector_find(name) else label[:1].lower() + label[1:]


def _tool(event: AuditEvent) -> str:
    spec = TOOLS.get(event.tool or "")
    label = _TOOLS.get(event.tool or "") or (spec.label if spec else "")
    return label or action_words(
        event.tool or "", (event.tool or "").replace("_", " ").capitalize()
    )


def _who(user_id: str, names: Namer) -> str:
    if user_id == "import:yaml":
        return "The first setup"
    if user_id == "system:uninstall":
        return "Slack"
    if user_id.startswith("system:"):
        return "An automatic check"
    if user_id.startswith("operator:"):
        return "The operator"
    return names.person(user_id)


def _switch_target(event: AuditEvent, names: Namer) -> str:
    if event.tool == "all_agents":
        return "all agents"
    if event.tool == "writes":
        return "all changes to other systems"
    target = event.target or event.agent_id or ""
    if event.tool == "connector":
        return _connector(event.tenant_id, target, names)
    return names.agent(target)


def nobody_asked(event: AuditEvent, names: Namer) -> str:
    """What stands where a requester would."""
    owner = names.owner(event.conversation_id or "")
    if ids.is_asked(event.tenant_id, event.conversation_id or ""):
        by = f"Asked by {names.agent(event.target or '')}"
        return f"{by}, in work set up by {owner}" if owner else by
    return f"By itself, set up by {owner}" if owner else "By itself"


def _by_itself(event: AuditEvent, names: Namer) -> Line | None:
    """A step of work the agent did with nobody asking, or None for anything else."""
    agent, how = names.agent(event.agent_id or ""), nobody_asked(event, names)
    how = how[:1].lower() + how[1:]
    match event.kind:
        case "answer":
            return Line(agent, f"posted {how}", "")
        case "tool_call" if event.tool == ASK_AGENT_TOOL:
            ended = "Could not finish" if event.outcome == "error" else ""
            return Line(agent, f"asked {names.agent(event.target or '')} {how}", ended)
        case "tool_call" if ids.is_asked(event.tenant_id, event.conversation_id or ""):
            ended = "Could not finish" if event.outcome == "error" else ""
            return Line(agent, f"looked something up, {how}: {_tool(event)}", ended)
        case "tool_call":
            ended = "Could not finish" if event.outcome == "error" else ""
            return Line(agent, f"looked something up {how}: {_tool(event)}", ended)
        case "approval":
            what = f"approved a change {agent} proposed {how}: {_tool(event)}"
            return Line(names.person(event.approver_user_id or ""), what, "")
        case "approval_closed" if event.tool == "expired_at_approver":
            what = f"stopped waiting for the approver of a change it proposed {how}"
            return Line(agent, what, "Not done")
        case "approval_closed":
            what = f"declined a change {agent} proposed {how}"
            return Line(names.person(event.approver_user_id or ""), what, "Not done")
        case "write":
            ended = "Not done" if event.outcome == "error" else "Done"
            return Line(agent, f"made a change it proposed {how}: {_tool(event)}", ended)
    return None


def _in_a_turn(event: AuditEvent, names: Namer) -> Line | None:
    """A step of answering someone, or None for anything else. Only the end of a turn reads
    as a question; what the agent did on the way is the agent's, and an approval the
    approver's."""
    asker, agent = _who(event.requester_user_id, names), names.agent(event.agent_id or "")
    approver = names.person(event.approver_user_id) if event.approver_user_id else asker
    failed = event.outcome == "error"
    tool = event.tool or ""
    match event.kind:
        case "answer":
            none = event.output_sha256 == NO_ANSWER_SHA256
            return Line(asker, f"asked {agent}", "Found no answer" if none else "Answered")
        case "notice" if tool == "hand_off":
            return Line(agent, f"told {asker} who takes over", "")
        case "notice" if tool == "empty_message":
            return Line(asker, f"wrote to {agent} without a question", "")
        case "notice":
            ended = "Stopped: too many steps" if tool == "step_limit" else "Something went wrong"
            return Line(asker, f"asked {agent}", ended)
        case "audience_refused":
            ended = _REFUSED.get(tool, "Refused: may not use it there")
            return Line(asker, f"asked {agent}", ended)
        case "tool_call" if tool == ASK_AGENT_TOOL:
            ended = "Could not finish" if failed else ""
            asked = names.agent(event.target or "")
            return Line(agent, f"asked {asked} while answering {asker}", ended)
        case "tool_call":
            ended = "Could not finish" if failed else ""
            return Line(agent, f"looked something up for {asker}: {_tool(event)}", ended)
        case "hand_off":
            return Line(agent, f"passed {asker} on to {names.agent(event.target or '')}", "")
        case "approval":
            return Line(approver, f"approved a change by {agent}: {_tool(event)}", "")
        case "approval_closed" if tool == "expired":
            return Line(agent, f"stopped waiting for {asker} to approve a change", "Not done")
        case "approval_closed" if tool == "expired_at_approver":
            ended = f"stopped waiting for the approver of a change {asker} asked for"
            return Line(agent, ended, "Not done")
        case "approval_closed":
            return Line(approver, f"declined a change by {agent}", "Not done")
        case "write":
            done = "Done without a check" if event.outcome == "policy" else "Done"
            ended = "Not done" if failed else done
            return Line(agent, f"made a change for {asker}: {_tool(event)}", ended)
    return None


def _did(event: AuditEvent, names: Namer) -> tuple[str, str]:
    """What was done, and its result, for everything that is not a question."""
    agent = names.agent(event.agent_id) if event.agent_id else "all agents"
    tool, target = event.tool or "", event.target or ""
    if event.kind == "test_run" and tool in _CHECK:
        return f"{_CHECK[tool]} {agent}", ""
    if event.kind in _AGENT_DID:
        with_what = "With their own AI assistant" if tool == OWN_ASSISTANT else ""
        return f"{_AGENT_DID[event.kind]} {agent}", with_what
    role = tool.removeprefix("role:").capitalize()
    where = names.channel(target.split(" ")[0])
    system = _connector(event.tenant_id, target, names)
    match event.kind:
        case "member_add":
            return f"gave {names.person(target)} access", role
        case "member_role":
            return f"changed the role of {names.person(target)}", role
        case "member_remove":
            return f"removed {names.person(target)}", ""
        case "audience_pause":
            return f"paused {agent} in {where}", "Shared with another organisation"
        case "audience_resume":
            return f"resumed {agent} in {where}", ""
        case "budget_set" if tool == "platform_cap":
            return "changed what this workspace can spend in a month", f"${target}"
        case "budget_set" if tool == "platform_max_chunks":
            return "changed how much content this workspace can store", f"{target} pieces"
        case "budget_set" if tool == "remove":
            return f"removed the monthly budget for {agent}", ""
        case "budget_set":
            return f"set the monthly budget for {agent}", f"${target}"
        case "switch_off":
            return f"turned off {_switch_target(event, names)}", ""
        case "switch_on":
            return f"turned on {_switch_target(event, names)}", ""
        case "usage_repriced":
            return "worked out missing costs", target.split(" ")[0]
        case "retention_set":
            return "changed how long data is kept", ""
        case "webhook_token":
            return _WEBHOOK.get(tool, "changed the Notion webhook token"), ""
        case "payload_key":
            return "changed the encryption key", ""
        case "install":
            return "added the app to Slack" if tool == "install" else "added the app again", ""
        case "uninstall":
            return "reported that the app was removed", ""
        case "agent_health":
            return f"looked at {agent}", "Working" if tool == "available" else "Not working"
        case "connector_health":
            return f"looked at {system}", "Working" if tool == "healthy" else "Not working"
        case "connector":
            if tool in _SYSTEM_DID:
                connector, host, *_ = [*target.split(" "), "", ""]
                called = names.system(connector)
                where = f"{called} ({host})" if called else f"the system at {host}"
                return f"{_SYSTEM_DID[tool]} {where}", ""
            return _CONNECTOR_DID.get(tool, "changed a connection"), ""
        case "tenant_settings" if tool == "disable":
            return "stopped serving this workspace", ""
        case "tenant_settings" if tool == "enable":
            return "started serving this workspace again", ""
        case "tenant_settings" if tool == "weekly_findings":
            return f"turned {target} the weekly message about what to fix", ""
        case "tenant_settings" if routed := _routed(event):
            channel, chosen = names.channel(routed[0]), routed[1]
            if chosen == "-":
                return f"removed the fixed agent of {channel}", ""
            return f"fixed {names.agent(chosen)} to {channel}", ""
        case "tenant_settings":
            return "changed where agents answer", ""
        case "policy_change":
            check = "Runs without a check" if target == "none" else "Checked first"
            return f"changed approval of: {_tool(event)}", check
        case "feedback":
            return f"rated an answer from {agent}", "Helpful" if target == "up" else "Not helpful"
        case "work_pause":
            return f"paused work {agent} does by itself", ""
        case "work_resume":
            return f"resumed work {agent} does by itself", ""
        case "finding_close":
            closed = "Fixed" if tool == FIXED else "Not a problem"
            return f"closed something to fix in {agent}", closed
        case "test_case":
            return f"{_TEST_CASE.get(tool, 'changed the test questions of')} {agent}", ""
    return event.kind.replace("_", " "), ""


def _published(events: list[AuditEvent], names: Namer) -> Line:
    """One publish, with what was confirmed for it. A confirmation without its publish (it
    is on another page of the list) says what it belongs to."""
    event = events[-1]
    agent = names.agent(event.agent_id or "")
    approver = event.approver_user_id or event.requester_user_id
    confirmed = " and ".join(_CONFIRMED[e.kind] for e in reversed(events) if e.kind in _CONFIRMED)
    if event.kind != "agent_publish":
        return Line(names.person(approver), f"confirmed {confirmed} to publish {agent}", "")
    asked = event.requester_user_id
    for_whom = f", which {names.person(asked)} asked for" if asked != approver else ""
    return Line(
        _who(approver, names),
        f"published {agent}{for_whom}",
        f"Confirmed {confirmed}" if confirmed else "",
    )


def describe(events: list[AuditEvent], names: Namer) -> Line:
    """The line for one entry of ``entries``."""
    event = events[-1]
    if event.kind == "agent_publish" or event.kind in _CONFIRMED:
        return _published(events, names)
    turn = _in_a_turn(event, names) if event.requester_user_id else _by_itself(event, names)
    return turn or Line(_who(event.requester_user_id, names), *_did(event, names))


def entries(events: list[AuditEvent]) -> list[list[AuditEvent]]:
    """Events (newest first) by what was done: a publish takes in the confirmations made with
    it, which are recorded right after it; every other event stands alone."""

    def act(event: AuditEvent) -> tuple:
        return event.agent_id, event.agent_version, event.approver_user_id

    found: list[list[AuditEvent]] = []
    for event in events:
        last = found[-1][-1] if found else None
        if (
            last is not None
            and last.kind in _CONFIRMED
            and (event.kind in _CONFIRMED or event.kind == "agent_publish")
            and act(last) == act(event)
        ):
            found[-1].append(event)
        else:
            found.append([event])
    return found


def day_words(day: date, today: date) -> str:
    if day == today:
        return "Today"
    if day == today - timedelta(days=1):
        return "Yesterday"
    return f"{day.day} {day:%B}" + ("" if day.year == today.year else f" {day.year}")


def by_day(
    found: list[list[AuditEvent]], now: datetime
) -> list[tuple[str, list[list[AuditEvent]]]]:
    """The entries in their order, under the UTC day each was recorded on."""
    groups: list[tuple[str, list[list[AuditEvent]]]] = []
    today = now.astimezone(UTC).date()
    for entry in found:
        at = entry[-1].at
        words = "" if at is None else day_words(at.astimezone(UTC).date(), today)
        if not groups or groups[-1][0] != words:
            groups.append((words, []))
        groups[-1][1].append(entry)
    return groups
