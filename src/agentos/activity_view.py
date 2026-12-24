"""The audit log in plain words, for the console's Activity page.

One sentence and one result per event, built only from what the event holds: the page never
shows an event as something it was not. The exact row stays on the page, behind Details.
Words only: nothing here decides who may read the log.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from agentos.agent_feedback import NO_ANSWER_SHA256
from agentos.connectors.manifest import TOOLS
from agentos.models import AuditEvent
from agentos.slack_names import CHANNEL_ID, USER_ID

CONNECTOR_NAMES = {"notion": "Notion", "drive": "Google Drive"}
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
    "creator_consent": "let the nightly check use their Notion sign-in",
    "creator_consent_revoked": "stopped the nightly check using a Notion sign-in",
}
_AGENT_DID = {
    "agent_create": "created",
    "agent_draft": "started a change to",
    "agent_edit": "edited",
    "agent_import": "imported",
    "agent_submit": "asked for approval of",
    "agent_withdraw": "took back a change to",
    "agent_reject": "turned down a change to",
    "agent_publish": "asked for approval of",
    "audience_confirm": "asked for approval of",
    "widening_confirm": "asked for approval of",
    "grant_pick": "chose what to read in Notion for",
    "test_run": "ran the tests of",
}
_AGENT_RESULT = {
    "agent_publish": "Published",
    "audience_confirm": "Who can use it confirmed",
    "widening_confirm": "Wider access confirmed",
}
_TEST_CASE = {
    "add": "added a test question to",
    "expect": "set what a test question expects of",
    "remove": "removed a test question from",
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


def people_in(event: AuditEvent) -> list[str]:
    """The Slack user IDs the event's line names."""
    ids = [event.requester_user_id, event.approver_user_id, event.target]
    return [i for i in ids if i and USER_ID.fullmatch(i)]


def channels_in(event: AuditEvent) -> list[str]:
    if not event.kind.startswith("audience_") or not event.target:
        return []
    first = event.target.split(" ")[0]
    return [first] if CHANNEL_ID.fullmatch(first) else []


def _tool(event: AuditEvent) -> str:
    spec = TOOLS.get(event.tool or "")
    return (spec.label if spec else "") or (event.tool or "").replace("_", " ").capitalize()


def _who(user_id: str, names: Namer) -> str:
    if user_id == "import:yaml":
        return "The first import"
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
        return CONNECTOR_NAMES.get(target, target)
    return names.agent(target)


def _asked(event: AuditEvent, names: Namer) -> str | None:
    """How a question to an agent ended, or None when the event is not about a question."""
    failed = event.outcome == "error"
    by = f" by {names.person(event.approver_user_id)}" if event.approver_user_id else ""
    match event.kind:
        case "answer":
            return "Found no answer" if event.output_sha256 == NO_ANSWER_SHA256 else "Answered"
        case "notice":
            return {
                "step_limit": "Stopped: too many steps",
                "failure": "Something went wrong",
                "hand_off": "Passed on",
                "empty_message": "Sent no question",
            }.get(event.tool or "", "Got a notice")
        case "tool_call":
            return f"{'Could not finish' if failed else 'Used'}: {_tool(event)}"
        case "hand_off":
            return f"Passed on to {names.agent(event.target or '')}"
        case "approval":
            return f"Approved{by}: {_tool(event)}"
        case "approval_closed":
            return "Not approved in time" if event.tool == "expired" else f"Declined{by}"
        case "write" if failed:
            return f"Not done: {_tool(event)}"
        case "write" if event.outcome == "policy":
            return f"Done without a check: {_tool(event)}"
        case "write":
            return f"Done: {_tool(event)}"
        case "audience_refused":
            return _REFUSED.get(event.tool or "", "Refused: may not use it there")
    return None


def _did(event: AuditEvent, names: Namer) -> tuple[str, str]:
    """What was done, and its result, for everything that is not a question."""
    agent = names.agent(event.agent_id) if event.agent_id else "all agents"
    tool, target = event.tool or "", event.target or ""
    by = names.person(event.approver_user_id) if event.approver_user_id else ""
    if event.kind in _AGENT_DID:
        result = _AGENT_RESULT.get(event.kind, "")
        return f"{_AGENT_DID[event.kind]} {agent}", f"{result} by {by}" if result and by else result
    role = tool.removeprefix("role:").capitalize()
    where = names.channel(target.split(" ")[0])
    system = CONNECTOR_NAMES.get(target, target)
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
            return "found the app removed from Slack", ""
        case "agent_health":
            return f"looked at {agent}", "Working" if tool == "available" else "Not working"
        case "connector_health":
            return f"looked at {system}", "Working" if tool == "healthy" else "Not working"
        case "connector":
            return _CONNECTOR_DID.get(tool, "changed a connection"), ""
        case "tenant_settings":
            return "changed where agents answer", ""
        case "policy_change":
            check = "Runs without a check" if target == "none" else "Checked first"
            return f"changed approval of: {_tool(event)}", check
        case "feedback":
            return f"rated an answer from {agent}", "Helpful" if target == "up" else "Not helpful"
        case "test_case":
            return f"{_TEST_CASE.get(tool, 'changed the test questions of')} {agent}", ""
    return event.kind.replace("_", " "), ""


def describe(event: AuditEvent, names: Namer) -> Line:
    who = _who(event.requester_user_id, names)
    ended = _asked(event, names)
    if ended is not None:
        return Line(who, f"asked {names.agent(event.agent_id or '')}", ended)
    return Line(who, *_did(event, names))


def day_words(day: date, today: date) -> str:
    if day == today:
        return "Today"
    if day == today - timedelta(days=1):
        return "Yesterday"
    return f"{day.day} {day:%B}" + ("" if day.year == today.year else f" {day.year}")


def by_day(events: list[AuditEvent], now: datetime) -> list[tuple[str, list[AuditEvent]]]:
    """The events in their order, under the UTC day each was recorded on."""
    groups: list[tuple[str, list[AuditEvent]]] = []
    today = now.astimezone(UTC).date()
    for event in events:
        words = "" if event.at is None else day_words(event.at.astimezone(UTC).date(), today)
        if not groups or groups[-1][0] != words:
            groups.append((words, []))
        groups[-1][1].append(event)
    return groups
