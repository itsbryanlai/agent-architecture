"""What a version changes about who can reach what, compared with the published one.

An admin approves a version knowing what it adds. ``diff_access`` lists the grants and
audience that were added, removed or changed, and says whether the version *widens*
access: any new grant, a grant pointed at other properties, a new channel, direct
messages opened wider, guests let in. A widening publish needs the approver's
acknowledgement (``ControlPlane.publish_version``), which names the published version the
diff was computed against. With no published version to compare with, everything the version
grants and every place it answers is new, so a first publish widens whenever it grants or
reaches anything. An audience that closes direct messages to nobody says so plainly, with
the way to keep them open; that is a narrowing, not a widening.

It also lists the other settings that change what the agent does (its name, instructions,
limits and timers), which never widen access, and compares the instructions line by line.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from difflib import SequenceMatcher
from typing import Any

from agentos.audience import EffectiveAudience
from agentos.config import AgentVersion, Grants, effective_actions
from agentos.connectors.manifest import selectable_actions
from agentos.connectors.notion import normalize_id


class WideningNotAcknowledged(Exception):
    """A publish was refused because the version widens access and the approver did not say
    they had seen it."""


@dataclass
class AccessChange:
    """One line of the diff: ``kind`` is ``added``, ``removed`` or ``changed``."""

    kind: str
    what: str
    widens: bool
    channel: str | None = None  # the channel a line is about, for showing it by name

    def text(self) -> str:
        return f"{self.kind}: {self.what}"


@dataclass(frozen=True)
class InstructionLine:
    """One line of the comparison of instructions: ``kind`` is ``added``, ``removed``,
    ``same``, or ``skipped`` for a stretch of unchanged lines left out (``text`` says how
    many)."""

    kind: str
    text: str


@dataclass
class AccessDiff:
    baseline: bool  # False when nothing is published to compare with
    # The published version number this was computed against, or "none". A publish names it.
    published: str = "none"
    changes: list[AccessChange] = field(default_factory=list)
    # The instructions compared with the published ones; empty when they are the same or
    # nothing is published.
    instructions: list[InstructionLine] = field(default_factory=list)

    @property
    def widens(self) -> bool:
        return any(c.widens for c in self.changes)


_DRIVE_KIND_LABELS = {
    "folder": "drive folder",
    "file": "drive file",
    "shared_drive": "drive shared drive",
    "sheet": "drive sheet",
    "template": "drive template",
    "section": "drive section",
}


def _grants(agent: AgentVersion) -> dict[str, tuple[str, str, tuple]]:
    """Normalised ID -> (kind, label, mapping) of every Notion and Drive grant."""
    found: dict[str, tuple[str, str, tuple]] = {}
    for db in agent.grants.notion_databases:
        mapping = (
            db.title_prop_id or db.title_prop,
            db.status_prop_id or db.status_prop,
            db.requested_by_prop_id or db.requested_by_prop,
            db.request_id_prop_id or db.request_id_prop,
            db.assignee_prop_id or db.assignee_prop,
        )
        found[normalize_id(db.id)] = ("database", db.name, mapping)
    for page in agent.grants.notion_pages:
        found[normalize_id(page.id)] = ("page", page.name, ())
    for grant in agent.grants.drive:
        # A sheet's mapping is its tab and columns: pointing the append at another tab or
        # other columns reads as "uses other properties", a widening the approver sees.
        # A template's mapping is its folder, shared drive and blanks: another folder,
        # drive or blanks reads the same way. A section's mapping is its Doc and heading:
        # another Doc or heading reads the same way (D-50).
        if grant.kind == "sheet":
            mapping = (grant.tab, *grant.columns)
        elif grant.kind == "template":
            mapping = (grant.folder_id, grant.drive_id, *grant.blanks)
        elif grant.kind == "section":
            mapping = (grant.doc_id, grant.heading)
        else:
            mapping = ()
        found[grant.id] = (_DRIVE_KIND_LABELS[grant.kind], grant.name, mapping)
    return found


def diff_instructions(old: str, new: str) -> list[InstructionLine]:
    """Every added and removed line, with three unchanged lines around each change."""
    if old == new:
        return []
    # Split on line feeds only, so a change to any other character shows as a changed line.
    before, after = old.split("\n"), new.split("\n")
    lines: list[InstructionLine] = []

    def skip(count: int) -> None:
        if count:
            what = "1 unchanged line" if count == 1 else f"{count} unchanged lines"
            lines.append(InstructionLine("skipped", what))

    shown = 0  # how far into ``before`` the comparison has got
    for group in SequenceMatcher(None, before, after).get_grouped_opcodes(3):
        skip(group[0][1] - shown)
        for tag, i1, i2, j1, j2 in group:
            if tag == "equal":
                lines += [InstructionLine("same", text) for text in before[i1:i2]]
            else:
                lines += [InstructionLine("removed", text) for text in before[i1:i2]]
                lines += [InstructionLine("added", text) for text in after[j1:j2]]
        shown = group[-1][2]
    skip(len(before) - shown)
    return lines


def _settings(agent: AgentVersion) -> dict[str, Any]:
    """What an approver calls each setting that changes what the agent does, and its value.
    The grants, actions and audience are compared on their own; ``team`` only labels cost."""
    follow_up, approval = agent.follow_up, agent.approval
    return {
        "name": agent.name,
        "what it is for": agent.description,
        "agents it may hand over to": ", ".join(agent.specialists),
        "most steps in one reply": agent.max_steps,
        "most changes it may start in one reply": agent.max_writes_per_turn,
        "hours until an unanswered approval expires": approval.expires_after_hours,
        "hours until an approval reminder": approval.reminder_after_hours,
        "minutes between checks of a request": follow_up.poll_interval_minutes,
        "days without change before a request is stale": follow_up.stale_after_days,
        "most days it follows a request": follow_up.max_watch_days,
        "offers to nudge the assignee": "yes" if follow_up.nudge else "no",
        "most nudges for one request": follow_up.max_nudges,
    }


def _grant_settings(agent: AgentVersion) -> dict[str, tuple[str, str]]:
    """Per grant, a setting that is not part of what the grant reaches: (label, value)."""
    found = {}
    for db in agent.grants.notion_databases:
        found[normalize_id(db.id)] = (
            f"statuses that count as done in '{db.name}'",
            ", ".join(db.done_values),
        )
    for grant in agent.grants.drive:
        if grant.kind == "sheet":
            # A grant from before the place was recorded means row 1, column A.
            place = f"{grant.first_column or 'A'}{grant.header_row or 1}"
            found[grant.id] = (f"where the header of sheet '{grant.name}' starts", place)
    return found


def _setting_changes(old: AgentVersion, new: AgentVersion) -> list[AccessChange]:
    changes = []
    if old.system_prompt != new.system_prompt:
        changes.append(AccessChange("changed", "what it is told to do (its instructions)", False))
    pairs = [
        (label, was, now)
        for (label, was), now in zip(_settings(old).items(), _settings(new).values(), strict=True)
    ]
    before = _grant_settings(old)
    pairs += [
        (label, before[grant_id][1], now)
        for grant_id, (label, now) in _grant_settings(new).items()
        if grant_id in before
    ]
    changes += [
        AccessChange("changed", f"{label}: now {now or 'none'} (was {was or 'none'})", False)
        for label, was, now in pairs
        if was != now
    ]
    return changes


def diff_access(
    old: AgentVersion | None,
    new: AgentVersion,
    old_audience: EffectiveAudience | None,
    new_audience: EffectiveAudience,
) -> AccessDiff:
    baseline = old is not None and old_audience is not None
    if old is None or old_audience is None:
        # Nothing published: everything the version grants and every place it answers is new.
        old = replace(new, grants=Grants(), actions=frozenset())
        old_audience = EffectiveAudience(True, (), False, (), False)
    changes: list[AccessChange] = []
    before, after = _grants(old), _grants(new)
    for nid, (kind, label, mapping) in after.items():
        if nid not in before:
            changes.append(AccessChange("added", f"{kind} grant '{label}' ({nid})", True))
        elif before[nid][2] != mapping:
            changes.append(
                AccessChange(
                    "changed", f"{kind} grant '{label}' ({nid}) uses other properties", True
                )
            )
        elif before[nid][1] != label:
            changes.append(
                AccessChange("changed", f"{kind} grant ({nid}) is now labelled '{label}'", False)
            )
    for nid, (kind, label, _) in before.items():
        if nid not in after:
            changes.append(AccessChange("removed", f"{kind} grant '{label}' ({nid})", False))

    # Compared as effective actions, so a legacy version and an explicit list equal to what
    # it offered show no change (D-52).
    old_actions, new_actions = effective_actions(old), effective_actions(new)
    for service, specs in selectable_actions().items():
        for spec in specs:
            if spec.name in new_actions and spec.name not in old_actions:
                changes.append(AccessChange("added", f"action {service}: {spec.label}", True))
            elif spec.name in old_actions and spec.name not in new_actions:
                changes.append(AccessChange("removed", f"action {service}: {spec.label}", False))

    for channel in sorted(set(new_audience.channels) - set(old_audience.channels)):
        changes.append(AccessChange("added", f"channel {channel}", True, channel))
    for channel in sorted(set(old_audience.channels) - set(new_audience.channels)):
        changes.append(AccessChange("removed", f"channel {channel}", False, channel))
    if new_audience.any_unmapped_channel != old_audience.any_unmapped_channel:
        wider = new_audience.any_unmapped_channel
        kind = "added" if wider else "removed"
        changes.append(AccessChange(kind, "every channel the tenant file does not map", wider))
    dm_closed = not new_audience.dm_everyone and not new_audience.dm_user_groups
    if dm_closed and (old_audience.dm_everyone or old_audience.dm_user_groups or not baseline):
        # An audience that omits dm closes direct messages to nobody; say so plainly,
        # with the way to keep them open, rather than as a technical comparison.
        changes.append(
            AccessChange(
                "changed", "direct messages: nobody (add dm: everyone to keep them open)", False
            )
        )
    elif new_audience.dm_everyone != old_audience.dm_everyone:
        wider = new_audience.dm_everyone
        changes.append(
            AccessChange(
                "changed",
                "direct messages are open to everyone"
                if wider
                else "direct messages no longer open to everyone",
                wider,
            )
        )
    if not old_audience.dm_everyone:
        for group in sorted(set(new_audience.dm_user_groups) - set(old_audience.dm_user_groups)):
            changes.append(AccessChange("added", f"direct messages for user group {group}", True))
    if not new_audience.dm_everyone and not dm_closed:
        for group in sorted(set(old_audience.dm_user_groups) - set(new_audience.dm_user_groups)):
            changes.append(
                AccessChange("removed", f"direct messages for user group {group}", False)
            )
    if new_audience.guests != old_audience.guests:
        changes.append(
            AccessChange(
                "changed",
                "guests allowed" if new_audience.guests else "guests no longer allowed",
                new_audience.guests,
            )
        )
    changes += _setting_changes(old, new)
    return AccessDiff(
        baseline=baseline,
        changes=changes,
        instructions=diff_instructions(old.system_prompt, new.system_prompt),
    )
