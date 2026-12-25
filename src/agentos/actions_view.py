"""What an agent's creator chooses and sees about its actions (D-52).

The list of choices comes from the connector manifests (``selectable_actions``), so a new
connector adds rows with no code here. ``action_sections`` is the checkbox list grouped by
service; ``action_hints`` tells a creator, in plain words, about an action ticked without
the grant it works on and a granted service with no action ticked.
"""

from __future__ import annotations

from dataclasses import dataclass

from agentos.config import AgentVersion, effective_actions
from agentos.connectors.manifest import request_list_actions, selectable_actions
from agentos.connectors.registry import held_grant_kinds


@dataclass(frozen=True)
class ActionRow:
    name: str
    label: str
    on: bool


@dataclass(frozen=True)
class ActionSection:
    service: str
    rows: list[ActionRow]


@dataclass(frozen=True)
class ActionHint:
    key: str  # the action the note is about, or the service when no action of it is ticked
    text: str


def action_sections(agent: AgentVersion) -> list[ActionSection]:
    """Every selectable action by service, ticked from the version's effective actions. An
    action another one replaced is listed only for a version that has it (D-62)."""
    chosen = effective_actions(agent)
    return [
        ActionSection(
            service,
            [
                ActionRow(s.name, s.label, s.name in chosen)
                for s in specs
                if s.name in chosen or not s.replaced_by
            ],
        )
        for service, specs in selectable_actions().items()
    ]


# What an agent with a request list is for: filing a request and finding the ones there.
_LIST_DEFAULTS = ("create_item", "search_items")


def list_action_rows(agent: AgentVersion, chosen: list[str] | None = None) -> list[ActionRow]:
    """The actions to offer where a person adds or creates a request list, without those the
    version has. ``chosen`` is what they ticked so far; None ticks the first two."""
    ticked = _LIST_DEFAULTS if chosen is None else chosen
    offered = set(request_list_actions()) - effective_actions(agent)
    rows = [row for section in action_sections(agent) for row in section.rows]
    return sorted(
        (ActionRow(r.name, r.label, r.name in ticked) for r in rows if r.name in offered),
        key=lambda r: _LIST_DEFAULTS.index(r.name) if r.name in _LIST_DEFAULTS else 9,
    )


def action_hints(agent: AgentVersion) -> list[ActionHint]:
    """Plain-words notes on a mismatch between the chosen actions and the grants."""
    chosen, held = effective_actions(agent), held_grant_kinds(agent.grants)
    hints: list[ActionHint] = []
    for service, specs in selectable_actions().items():
        hints += [
            ActionHint(s.name, f"{s.label} needs {s.needs_text} and has none yet.")
            for s in specs
            if s.name in chosen and s.needs and s.needs not in held
        ]
        if not any(s.name in chosen for s in specs):
            granted = [s.needs_text for s in specs if s.needs and s.needs in held]
            if granted:
                hints.append(
                    ActionHint(
                        service,
                        f"{granted[0][:1].upper()}{granted[0][1:]} is granted but no "
                        f"{service} action is ticked.",
                    )
                )
    return hints
