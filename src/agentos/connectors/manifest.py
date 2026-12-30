"""Connector manifests: the safety metadata that sits on top of each tool.

Calling a tool is generic; what makes a tool safe for an agent that does work
is its risk class, whether it is scoped to the requester, how a write avoids
duplicates, and whether an admin may let it run without the requester's
approval (``low_risk``, a comment or a suggested edit only). That metadata lives in a YAML
manifest per connector.

The runtime reads it. ``screen`` classifies a call the model made: a read tool runs at
once, a tool whose ``risk`` is a write becomes a task that asks for the requester's
approval, unless an admin's policy lets a low-risk action run without it (D-43; its
``idempotency`` method says which kind of task carries it out), and input that does
not fit the tool's schema is refused with a message for the model. ``TOOLS`` holds every
manifest's tools by name.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

import yaml

from agentos.connectors.input_check import check_input
from agentos.models import CALL_TOOL, READ_KIND, ROLLOUT_KIND

MANIFEST_DIR = Path(__file__).parent / "manifests"

# The kind of task that carries out a write, by the idempotency method its manifest declares:
# an item carrying a marker property is created, a comment ending in a marker is posted, a
# sheet row carrying developer metadata is appended, a Doc carrying a marker appProperty is
# copied from a template, a Doc section is replaced at the read revision, or suggested at it
# (a suggested edit is a replace task whose tool is ``suggest_edit``, D-54). Suggested edits
# anywhere in a Doc are a kind of their own (D-62).
WRITE_KINDS = {
    "marker_property": "create_item",
    "marker_text": "add_comment",
    "developer_metadata": "append_row",
    "app_properties": "create_doc",
    # A slide's text is done once its element reads as approved.
    "slide_text": "replace_slide_text",
    "revision": "replace_section",
    "revision_suggest": "replace_section",
    "revision_suggest_edits": "suggest_doc_edit",
    # An event is created under an ID made from the task, without or with guests; one is moved
    # only while it is as the card showed it, and then carries the task's key.
    "event_id": "create_event",
    "event_id_guests": "invite_to_event",
    "event_etag": "move_event",
    # A tool of a system the tenant connected itself offers no way to look for what it did.
    "sent_once": CALL_TOOL,
}

# The idempotency methods of the actions an admin may relax (D-43): a comment, and a
# suggested edit the Doc's owner still accepts or rejects (D-54). Never a create, an
# append, a replace or suggested edits anywhere in a Doc (D-62).
LOW_RISK_METHODS = frozenset({"marker_text", "revision_suggest"})


class RiskClass(str, Enum):
    READ = "read"
    WRITE_REVERSIBLE = "write_reversible"
    WRITE_IRREVERSIBLE = "write_irreversible"


@dataclass(frozen=True)
class ToolSpec:
    name: str
    risk: RiskClass
    description: str
    input_schema: dict
    requester_scoped: str | None = None  # name of the hidden person field
    idempotency: str | None = None  # idempotency method, e.g. "marker_property"
    offer_to_llm: bool = True
    # An admin may turn requester approval off for this action (D-43). Only a comment
    # action may carry it; loading refuses the flag on anything else.
    low_risk: bool = False
    connector: str = ""  # the manifest's connector; empty for a spec built outside one
    # Set on an action an agent's creator may switch on or off (D-52): a short phrase that
    # completes "This agent may ...". A tool with no label is never a choice (a knowledge
    # search follows the grants; the task list follows the write actions).
    label: str = ""
    service: str = ""  # the manifest's service name, shown beside its actions
    # The kind of grant the action works on (each connector's ``grant_kinds``) and
    # how to say it, so the console can tell a creator who ticked an action that its grant
    # is missing. Empty for a tool with no grant of its own.
    needs: str = ""
    needs_text: str = ""
    # The action that took this one's place: the console then offers this one only to a
    # version that already has it, which keeps it and may drop it (D-62).
    replaced_by: str = ""
    # The action works only while the connection is the agent's own user in the customer's
    # Google Workspace: Google lets no other account of ours invite people.
    own_user: bool = False
    # Where a call goes, for a tool of a system the tenant connected itself.
    host: str = ""
    # Set on a tool that reads, but in a run of its own instead of the turn: ``ROLLOUT_KIND``.
    kind: str = ""

    @property
    def is_write(self) -> bool:
        return self.risk is not RiskClass.READ

    def llm_definition(self) -> dict:
        """The Anthropic tool definition, with the requester field removed.

        The person field of a requester-scoped tool is filled in by the runtime,
        so the LLM must not see it or be able to set it.
        """
        schema = copy.deepcopy(self.input_schema)
        if self.requester_scoped:
            schema.get("properties", {}).pop(self.requester_scoped, None)
            required = [r for r in schema.get("required", []) if r != self.requester_scoped]
            if required:
                schema["required"] = required
            else:
                schema.pop("required", None)
        return {"name": self.name, "description": self.description, "input_schema": schema}


@dataclass(frozen=True)
class Stopped:
    """A tool that can't be used just now. ``why`` completes a sentence that starts with it."""

    label: str
    service: str
    why: str


class ToolSet(dict[str, ToolSpec]):
    """The tools that exist for an agent. A stopped one isn't among them, so nothing offers or
    runs it; ``stopped`` is only for saying so where a version still names it."""

    def __init__(self, tools: Mapping[str, ToolSpec]):
        super().__init__(tools)
        self.stopped: dict[str, Stopped] = {}


def stopped_tools(tools: Mapping[str, ToolSpec]) -> Mapping[str, Stopped]:
    return tools.stopped if isinstance(tools, ToolSet) else {}


@dataclass(frozen=True)
class Manifest:
    connector: str
    tools: dict[str, ToolSpec]


def load_manifest(path: str | Path) -> Manifest:
    with open(path, encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)
    connector = str(raw["connector"])
    tools = {}
    for name, spec in (raw.get("tools") or {}).items():
        risk = RiskClass(spec["risk"])
        low_risk = bool(spec.get("low_risk", False))
        if low_risk and (
            risk is RiskClass.READ or (spec.get("idempotency") or "") not in LOW_RISK_METHODS
        ):
            raise ValueError(
                f"tool '{name}': low_risk may only mark a comment or a suggested edit, "
                "never a create, append or replace"
            )
        kind = str(spec.get("kind", ""))
        if kind and (kind != ROLLOUT_KIND or risk is not RiskClass.READ):
            raise ValueError(f"tool '{name}': kind may only be '{ROLLOUT_KIND}', on a read")
        tools[name] = ToolSpec(
            name=name,
            risk=risk,
            description=str(spec.get("description", "")).strip(),
            input_schema=spec.get("input_schema") or {"type": "object", "properties": {}},
            requester_scoped=spec.get("requester_scoped"),
            idempotency=spec.get("idempotency"),
            offer_to_llm=bool(spec.get("offer_to_llm", True)),
            low_risk=low_risk,
            connector=connector,
            label=str(spec.get("label", "")).strip(),
            needs=str(spec.get("needs", "")).strip(),
            needs_text=str(spec.get("needs_text", "")).strip(),
            replaced_by=str(spec.get("replaced_by", "")).strip(),
            own_user=bool(spec.get("own_user", False)),
            service=str(spec.get("service") or raw.get("service") or "").strip(),
            kind=kind,
        )
    return Manifest(connector=connector, tools=tools)


def _load_all() -> dict[str, ToolSpec]:
    tools: dict[str, ToolSpec] = {}
    for path in sorted(MANIFEST_DIR.glob("*.yaml")):
        for name, spec in load_manifest(path).tools.items():
            if name in tools:
                raise ValueError(f"tool '{name}' is declared in more than one manifest")
            tools[name] = spec
    return tools


TOOLS: dict[str, ToolSpec] = _load_all()


def screen(tools: Mapping[str, ToolSpec], name: str, tool_input: object) -> tuple[str, str]:
    """What ``tools`` say about a call the model made, as ``(kind, problem)``.

    ``kind`` is ``READ_KIND``, or the kind of task a write becomes (see ``WRITE_KINDS``), or the
    ``kind`` the tool declares itself, or "" for a name none of them offers to the model. ``problem`` is why the input does not fit
    the tool's schema ("" when it does), worded for the model. A write whose idempotency
    method no task implements is not run: its kind is "".
    """
    spec = tools.get(name)
    if spec is None or not spec.offer_to_llm:
        return "", ""
    kind = spec.kind or READ_KIND
    if spec.is_write:
        kind = WRITE_KINDS.get(spec.idempotency or "", "")
        if not kind:
            return "", ""
    problem = check_input(spec.llm_definition()["input_schema"], tool_input)
    return kind, "" if problem is None else f"Invalid input for {name}: {problem}."


def low_risk_actions() -> list[str]:
    """The actions an admin may turn requester approval off for (D-43), by name."""
    return sorted(name for name, spec in TOOLS.items() if spec.low_risk)


def selectable_actions(tools: Mapping[str, ToolSpec]) -> dict[str, list[ToolSpec]]:
    """The actions an agent's creator chooses from (D-52), by service name.

    An action is a tool offered to the model that carries a ``label``. A new connector's
    manifest adds its rows here and nowhere else.
    """
    found: dict[str, list[ToolSpec]] = {}
    for spec in tools.values():
        if spec.offer_to_llm and spec.label:
            found.setdefault(spec.service or spec.connector, []).append(spec)
    return found


def selectable_action_names(tools: Mapping[str, ToolSpec]) -> frozenset[str]:
    """Every selectable action's tool name."""
    return frozenset(s.name for specs in selectable_actions(tools).values() for s in specs)


def tool_label(tools: Mapping[str, ToolSpec], name: str) -> str:
    """The phrase for a selectable action, or the tool name for any other."""
    spec = tools.get(name)
    if spec is None:
        if stopped := stopped_tools(tools).get(name):
            return f"{stopped.label} ({stopped.service}), which {stopped.why}"
        if is_custom_action(name):
            return "An action of another system that is no longer available"
        return f"An action that is no longer available ({name})"
    if spec.host:
        return f"{spec.label} ({spec.service})"
    return spec.label or name


def access_words(spec: ToolSpec) -> str:
    """A selectable action as an approver reads it: for one of a system the tenant connected
    itself also which system, where it is, and that a read asks nobody."""
    if not spec.host:
        return f"action '{spec.label}'"
    where = f"action '{spec.label}' in {spec.service} ({spec.host})"
    if spec.is_write:
        return where
    return (
        f"{where}. Runs without asking anyone. What the agent puts in the request is sent to "
        f"{spec.host}."
    )


# The name of an action of a system a tenant connected itself: built by
# ``ids.custom_action_name`` and looked up as it is, never taken apart.
CUSTOM_ACTION = r"x_[a-z0-9]{10}_[A-Za-z0-9_-]{1,44}_[0-9a-f]{6}"


def is_custom_action(name: object) -> bool:
    """Whether ``name`` has the shape of a tenant's own action. Only the tenant's catalog says
    whether there is one."""
    return isinstance(name, str) and re.fullmatch(CUSTOM_ACTION, name) is not None


def require_idempotency(tools: Mapping[str, ToolSpec], method: str) -> None:
    """Raise unless some write in ``tools`` declares ``method``.

    A write activity names the idempotency method it implements. When no tool declares
    that method for a write, the tools describe writes this code does not make (or this
    one is no longer declared), so it stops before anything is sent.
    """
    if not any(spec.is_write and spec.idempotency == method for spec in tools.values()):
        raise ValueError(f"no write among the agent's tools declares idempotency '{method}'")


def request_list_actions(tools: Mapping[str, ToolSpec]) -> list[str]:
    """The selectable actions that work on a Notion request list."""
    return [
        spec.name
        for specs in selectable_actions(tools).values()
        for spec in specs
        if spec.needs == "notion_database"
    ]
