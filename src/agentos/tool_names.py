"""The names of our own functions, kept out of what a person reads.

A model is given its tools by name and repeats the names in its replies, whatever it is told.
So its reply is rewritten before anything stores or shows it: a function's name becomes the
phrase a person knows the action by.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import replace

from agentos.connectors.manifest import (
    CUSTOM_ACTION,
    TOOLS,
    ToolSpec,
    is_custom_action,
    stopped_tools,
)
from agentos.models import LLMResponse
from agentos.setup_assistant import SETUP_TOOLS

HAND_OFF_TOOL = "hand_off"
# Ends work an agent does by itself without a message. Offered only then.
STAY_SILENT_TOOL = "stay_silent"
# Asks another agent for something and goes on with what it answers.
ASK_AGENT_TOOL = "ask_agent"

# A tool that is no action an agent's creator chooses has no label in its manifest.
_PHRASES = {
    HAND_OFF_TOOL: "Hand over to another agent",
    STAY_SILENT_TOOL: "Post nothing",
    ASK_AGENT_TOOL: "Ask another agent",
    "read_doc": "Read a Google Doc",
    "read_slides": "Read a Google Slides deck",
    "read_section": "Read a section of a Doc",
    "search_knowledge": "Search the documents",
    "get_item": "Read a Notion item",
    "my_tasks": "List your requests",
    "see_setup": "Look at the draft",
    "set_basics": "Set the name and what it helps with",
    "set_audience": "Set who may use the agent",
    "set_actions": "Set what the agent may do",
    "set_scheduled_work": "Set up scheduled work",
    "set_event_work": "Set up work that starts when something happens",
    "set_agents_to_ask": "Choose the agents it may ask",
    "remove_scheduled_work": "Remove work it does by itself",
    "use_request_list": "Use a request list",
    "offer_connect": "Show the connect buttons",
    "offer_picker": "Choose pages, lists or files",
    "offer_create_list": "Create a request list",
    "suggest_questions": "Suggest questions to try",
    "offer_turn_on": "Show the turn-on card",
}

# A name without "_" is an ordinary word ("find"), so it stays. A new tool that has neither a
# label nor a phrase stops the start here.
_SHOWN = {name: _PHRASES[name] for name in (HAND_OFF_TOOL, STAY_SILENT_TOOL, ASK_AGENT_TOOL)} | {
    name: (TOOLS[name].label if name in TOOLS else "") or _PHRASES[name]
    for name in [*TOOLS, *SETUP_TOOLS]
    if "_" in name
}

# An action of a system the tenant connected itself is known by the shape of its name.
_CUSTOM = "Use a connected system"
_NAMES = "|".join([*(name.replace("_", r"\\?_") for name in _SHOWN), CUSTOM_ACTION])
_KIND = r"(?:function|tool|action)s?"

_MENTION = re.compile(
    rf"""
    # Left as it is: the target of a link, and an address with or without its scheme.
    \]\((?:[^()\n]|\([^()\n]*\))*\)
    | [a-z][a-z0-9+.-]{{0,20}}://[^\s<>|`]+
    | (?:[a-z0-9-]{{1,63}}\.){{1,5}}[a-z]{{2,}}/[^\s<>|`]*
    |
    (?<![a-z0-9_@]) (?<![a-z0-9]\.)
    (?:{_KIND}[ \t]+)?
    (?P<emphasis>\*{{1,3}}|_{{1,2}})?
    (?P<quote>["'“‘])?
    (?P<tick>`{{1,3}})?
    (?:(?:functions|tools)\.)?
    (?P<name>{_NAMES})
    (?:\((?:[^()\n]|\([^()\n]*\))*\))?
    (?(tick)(?P=tick)(?:s(?![a-z0-9_]))?)
    (?(quote)["'”’])
    (?(emphasis)(?P=emphasis))
    # Not a longer name, an email address or a file.
    (?!\\?_|[a-z0-9@]|\.[a-z0-9])
    (?:(?:[ \t]+|-){_KIND}(?![a-z0-9_-]))?
    """,
    re.VERBOSE | re.IGNORECASE | re.ASCII,
)


def action_words(tool: str, unknown: str = "something else") -> str:
    """What a person calls a tool, for one shown by itself; ``unknown`` for no tool of ours."""
    return _CUSTOM if is_custom_action(tool) else _SHOWN.get(tool, unknown)


def _named(mention: re.Match[str]) -> str:
    return (mention["name"] or "").replace("\\", "").lower()


def without_tool_names(
    resp: LLMResponse, asked: str, tools: Mapping[str, ToolSpec] = TOOLS
) -> LLMResponse:
    """``resp`` with our function names in its text replaced by what a person calls them; for
    an action of a system the tenant connected itself that is its label in ``tools``.

    A name in ``asked``, the person's own latest message, is their word and stays. Tool calls
    and thinking are never changed.
    """
    labels = {name.lower(): t.label for name, t in (*stopped_tools(tools).items(), *tools.items())}
    theirs = {_named(m) for m in _MENTION.finditer(asked)}

    def shown(mention: re.Match[str]) -> str:
        name = _named(mention)
        if not name or name in theirs:
            return mention[0]
        emphasis = mention["emphasis"] or ""
        return f"{emphasis}“{_SHOWN.get(name) or labels.get(name, _CUSTOM)}”{emphasis}"

    return replace(
        resp,
        text=resp.text and _MENTION.sub(shown, resp.text),
        content=[
            {**b, "text": _MENTION.sub(shown, b["text"])} if b.get("type") == "text" else b
            for b in resp.content
        ],
    )
