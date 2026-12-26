"""Whether what the model put in a call fits the tool's schema.

Our own checker, not a library: an unknown field is refused unless the schema opens itself, a
message never repeats what the model wrote (it reaches the workflow's history), and no schema
can keep it busy. It reads ``type`` (one or several), ``properties``, ``required``,
``additionalProperties``, ``items`` and ``enum``, at any depth. A word it does not know is not
checked: the system behind the tool has the last say.
"""

from __future__ import annotations

import re
from typing import Any

MAX_DEPTH = 32
# One step is one value looked at, or one compared with an ``enum``'s.
MAX_STEPS = 50_000
MAX_SHOWN = 40

_TYPES: dict[str, type | tuple[type, ...]] = {
    "string": str,
    "integer": int,
    "number": (int, float),
    "boolean": bool,
    "array": list,
    "object": dict,
    "null": type(None),
}


class _DoesNotFit(Exception):
    """The reason, worded for the model."""


def check_input(schema: dict, value: object) -> str | None:
    """Why ``value`` does not fit the object ``schema``, or None."""
    if not isinstance(value, dict):
        return "the input must be an object"
    try:
        _Check().fields(schema, value, "", 1, is_open=False)
    except _DoesNotFit as err:
        return str(err)
    return None


class _Check:
    def __init__(self) -> None:
        self._steps = 0

    def _step(self, depth: int) -> None:
        self._steps += 1
        if self._steps > MAX_STEPS:
            raise _DoesNotFit("the input is too large")
        if depth > MAX_DEPTH:
            raise _DoesNotFit("the input is nested too deeply")

    def value(self, schema: Any, value: object, at: str, depth: int) -> None:
        self._step(depth)
        if schema is False:
            raise _DoesNotFit(f"'{at}' must be left out")
        if not isinstance(schema, dict):
            return
        named = schema.get("type")
        kinds = [named] if isinstance(named, str) else named if isinstance(named, list) else []
        known = [k for k in kinds if isinstance(k, str) and k in _TYPES]
        if known and len(known) == len(kinds) and not any(_is_type(value, k) for k in known):
            raise _DoesNotFit(f"'{at}' must be {' or '.join(_a(k) for k in known)}")
        allowed = schema.get("enum")
        if isinstance(allowed, list) and not any(self._same(a, value, depth) for a in allowed):
            raise _DoesNotFit(f"'{at}' is not one of the allowed values")
        if isinstance(value, dict):
            self.fields(schema, value, at, depth, is_open="properties" not in schema)
        elif isinstance(value, list) and "items" in schema:
            for i, item in enumerate(value):
                self.value(schema["items"], item, f"{at}[{i}]", depth + 1)

    def fields(self, schema: dict, value: dict, at: str, depth: int, is_open: bool) -> None:
        """The fields of one object. ``is_open``: whether others than the named ones are
        allowed when the schema does not say."""
        named = schema.get("properties")
        properties = named if isinstance(named, dict) else {}
        others = schema.get("additionalProperties", is_open)
        prefix = f"{at}." if at else ""
        required = schema.get("required")
        for name in required if isinstance(required, list) else []:
            self._step(depth)
            if isinstance(name, str) and name not in value:
                raise _DoesNotFit(f"missing required field '{prefix}{name}'")
        for name, item in value.items():
            if name in properties:
                self.value(properties[name], item, f"{prefix}{name}", depth + 1)
            elif others is False:
                raise _DoesNotFit(f"unexpected field '{prefix}{_shown(name)}'")
            else:
                self.value(others, item, f"{prefix}{_shown(name)}", depth + 1)

    def _same(self, one: object, other: object, depth: int) -> bool:
        """Equal as JSON: true is not 1, and 1 is 1.0."""
        self._step(depth)
        if isinstance(one, bool) or isinstance(other, bool):
            return one is other
        if isinstance(one, list) and isinstance(other, list):
            return len(one) == len(other) and all(
                self._same(a, b, depth + 1) for a, b in zip(one, other, strict=True)
            )
        if isinstance(one, dict) and isinstance(other, dict):
            return one.keys() == other.keys() and all(
                self._same(one[k], other[k], depth + 1) for k in one
            )
        return one == other


def _is_type(value: object, kind: str) -> bool:
    if isinstance(value, bool):
        return kind == "boolean"
    return isinstance(value, _TYPES[kind])


def _a(kind: str) -> str:
    if kind == "null":
        return kind
    return f"{'an' if kind[0] in 'aeiou' else 'a'} {kind}"


def _shown(name: object) -> str:
    """A name the model made up, as far as a message may repeat it."""
    return re.sub(r"[^A-Za-z0-9_-]+", "_", str(name))[:MAX_SHOWN]
