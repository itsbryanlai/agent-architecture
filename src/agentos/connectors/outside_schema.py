"""What the model is given of the input schema of an outside system's tool.

A cleaned copy: only the keywords listed here, each only where its value is one a JSON Schema
may have, and every ``$ref`` written out. The model's provider refuses a whole request for one bad
schema, so what is doubtful is left out: that only loosens what the model may send, and the
system behind the tool has the last say. A schema that can't be written out has no copy.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from typing import Any
from urllib.parse import unquote

MAX_WRITTEN_OUT = 32 * 1024
MAX_DEPTH = 32

NOT_AN_OBJECT = "what it asks for isn't a list of named fields"
TOO_LARGE = "what it asks for is too long for an agent"
RECURSIVE = "what it asks for has no end: a part of it contains itself"
UNREADABLE = "what it asks for can't be read in full"
FIELD_NAME = "one of its fields has a name an agent can't use"

# What the model's provider takes as a field's name.
_FIELD = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_TYPES = frozenset({"string", "integer", "number", "boolean", "array", "object", "null"})


class SchemaRefused(Exception):
    """There is no copy for the model. The text completes "It can't be used: ..."."""


def _is_text(value: Any) -> bool:
    return isinstance(value, str)


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _is_count(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _is_type(value: Any) -> bool:
    if isinstance(value, list):
        names = [v for v in value if isinstance(v, str) and v in _TYPES]
        return 0 < len(names) == len(value) == len(set(names))
    return isinstance(value, str) and value in _TYPES


def _is_names(value: Any) -> bool:
    return (
        isinstance(value, list)
        and all(isinstance(v, str) for v in value)
        and len(set(value)) == len(value)
    )


_PLAIN: dict[str, Callable[[Any], bool]] = {
    "type": _is_type,
    "title": _is_text,
    "description": _is_text,
    "format": _is_text,
    "enum": lambda value: isinstance(value, list) and len(value) > 0,
    "const": lambda _: True,
    "default": lambda _: True,
    "examples": lambda value: isinstance(value, list),
    "minimum": _is_number,
    "maximum": _is_number,
    "exclusiveMinimum": _is_number,
    "exclusiveMaximum": _is_number,
    "multipleOf": lambda value: _is_number(value) and value > 0,
    "minLength": _is_count,
    "maxLength": _is_count,
    "minItems": _is_count,
    "maxItems": _is_count,
    "minProperties": _is_count,
    "maxProperties": _is_count,
    "uniqueItems": lambda value: isinstance(value, bool),
}
_CHOICES = ("anyOf", "oneOf", "allOf")
# These say something about a field and change nothing of what fits it.
_REMARKS = frozenset({"title", "description", "default", "examples"})


def schema_for_model(schema: dict[str, Any]) -> dict[str, Any]:
    """The copy the model is given, or ``SchemaRefused``."""
    copy = _Copy(schema).of(schema, (), 0)
    if not isinstance(copy, dict) or copy.get("type") != "object":
        raise SchemaRefused(NOT_AN_OBJECT)
    # The provider takes no choice between schemas at the top.
    choices = [copy.pop(word) for word in _CHOICES if word in copy]
    if choices and "properties" not in copy:
        raise SchemaRefused(NOT_AN_OBJECT)
    copy.setdefault("properties", {})
    if _length(copy) > MAX_WRITTEN_OUT:
        raise SchemaRefused(TOO_LARGE)
    return copy


class _Copy:
    def __init__(self, root: dict[str, Any]) -> None:
        self._root = root
        self._left = MAX_WRITTEN_OUT

    def _spend(self, length: int) -> None:
        """Stop as soon as too much is written: references can double it at every step."""
        self._left -= length
        if self._left < 0:
            raise SchemaRefused(TOO_LARGE)

    def of(self, schema: Any, inside: tuple[str, ...], depth: int) -> dict[str, Any] | bool:
        """The copy of ``schema``, met while the references ``inside`` are written out."""
        self._spend(2)
        if isinstance(schema, bool):
            return schema
        if not isinstance(schema, dict):
            raise SchemaRefused(UNREADABLE)
        if depth > MAX_DEPTH:
            raise SchemaRefused(TOO_LARGE)
        copy = self._words(schema, inside, depth)
        if "$ref" not in schema:
            return copy
        ref = schema["$ref"]
        if ref in inside:
            raise SchemaRefused(RECURSIVE)
        meant = self.of(self._find(ref), (*inside, ref), depth + 1)
        if not copy:
            return meant
        if isinstance(meant, dict) and copy.keys() <= _REMARKS:
            return meant | copy
        remarks = {word: copy.pop(word) for word in list(copy) if word in _REMARKS}
        return remarks | {"allOf": [meant, copy]}

    def _words(self, schema: dict[str, Any], inside: tuple[str, ...], depth: int) -> dict[str, Any]:
        copy: dict[str, Any] = {}
        for word, fits in _PLAIN.items():
            if word in schema:
                self._spend(len(word) + _length(schema[word]))
                if fits(schema[word]):
                    copy[word] = schema[word]
        properties = schema.get("properties")
        if isinstance(properties, dict):
            copy["properties"] = {}
            for name, inner in properties.items():
                if not _FIELD.fullmatch(name):
                    raise SchemaRefused(FIELD_NAME)
                self._spend(len(name))
                if (field := self._object(inner, inside, depth)) is not None:
                    copy["properties"][name] = field
        # The provider takes no name here that isn't one of the fields.
        if _is_names(schema.get("required")):
            fields = copy.get("properties", {})
            if needed := [name for name in schema["required"] if name in fields]:
                copy["required"] = needed
        if isinstance(schema.get("additionalProperties"), dict | bool):
            copy["additionalProperties"] = self.of(
                schema["additionalProperties"], inside, depth + 1
            )
        if isinstance(schema.get("items"), dict | bool):
            item = self._object(schema["items"], inside, depth)
            if item is not None:
                copy["items"] = item
        for word in _CHOICES:
            choices = schema.get(word)
            if isinstance(choices, list) and choices:
                self._spend(len(word))
                copies = [self._object(choice, inside, depth) for choice in choices]
                if None not in copies:
                    copy[word] = copies
        return copy

    def _object(self, schema: Any, inside: tuple[str, ...], depth: int) -> dict[str, Any] | None:
        """The copy where the provider takes no bare yes or no: anything fits an empty one, and
        None stands for the one nothing fits."""
        copy = self.of(schema, inside, depth + 1)
        if isinstance(copy, bool):
            return {} if copy else None
        return copy

    def _find(self, ref: Any) -> Any:
        """What ``ref`` points at in this same schema. Nothing is ever fetched."""
        if ref == "#":
            raise SchemaRefused(RECURSIVE)
        if not isinstance(ref, str) or not ref.startswith("#/"):
            raise SchemaRefused(UNREADABLE)
        found: Any = self._root
        for step in unquote(ref[2:]).split("/"):
            step = step.replace("~1", "/").replace("~0", "~")
            if not isinstance(found, dict) or step not in found:
                raise SchemaRefused(UNREADABLE)
            found = found[step]
        return found


def _length(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False).encode("utf-8", "replace"))
