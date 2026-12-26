"""A small client for a tool server a customer names (Model Context Protocol over HTTP).

It speaks the version without a session (2026-07-28) and falls back to the two before it, which
open one. It declares no capabilities, so a server that asks something back has failed the call.
A call is built and checked in full by ``prepare_call`` and sent once, by ``send``: between the
two the caller can record that it is about to be sent. All HTTP goes through ``outside_http``;
failures are its ``OutsideError``.
"""

from __future__ import annotations

import asyncio
import base64
import itertools
import json
import logging
import re
import time
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import aclosing
from dataclasses import dataclass, field
from typing import Any

from agentos.connectors.notion_limiter import NotionLimiter
from agentos.connectors.outside_http import (
    Address,
    Fault,
    Head,
    OutsideError,
    OutsideHttp,
    Request,
    Sent,
    clean_text,
    is_header_value,
    read_json,
    whole,
)

log = logging.getLogger("agentos.mcp_client")

MODERN = "2026-07-28"
LEGACY = ("2025-11-25", "2025-06-18")
CLIENT = {"name": "agentos", "version": "1"}
MAX_EVENTS = 2000
MAX_TOOLS = 200
MAX_PAGES = 20
# For one tenant and server, from one process. Opening a session takes one, and so does each
# page of tools and each call.
TAKES_PER_MINUTE = 240

_HEADER_MISMATCH, _MISSING_CAPABILITY, _UNSUPPORTED_VERSION = -32020, -32021, -32022
_LARGEST_INTEGER = 2**53 - 1
_ENCODED = re.compile(r"=\?base64\?.*\?=", re.DOTALL)
_TOKEN = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
_VISIBLE = re.compile(r"[!-~]+")
MAX_SESSION_ID = 1024
_HEADER = "x-mcp-header"
_HEADER_TYPES = ("string", "integer", "boolean")
# Under these words of a schema stands data, not a schema.
_DATA_WORDS = frozenset({"const", "default", "enum", "examples"})


@dataclass(frozen=True)
class OutsideTool:
    """A tool as the server describes it: cleaned, and otherwise its own words."""

    name: str
    title: str
    description: str
    input_schema: dict[str, Any]
    annotations: dict[str, Any]


@dataclass(frozen=True)
class ToolList:
    """``left_out`` names the tools whose header marks are invalid, which can't be called."""

    tools: tuple[OutsideTool, ...]
    left_out: tuple[str, ...]


@dataclass(frozen=True)
class PreparedCall:
    request: Request
    request_id: int


@dataclass(frozen=True)
class ToolAnswer:
    """What a tool answered, its own error included. Each item of ``content`` has a ``type``,
    and one of type ``text`` has a ``text``."""

    is_error: bool
    content: tuple[dict[str, Any], ...] = field(repr=False)
    structured: Any = field(repr=False)


class McpClient:
    """One per process. Tenants share nothing in it but the code."""

    def __init__(
        self, http: OutsideHttp | None = None, clock: Callable[[], float] = time.monotonic
    ):
        self._http = http or OutsideHttp()
        self._clock = clock
        self._limits: dict[tuple[str, str], NotionLimiter] = {}

    async def open(
        self, tenant_id: str, address: Address, token: str | None, *, deadline: float
    ) -> McpSession:
        """Find out which version the server speaks. ``deadline``, here and below, is in
        seconds and covers the whole operation."""
        key = (tenant_id, address.host)
        limit = self._limits.get(key)
        if limit is None:
            half = TAKES_PER_MINUTE // 2  # saved up, and the other half refilled in a minute
            limit = NotionLimiter(half / 60, half, self._clock, _refuse_to_wait)
            self._limits[key] = limit
        session = McpSession(self._http, tenant_id, address, token, limit)
        await limit.acquire(bulk=False)
        await session._negotiate(_until(deadline))
        return session


class McpSession:
    """One tenant's conversation with one server, for the length of one piece of work."""

    def __init__(
        self,
        http: OutsideHttp,
        tenant_id: str,
        address: Address,
        token: str | None,
        limit: NotionLimiter,
    ):
        self.version = MODERN
        # What the server calls itself, in its own words; empty when it doesn't say.
        self.server_title = ""
        self._http = http
        self._tenant_id = tenant_id
        self._address = address
        self._limit = limit
        self._ids = itertools.count(1)
        self._headers = [
            ("Accept", "application/json, text/event-stream"),
            ("Content-Type", "application/json"),
        ]
        if token is not None:
            if not _VISIBLE.fullmatch(token):
                raise OutsideError(Fault.NOT_SENDABLE, Sent.NEVER)
            self._headers.append(("Authorization", f"Bearer {token}"))
        self._session_headers: list[tuple[str, str]] = []

    async def list_tools(self, *, deadline: float) -> ToolList:
        """Every tool, in the server's order. A name that comes twice stands here twice."""
        until = _until(deadline)
        tools: list[OutsideTool] = []
        left_out: list[str] = []
        cursor: dict[str, Any] = {}
        for _ in range(MAX_PAGES):
            await self._limit.acquire(bulk=False)
            result = _result(await self._ask("tools/list", cursor, until))
            for item in _typed(result.get("tools"), list):
                tool = _tool(item)
                if _header_paths(tool.input_schema) is None:
                    left_out.append(tool.name)
                else:
                    tools.append(tool)
            if len(tools) + len(left_out) > MAX_TOOLS:
                break
            following = _optional(result.get("nextCursor"), "")
            if not following:
                if left_out:
                    log.warning(
                        "tenant=%s: %d tools of an outside server left out, invalid header marks",
                        self._tenant_id,
                        len(left_out),
                    )
                return ToolList(tuple(tools), tuple(left_out))
            cursor = {"cursor": following}
        raise OutsideError(Fault.TOO_MANY_TOOLS)

    async def prepare_call(self, tool: OutsideTool, arguments: dict[str, Any]) -> PreparedCall:
        """Build and check all of a call. Sends nothing."""
        headers = []
        if self.version == MODERN:
            headers.append(("Mcp-Name", _header_text(tool.name)))
            headers += _argument_headers(tool.input_schema, arguments)
        params = {"name": tool.name, "arguments": arguments}
        call = self._request("tools/call", params, headers)
        await self._limit.acquire(bulk=False)
        return call

    async def send(self, call: PreparedCall, *, deadline: float) -> ToolAnswer:
        """Send ``call``, once. When it fails, ``OutsideError.sent`` says what is known."""
        _, message = await self._exchange(call, _until(deadline))
        result = _result(message)
        content = result.get("content", [] if "structuredContent" in result else None)
        for item in _typed(content, list):
            if _typed(_typed(item, dict).get("type"), str) == "text":
                _typed(item.get("text"), str)
        is_error = _typed(result.get("isError", False), bool)
        return ToolAnswer(is_error, tuple(content), result.get("structuredContent"))

    async def _negotiate(self, until: float) -> None:
        supported = await self._discover(until)
        if MODERN in supported:
            return
        if supported and not set(LEGACY) & set(supported):
            raise OutsideError(Fault.UNSUPPORTED_VERSION)
        self.version = next((v for v in LEGACY if v in supported), LEGACY[0])
        hello = {"protocolVersion": self.version, "capabilities": {}, "clientInfo": CLIENT}
        head, message = await self._exchange(self._request("initialize", hello), until)
        hello_back = _result(message)
        self.server_title = _title(hello_back.get("serverInfo"))
        self.version = _typed(hello_back.get("protocolVersion"), str)
        if self.version not in LEGACY:
            raise OutsideError(Fault.UNSUPPORTED_VERSION)
        self._session_headers = [("MCP-Protocol-Version", self.version)]
        session_id = head.headers.get("mcp-session-id")
        if session_id is not None:
            if len(session_id) > MAX_SESSION_ID or not _VISIBLE.fullmatch(session_id):
                raise OutsideError(Fault.UNREADABLE)
            self._session_headers.append(("Mcp-Session-Id", session_id))
        ready = {"jsonrpc": "2.0", "method": "notifications/initialized"}
        await self._http.exchange(self._post(ready, []), _read_accepted, until=until)

    async def _discover(self, until: float) -> list[str]:
        """The versions the server names; none when it doesn't know the question."""
        call = self._request("server/discover", {})
        _, message = await self._exchange(call, until, is_probe=True)
        error = message.get("error")
        if error is None:
            found = _result(message)
            meta = found.get("_meta")
            if isinstance(meta, dict):
                self.server_title = _title(meta.get("io.modelcontextprotocol/serverInfo"))
            versions = _typed(found.get("supportedVersions"), list)
        elif error["code"] == _UNSUPPORTED_VERSION:
            data = error.get("data")
            versions = data.get("supported") if isinstance(data, dict) else None
            versions = [v for v in _typed(versions, list) if v != MODERN]
        elif error["code"] in (_HEADER_MISMATCH, _MISSING_CAPABILITY):
            raise OutsideError(Fault.RPC_ERROR, Sent.REFUSED, rpc_code=error["code"])
        else:
            return []
        if not versions:
            raise OutsideError(Fault.UNSUPPORTED_VERSION)
        return [_typed(version, str) for version in versions]

    async def _ask(self, method: str, params: dict[str, Any], until: float) -> dict[str, Any]:
        _, message = await self._exchange(self._request(method, params), until)
        return message

    def _request(
        self, method: str, params: dict[str, Any], headers: list[tuple[str, str]] | None = None
    ) -> PreparedCall:
        request_id = next(self._ids)
        headers = list(headers or [])
        if self.version == MODERN:
            headers += [("MCP-Protocol-Version", MODERN), ("Mcp-Method", method)]
            meta = {
                "io.modelcontextprotocol/protocolVersion": MODERN,
                "io.modelcontextprotocol/clientInfo": CLIENT,
                "io.modelcontextprotocol/clientCapabilities": {},
            }
            params = {**params, "_meta": meta}
        message = {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
        return PreparedCall(self._post(message, headers), request_id)

    def _post(self, message: dict[str, Any], headers: list[tuple[str, str]]) -> Request:
        try:
            body = json.dumps(message, ensure_ascii=False, allow_nan=False).encode()
        except (TypeError, ValueError, RecursionError):
            body = None
        if body is None:
            raise OutsideError(Fault.NOT_SENDABLE, Sent.NEVER)
        all_headers = (*self._headers, *self._session_headers, *headers)
        return Request("POST", self._address, all_headers, body)

    async def _exchange(
        self, call: PreparedCall, until: float, is_probe: bool = False
    ) -> tuple[Head, dict[str, Any]]:
        async def read(head: Head, chunks: AsyncIterator[bytes]) -> tuple[Head, dict[str, Any]]:
            if head.status == 200:
                return head, await _message(head, chunks, call.request_id)
            failure = _by_status(head)
            if is_probe and failure.fault is Fault.REFUSED and head.status != 403:
                return head, await _refusal(chunks)
            raise failure

        return await self._http.exchange(call.request, read, until=until)


def _until(deadline: float) -> float:
    return asyncio.get_running_loop().time() + deadline


async def _refuse_to_wait(_: float) -> None:
    raise OutsideError(Fault.TOO_MANY_CALLS, Sent.NEVER)


def _by_status(head: Head) -> OutsideError:
    status = head.status
    if status in (401, 403):
        challenge = head.headers.get("www-authenticate")
        fault = Fault.UNAUTHORIZED if status == 401 else Fault.REFUSED
        return OutsideError(
            fault,
            Sent.REFUSED,
            status=status,
            challenge=None if challenge is None else clean_text(challenge),
        )
    if status == 429:
        return OutsideError(Fault.RATE_LIMITED, Sent.REFUSED, status=status)
    if 400 <= status < 500:
        sent = Sent.REFUSED if status in (400, 404) else Sent.MAYBE
        return OutsideError(Fault.REFUSED, sent, status=status)
    fault = Fault.SERVER_ERROR if status >= 500 else Fault.UNREADABLE
    return OutsideError(fault, status=status)


async def _read_accepted(head: Head, _: AsyncIterator[bytes]) -> None:
    if head.status not in (200, 202, 204):
        raise _by_status(head)


async def _message(head: Head, chunks: AsyncIterator[bytes], request_id: int) -> dict[str, Any]:
    """The answer to our request: the whole body, or one event of a stream."""
    kind = head.headers.get("content-type", "").partition(";")[0].strip().lower()
    if kind == "application/json":
        return _checked(read_json(await whole(chunks)), request_id)
    if kind == "text/event-stream":
        async with aclosing(_events(chunks)) as events:
            async for data in events:
                message = _typed(read_json(data), dict)
                # A server's progress notes, and requests of the older versions.
                if "method" not in message:
                    return _checked(message, request_id)
    raise OutsideError(Fault.UNREADABLE)


async def _refusal(chunks: AsyncIterator[bytes]) -> dict[str, Any]:
    """The error in the body of a refused request, with code 0 when it isn't one of ours."""
    try:
        message = read_json(await whole(chunks))
    except OutsideError:
        message = None
    error = message.get("error") if isinstance(message, dict) else None
    is_error = isinstance(error, dict) and type(error.get("code")) is int
    return {"error": error if is_error else {"code": 0}}


def _checked(message: Any, request_id: int) -> dict[str, Any]:
    message = _typed(message, dict)
    ours = message.get("jsonrpc") == "2.0" and _typed(message.get("id"), int) == request_id
    if not ours or ("result" in message) == ("error" in message):
        raise OutsideError(Fault.UNREADABLE)
    if "error" in message:
        _typed(_typed(message["error"], dict).get("code"), int)
    else:
        _typed(message["result"], dict)
    return message


def _result(message: dict[str, Any]) -> dict[str, Any]:
    if "error" in message:
        raise OutsideError(Fault.RPC_ERROR, rpc_code=message["error"]["code"])
    kind = message["result"].get("resultType", "complete")
    if kind != "complete":
        raise OutsideError(Fault.INPUT_REQUIRED if kind == "input_required" else Fault.UNREADABLE)
    return message["result"]


async def _events(chunks: AsyncIterator[bytes]) -> AsyncIterator[bytes]:
    """The data of each event of a stream. An event the stream ends in is none."""
    seen = 0
    data: list[bytes] = []
    unfinished: list[bytes] = []
    after_return = False
    async for chunk in chunks:
        if after_return and chunk.startswith(b"\n"):
            chunk = chunk[1:]
        after_return = chunk.endswith(b"\r")
        unfinished.append(chunk)
        if b"\n" not in chunk and b"\r" not in chunk:
            continue
        text = b"".join(unfinished)
        lines = text.splitlines()
        unfinished = [] if text.endswith((b"\n", b"\r")) else [lines.pop()]
        for line in lines:
            name, _, value = line.partition(b":")
            if name == b"data":
                data.append(value.removeprefix(b" "))
            if line:
                continue
            seen += 1
            if seen > MAX_EVENTS:
                raise OutsideError(Fault.TOO_LARGE)
            if any(data):
                yield b"\n".join(data)
            data = []


def _typed[T](value: Any, kind: type[T]) -> T:
    """``value`` when the server sent the ``kind`` the protocol asks for."""
    if type(value) is not kind:
        raise OutsideError(Fault.UNREADABLE)
    return value


def _optional[T](value: Any, default: T) -> T:
    return default if value is None else _typed(value, type(default))


def _title(info: Any) -> str:
    said = [info.get("title"), info.get("name")] if isinstance(info, dict) else []
    return next((text for text in said if isinstance(text, str) and text), "")


def _tool(item: Any) -> OutsideTool:
    item = _typed(item, dict)
    return OutsideTool(
        name=_typed(item.get("name") or None, str),
        title=_optional(item.get("title"), ""),
        description=_optional(item.get("description"), ""),
        input_schema=_typed(item.get("inputSchema"), dict),
        annotations=_optional(item.get("annotations"), {}),
    )


def _header_paths(schema: dict[str, Any]) -> dict[str, tuple[str, ...]] | None:
    """The arguments the server wants repeated in a header, by header; None when a mark breaks
    a rule of the protocol, which makes the tool one that can't be called."""
    paths: dict[str, tuple[str, ...]] = {}
    for mark, kinds, path in _marks(schema, ()):
        kinds = [k for k in (kinds if isinstance(kinds, list) else [kinds]) if k != "null"]
        if not path or not kinds or any(kind not in _HEADER_TYPES for kind in kinds):
            return None
        if not isinstance(mark, str) or not _TOKEN.fullmatch(mark):
            return None
        if mark.lower() in (name.lower() for name in paths):
            return None
        paths[mark] = path
    return paths


def _marks(
    schema: Any, path: tuple[str, ...] | None
) -> Iterator[tuple[Any, Any, tuple[str, ...] | None]]:
    """Every header mark in ``schema`` with the types beside it and the names that lead there;
    no path when something else than ``properties`` is on the way."""
    if isinstance(schema, list):
        for item in schema:
            yield from _marks(item, None)
    if not isinstance(schema, dict):
        return
    if _HEADER in schema:
        yield schema[_HEADER], schema.get("type"), path
    for word, value in schema.items():
        if word == "properties" and isinstance(value, dict):
            for name, inner in value.items():
                yield from _marks(inner, None if path is None else (*path, name))
        elif word not in _DATA_WORDS:
            yield from _marks(value, None)


def _argument_headers(
    schema: dict[str, Any], arguments: dict[str, Any]
) -> Iterator[tuple[str, str]]:
    paths = _header_paths(schema)
    if paths is None:
        raise OutsideError(Fault.NOT_SENDABLE, Sent.NEVER)
    for name, path in paths.items():
        value: Any = arguments
        for step in path:
            value = value.get(step) if isinstance(value, dict) else None
        if value is not None:
            yield f"Mcp-Param-{name}", _header_text(value)


def _header_text(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int) and abs(value) <= _LARGEST_INTEGER:
        return str(value)
    encoded = None
    if isinstance(value, str):
        if is_header_value(value) and not _ENCODED.fullmatch(value):
            return value
        try:
            encoded = base64.b64encode(value.encode()).decode()
        except UnicodeEncodeError:
            pass
    if encoded is None:
        raise OutsideError(Fault.NOT_SENDABLE, Sent.NEVER)
    return f"=?base64?{encoded}?="
