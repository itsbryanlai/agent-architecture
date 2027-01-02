"""A tool server on this Mac, for tests of the client for outside systems: real sockets, real
TLS, and the protocol's rules written from the specification. It answers as a server of the
versions it is given would, or, for a method in ``instead``, as badly as a test wants."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import datetime
import functools
import json
import ssl
import tempfile
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Self

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from agentos.connectors.outside_http import OutsideHttp

HOST = "tools.example.com"
# Where one signs in for it (``sign_in_site``). The same process answers for both.
SIGN_IN_HOST = "sign-in.example.org"
URL = f"https://{HOST}/mcp"
MODERN = "2026-07-28"
SESSION = "session-7f3a"


@functools.cache
def _certificate() -> tuple[bytes, bytes]:
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, HOST)])
    start = datetime.datetime(2020, 1, 1)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(start)
        .not_valid_after(start + datetime.timedelta(days=36500))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName(h) for h in (HOST, SIGN_IN_HOST)]), False
        )
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    return certificate.public_bytes(serialization.Encoding.PEM), key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )


def _server_tls() -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "server.pem"
        path.write_bytes(b"".join(_certificate()))
        context.load_cert_chain(path)
    return context


def trusting_tls() -> ssl.SSLContext:
    """What a client uses that knows the server's certificate and checks it."""
    return ssl.create_default_context(cadata=_certificate()[0].decode())


class LoopClock:
    """The event loop's clock, moved by hand, so that no test waits for a deadline."""

    def __init__(self) -> None:
        self.ahead = 0.0

    def advance(self, seconds: float) -> None:
        self.ahead += seconds


@contextlib.contextmanager
def loop_clock() -> Iterator[LoopClock]:
    loop, clock = asyncio.get_running_loop(), LoopClock()
    real = loop.time
    loop.time = lambda: real() + clock.ahead
    try:
        yield clock
    finally:
        del loop.time


@dataclass
class Seen:
    """One request, as the server got it."""

    headers: dict[str, str]
    message: dict
    target: str

    @property
    def method(self) -> str:
        return self.message["method"]


Answer = Callable[[asyncio.StreamWriter], Awaitable[None]]


def reply(status: int, headers: dict[str, str] | None = None, body: bytes = b"") -> Answer:
    async def answer(writer: asyncio.StreamWriter) -> None:
        lines = {"content-length": str(len(body)), **(headers or {})}
        head = "".join(f"{name}: {value}\r\n" for name, value in lines.items())
        writer.write(f"HTTP/1.1 {status} X\r\n{head}\r\n".encode("latin-1") + body)

    return answer


def raw(data: bytes) -> Answer:
    async def answer(writer: asyncio.StreamWriter) -> None:
        writer.write(data)

    return answer


def json_reply(body: bytes, status: int = 200, **headers: str) -> Answer:
    named = {name.replace("_", "-"): value for name, value in headers.items()}
    return reply(status, {"content-type": "application/json", **named}, body)


def stream_reply(body: bytes) -> Answer:
    """An event stream that ends with the connection."""
    return raw(b"HTTP/1.1 200 X\r\ncontent-type: text/event-stream\r\n\r\n" + body)


def endless(start: bytes, more: bytes) -> Answer:
    """Sends for as long as the client listens."""

    async def answer(writer: asyncio.StreamWriter) -> None:
        writer.write(start)
        while True:
            writer.write(more)
            await writer.drain()

    return answer


def cut_off() -> Answer:
    return json_reply(b'{"jsonrpc": "2.0", "id"', content_length="5000")


def silent(clock: LoopClock) -> Answer:
    """Never answers, while a minute goes by."""

    async def answer(_: asyncio.StreamWriter) -> None:
        clock.advance(60)
        await asyncio.Event().wait()

    return answer


@dataclass
class McpServer:
    """``seen`` holds every request, ``carried_out`` every call the server really made.
    ``loses_answers``: it carries a call out and the connection breaks before the answer."""

    tools: list[dict] = field(default_factory=list)
    versions: tuple[str, ...] = (MODERN,)
    title: str = ""
    page_size: int = 200
    streams: bool = False
    loses_answers: bool = False
    result: dict = field(default_factory=lambda: {"content": [{"type": "text", "text": "done"}]})
    instead: dict[str, Answer] = field(default_factory=dict)
    seen: list[Seen] = field(default_factory=list)
    carried_out: list[tuple[str, dict]] = field(default_factory=list)
    lookups: list[str] = field(default_factory=list)
    port: int = 0
    _ready: bool = False

    async def __aenter__(self) -> Self:
        self._tasks: set[asyncio.Task] = set()
        self._server = await asyncio.start_server(
            self._connected, "127.0.0.1", 0, ssl=_server_tls()
        )
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_: object) -> None:
        self._server.close()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def http(self) -> OutsideHttp:
        """The real client's transport, led here by the lookup and allowed to connect."""

        async def resolve(host: str, _: int) -> list[tuple[str, int]]:
            self.lookups.append(host)
            return [("127.0.0.1", self.port)]

        return OutsideHttp(resolve, lambda ip: ip == "127.0.0.1", trusting_tls())

    def usual_answer(self) -> Answer:
        """For an ``instead``: what this server says to the request it just got."""
        answer = self._answer(self.seen[-1])
        assert answer is not None
        return answer

    def methods(self) -> list[str]:
        return [seen.method for seen in self.seen]

    async def _connected(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        self._tasks.add(task)
        try:
            await self._serve(reader, writer)
        except (OSError, asyncio.IncompleteReadError, asyncio.CancelledError):
            pass
        finally:
            self._tasks.discard(task)
            writer.close()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        first, *lines = (await reader.readuntil(b"\r\n\r\n")).decode().split("\r\n")
        pairs = (line.split(": ", 1) for line in lines if line)
        headers = {name.lower(): value for name, value in pairs}
        body = await reader.readexactly(int(headers.get("content-length", 0)))
        method, target, _ = first.split(" ")
        if (elsewhere := await self._elsewhere(method, target, headers, body)) is not None:
            await elsewhere(writer)
            await writer.drain()
            return
        seen = Seen(headers, json.loads(body), target)
        self.seen.append(seen)
        answer = self.instead.get(seen.method) or self._answer(seen)
        if answer is not None:
            await answer(writer)
            await writer.drain()

    async def _elsewhere(
        self, method: str, target: str, headers: dict[str, str], body: bytes
    ) -> Answer | None:
        """The answer to a request that is not one of the protocol's, for ``sign_in_site``."""
        return reply(404) if method == "GET" else None

    def _answer(self, seen: Seen) -> Answer | None:
        old = [version for version in self.versions if version != MODERN]
        if seen.method == "initialize" and old:
            self._ready = False
            asked = seen.message["params"]["protocolVersion"]
            version = asked if asked in old else old[0]
            named = {"serverInfo": {"name": self.title, "version": "1"}} if self.title else {}
            result = {"protocolVersion": version, "capabilities": {"tools": {}}, **named}
            return self._result(seen, result, {"mcp-session-id": SESSION})
        if seen.headers.get("mcp-session-id") == SESSION and old:
            if seen.headers.get("mcp-protocol-version") not in old:
                return reply(400)
            if seen.method == "notifications/initialized":
                self._ready = True
                return reply(202)
            return self._work(seen) if self._ready else self._error(seen, -32602)
        if MODERN not in self.versions:
            return reply(400, {}, b"Bad Request: Missing session ID")
        problem = self._modern_problem(seen)
        return self._error(seen, problem) if problem else self._work(seen)

    def _modern_problem(self, seen: Seen) -> int:
        params = seen.message["params"]
        meta = params.get("_meta", {})
        version = meta.get("io.modelcontextprotocol/protocolVersion")
        if meta.get("io.modelcontextprotocol/clientCapabilities") != {}:
            return -32602
        expected = {"mcp-protocol-version": version, "mcp-method": seen.method}
        if seen.method == "tools/call":
            expected["mcp-name"] = params["name"]
        got = {name: _decoded(seen.headers.get(name, "")) for name in expected}
        return 0 if got == expected else -32020

    def _work(self, seen: Seen) -> Answer | None:
        params = seen.message["params"]
        if seen.method == "server/discover":
            info = {"io.modelcontextprotocol/serverInfo": {"name": "n", "title": self.title}}
            named = {"_meta": info} if self.title else {}
            return self._result(seen, {"supportedVersions": list(self.versions), **named})
        if seen.method == "tools/list":
            start = int(params.get("cursor", 0))
            end = start + self.page_size
            more = {"nextCursor": str(end)} if end < len(self.tools) else {}
            return self._result(seen, {"tools": self.tools[start:end], **more})
        if seen.method == "tools/call":
            self.carried_out.append((params["name"], params["arguments"]))
            return None if self.loses_answers else self._result(seen, self.result)
        return self._error(seen, -32601, 404)

    def _error(self, seen: Seen, code: int, status: int = 400) -> Answer:
        error = {"code": code, "message": f"refused: {json.dumps(seen.message)}"}
        message = {"jsonrpc": "2.0", "id": seen.message["id"], "error": error}
        return json_reply(json.dumps(message).encode(), status)

    def _result(self, seen: Seen, result: dict, headers: dict | None = None) -> Answer:
        message = {"jsonrpc": "2.0", "id": seen.message["id"], "result": result}
        body = json.dumps(message).encode()
        if not self.streams:
            return reply(200, {"content-type": "application/json", **(headers or {})}, body)
        # A comment, a note without an answer, and an answer over two lines of data.
        note = b'{"jsonrpc":"2.0","method":"notifications/progress","params":{}}'
        half = body.index(b" ") + 1
        lines = b"data: " + body[:half] + b"\r\ndata: " + body[half:]
        events = b": hello\r\n\r\nid: 1\r\ndata:\r\n\r\ndata: " + note + b"\r\n\r\n" + lines
        return reply(
            200,
            {"content-type": "text/event-stream; charset=utf-8", **(headers or {})},
            events + b"\r\n\r\n",
        )


def _decoded(value: str) -> str:
    if value.startswith("=?base64?") and value.endswith("?="):
        return base64.b64decode(value[9:-2]).decode()
    return value


def tool(name: str = "add_note", **properties: dict) -> dict:
    return {
        "name": name,
        "description": f"What {name} does",
        "inputSchema": {"type": "object", "properties": properties},
    }
