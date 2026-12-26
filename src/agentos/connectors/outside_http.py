"""The only way to a server a customer names: one HTTPS request to a checked address.

The host is looked up once, every address it has must be public (``may_connect``), and the
connection goes to one of the addresses just checked, with the host's name in TLS. Nothing is
kept between two requests: no connection, no cookie. No proxy setting is read and no redirect
is followed. An answer is bounded in bytes on the wire and in time.

Every failure is an ``OutsideError`` with a fixed code. It says whether the request can have
reached the server, and carries no cause and no quote of what was sent or answered.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import socket
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import aclosing, suppress
from dataclasses import dataclass, field
from enum import StrEnum
from ipaddress import IPv4Address, IPv4Network, IPv6Network, ip_address
from typing import Any
from urllib.parse import urljoin, urlsplit

import httpcore

# At DEBUG httpcore writes an answer's headers, a session's ID among them, into the log.
logging.getLogger("httpcore.http11").setLevel(logging.INFO)

CONNECT_SECONDS = 10.0
MAX_ANSWER_BYTES = 2**20
MAX_ADDRESS_LENGTH = 2048
MAX_DEPTH = 64

_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
# The last label starts with a letter: every spelling of an IPv4 address ends in a number.
_HOST = re.compile(rf"(?=.{{1,253}}\Z)(?:{_LABEL}\.)+(?=[a-z]){_LABEL}")
_PRINTABLE = re.compile(r"[!-~]+")
_HEADER_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
_HEADER_VALUE = re.compile(r"(?:[!-~](?:[ -~\t]*[!-~])?)?")
_UNREADABLE_CHARACTER = re.compile("[\x00\ud800-\udfff]")

_REFUSED_IPV4 = (
    IPv4Network("192.0.0.0/24"),  # protocol assignments; Oracle's metadata is in it
    IPv4Network("192.88.99.0/24"),  # relays to 6to4
    IPv4Network("168.63.129.16/32"),  # the host agent of an Azure machine, a public address
)
_PUBLIC_IPV6 = IPv6Network("2000::/3")
_REFUSED_IPV6 = (
    IPv6Network("2001::/23"),  # protocol assignments, Teredo among them
    IPv6Network("2001:db8::/32"),  # documentation
    IPv6Network("3fff::/20"),  # documentation
    IPv6Network("2002::/16"),  # 6to4
)

# A lookup can't be interrupted. In threads of its own, a slow one holds up nothing else.
_LOOKUPS = ThreadPoolExecutor(max_workers=32, thread_name_prefix="outside-lookup")


class Fault(StrEnum):
    BAD_ADDRESS = "bad_address"
    NOT_PUBLIC = "not_public"
    NOT_SENDABLE = "not_sendable"
    UNREACHABLE = "unreachable"
    TIMEOUT = "timeout"
    BROKEN = "broken"
    REDIRECTED = "redirected"
    COMPRESSED = "compressed"
    TOO_LARGE = "too_large"
    UNREADABLE = "unreadable"
    UNAUTHORIZED = "unauthorized"
    REFUSED = "refused"
    RATE_LIMITED = "rate_limited"
    SERVER_ERROR = "server_error"
    RPC_ERROR = "rpc_error"
    INPUT_REQUIRED = "input_required"
    UNSUPPORTED_VERSION = "unsupported_version"
    TOO_MANY_TOOLS = "too_many_tools"
    TOO_MANY_CALLS = "too_many_calls"


class Sent(StrEnum):
    """What a failure says about the request."""

    NEVER = "never"  # no connection was made
    REFUSED = "refused"  # the server got it and turned it down
    MAYBE = "maybe"  # it may have been carried out


class OutsideError(Exception):
    """``moved_to`` (where a redirect points) and ``challenge`` (the server's
    ``WWW-Authenticate``) are the server's words, so the error's own text leaves them out."""

    def __init__(
        self,
        fault: Fault,
        sent: Sent = Sent.MAYBE,
        *,
        status: int | None = None,
        rpc_code: int | None = None,
        moved_to: Address | None = None,
        challenge: str | None = None,
    ):
        super().__init__(fault.value)
        self.fault = fault
        self.sent = sent
        self.status = status
        self.rpc_code = rpc_code
        self.moved_to = moved_to
        self.challenge = challenge


@dataclass(frozen=True)
class Address:
    """An https address on port 443 of a named host. Its path can hold a secret."""

    host: str
    target: str = field(repr=False)

    @classmethod
    def parse(cls, text: str) -> Address:
        parsed = None
        if len(text) <= MAX_ADDRESS_LENGTH and _PRINTABLE.fullmatch(text) and "\\" not in text:
            parsed = cls._split(text)
        if parsed is None:
            raise OutsideError(Fault.BAD_ADDRESS, Sent.NEVER)
        return parsed

    @classmethod
    def _split(cls, text: str) -> Address | None:
        try:
            parts = urlsplit(text)
            port, host = parts.port, parts.hostname or ""
        except ValueError:
            return None
        named = "@" not in parts.netloc and _HOST.fullmatch(host)
        if parts.scheme != "https" or port not in (None, 443) or not named or "#" in text:
            return None
        return cls(host, (parts.path or "/") + (f"?{parts.query}" if parts.query else ""))

    @property
    def url(self) -> str:
        return f"https://{self.host}{self.target}"


@dataclass(frozen=True)
class Request:
    """A request that is checked as it is built, before anything is sent."""

    method: str
    address: Address
    headers: tuple[tuple[str, str], ...] = field(repr=False)
    body: bytes = field(default=b"", repr=False)

    def __post_init__(self) -> None:
        for name, value in self.headers:
            if not _HEADER_NAME.fullmatch(name) or not is_header_value(value):
                raise OutsideError(Fault.NOT_SENDABLE, Sent.NEVER)


@dataclass(frozen=True)
class Head:
    """The start of an answer. Header names are in small letters."""

    status: int
    headers: dict[str, str] = field(repr=False)


Resolver = Callable[[str, int], Awaitable[Sequence[tuple[str, int]]]]


def is_header_value(text: str) -> bool:
    return bool(_HEADER_VALUE.fullmatch(text))


def may_connect(address: str) -> bool:
    """Whether an address a host name led to is a public one."""
    ip = ip_address(address)
    if ip.is_multicast or not ip.is_global:
        return False
    if isinstance(ip, IPv4Address):
        return not any(ip in network for network in _REFUSED_IPV4)
    # ISATAP: the second half is 0000:5efe or 0200:5efe, then an IPv4 address.
    is_isatap = (int(ip) >> 32) & 0xFCFFFFFF == 0x5EFE
    return ip in _PUBLIC_IPV6 and not is_isatap and not any(ip in n for n in _REFUSED_IPV6)


async def look_up(host: str, port: int) -> list[tuple[str, int]]:
    found = await asyncio.get_running_loop().run_in_executor(
        _LOOKUPS, lambda: socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    )
    return [sockaddr[:2] for *_, sockaddr in found]


def read_json(raw: bytes) -> Any:
    """The JSON in ``raw``, safe to store and to show: a NUL and half a character become
    U+FFFD. What can't be stored at all (NaN, endless numbers, deep nesting) is unreadable."""
    try:
        return _clean(json.loads(raw.decode("utf-8"), parse_constant=_no_number), MAX_DEPTH)
    except (ValueError, RecursionError):
        pass
    raise OutsideError(Fault.UNREADABLE)


def _no_number(_: str) -> None:
    raise ValueError


def _clean(value: Any, depth: int) -> Any:
    if isinstance(value, str):
        return clean_text(value)
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError
    if isinstance(value, dict | list):
        if depth == 0:
            raise ValueError
        if isinstance(value, list):
            return [_clean(item, depth - 1) for item in value]
        return {clean_text(key): _clean(item, depth - 1) for key, item in value.items()}
    return value


def clean_text(text: str) -> str:
    return _UNREADABLE_CHARACTER.sub("\ufffd", text)


async def whole(chunks: AsyncIterator[bytes]) -> bytes:
    return b"".join([chunk async for chunk in chunks])


class _Bounded(httpcore.AsyncNetworkStream):
    """A connection that ends when the server has sent too much, in whatever form."""

    def __init__(self, stream: httpcore.AsyncNetworkStream):
        self._stream = stream
        self._left = MAX_ANSWER_BYTES

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        data = await self._stream.read(max_bytes, timeout)
        self._left -= len(data)
        if self._left < 0:
            raise OutsideError(Fault.TOO_LARGE)
        return data

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        await self._stream.write(buffer, timeout)

    async def aclose(self) -> None:
        await self._stream.aclose()


class OutsideHttp:
    def __init__(
        self,
        resolve: Resolver = look_up,
        allowed: Callable[[str], bool] = may_connect,
        tls: ssl.SSLContext | None = None,
    ):
        self._resolve = resolve
        self._allowed = allowed
        self._tls = tls or httpcore.default_ssl_context()
        self._tls.set_alpn_protocols(["http/1.1"])
        self._network = httpcore.AnyIOBackend()

    async def exchange[T](
        self,
        request: Request,
        read: Callable[[Head, AsyncIterator[bytes]], Awaitable[T]],
        *,
        until: float,
    ) -> T:
        """Send ``request`` once and return what ``read`` makes of the answer, a redirect
        excepted. ``until`` is a time of the event loop's clock and covers everything."""
        sent = Sent.NEVER
        try:
            stream = await self._connect(request.address.host, until)
            sent = Sent.MAYBE
            async with asyncio.timeout_at(until):
                return await self._converse(stream, request, read)
        except OutsideError as e:
            error = e
        except TimeoutError:
            error = OutsideError(Fault.TIMEOUT, sent)
        except Exception:  # noqa: BLE001 - any other error may quote the token or the call
            error = OutsideError(Fault.BROKEN, sent)
        # Raised out here, the error doesn't drag along one that quotes the server or us.
        error.__context__ = None
        raise error from None

    async def _connect(self, host: str, until: float) -> httpcore.AsyncNetworkStream:
        loop = asyncio.get_running_loop()
        until = min(until, loop.time() + CONNECT_SECONDS)
        try:
            async with asyncio.timeout_at(until):
                found = list(dict.fromkeys(await self._resolve(host, 443)))
        except OSError as e:
            timed_out = isinstance(e, TimeoutError)
            raise OutsideError(
                Fault.TIMEOUT if timed_out else Fault.UNREACHABLE, Sent.NEVER
            ) from None
        if not all(self._allowed(ip) for ip, _ in found):
            raise OutsideError(Fault.NOT_PUBLIC, Sent.NEVER)
        for tried, (ip, port) in enumerate(found):
            share = (until - loop.time()) / (len(found) - tried)
            try:
                async with asyncio.timeout(share):
                    return await self._dial(ip, port, host)
            except (httpcore.NetworkError, httpcore.TimeoutException, OSError):
                continue
        timed_out = loop.time() >= until
        raise OutsideError(Fault.TIMEOUT if timed_out else Fault.UNREACHABLE, Sent.NEVER)

    async def _dial(self, ip: str, port: int, host: str) -> httpcore.AsyncNetworkStream:
        plain = await self._network.connect_tcp(ip, port)
        try:
            return await plain.start_tls(self._tls, server_hostname=host)
        except BaseException:
            await plain.aclose()
            raise

    async def _converse[T](
        self,
        stream: httpcore.AsyncNetworkStream,
        request: Request,
        read: Callable[[Head, AsyncIterator[bytes]], Awaitable[T]],
    ) -> T:
        address = request.address
        connection = httpcore.AsyncHTTP11Connection(
            httpcore.Origin(b"https", address.host.encode(), 443), _Bounded(stream)
        )
        headers = [
            ("Host", address.host),
            ("User-Agent", "agentos"),
            ("Accept-Encoding", "identity"),
            ("Connection", "close"),
            ("Content-Length", str(len(request.body))),
            *request.headers,
        ]
        try:
            response = await connection.handle_async_request(
                httpcore.Request(
                    request.method,
                    httpcore.URL(scheme="https", host=address.host, target=address.target),
                    headers=headers,
                    content=request.body,
                )
            )
            head = Head(
                response.status,
                {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in response.headers},
            )
            if 300 <= head.status < 400:
                raise OutsideError(
                    Fault.REDIRECTED, status=head.status, moved_to=_moved_to(address, head)
                )
            async with aclosing(_body(head, response)) as chunks:
                return await read(head, chunks)
        finally:
            # An answer that was read stands, however the connection ends.
            with suppress(Exception):
                await connection.aclose()


async def _body(head: Head, response: httpcore.Response) -> AsyncIterator[bytes]:
    if "content-encoding" in head.headers:
        raise OutsideError(Fault.COMPRESSED)
    async with aclosing(aiter(response.stream)) as chunks:
        async for chunk in chunks:
            yield chunk


def _moved_to(address: Address, head: Head) -> Address | None:
    try:
        return Address.parse(urljoin(address.url, head.headers.get("location", "")))
    except (ValueError, OutsideError):
        return None
