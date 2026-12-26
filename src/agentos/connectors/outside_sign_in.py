"""Signing in to a tool server a customer names: OAuth 2.1 as the Model Context Protocol uses it.

``find_sign_in`` asks the server where its sign-in is and reads that server's description of
itself; whatever breaks a rule there is refused, never worked around. The rest is one request
each: ``register``, ``exchange``, ``refresh`` and ``revoke``. All HTTP goes through
``outside_http``, so every address a server names is held to the same rules as the one the admin
typed. A code and a refresh token go only to the token address found here, once, and are never
sent again by themselves: both work once.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any
from urllib.parse import quote_plus, urlencode

from agentos.connectors.outside_http import (
    Address,
    Fault,
    Head,
    OutsideError,
    OutsideHttp,
    Request,
    read_json,
    whole,
)

CLIENT_NAME = "Agent console"
SECRET_METHODS = ("client_secret_basic", "client_secret_post")
MAX_SECRET = 16_384
MAX_LIFETIME = 10 * 365 * 86_400
_VISIBLE = re.compile(r"[!-~]+")
_SCOPE = re.compile(r"[!#-\[\]-~]+( [!#-\[\]-~]+)*")
_PARAMETER = re.compile(
    r"""(?<![A-Za-z0-9_-])([A-Za-z0-9_-]+)\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^\s,"]+))""",
    re.ASCII | re.DOTALL,
)
# A document that is missing, or a page where the document should be, says "not here".
_NOT_HERE = (Fault.REFUSED, Fault.UNAUTHORIZED, Fault.UNREADABLE, Fault.REDIRECTED)


class Unusable(StrEnum):
    ONLY_A_KEY = "only_a_key"  # it wants a sign-in and names no place for one
    NOT_SUPPORTED = "not_supported"  # its sign-in breaks a rule or lacks what we need


class SignInError(Exception):
    """The sign-in can't be used, whoever tries again. Never quotes the server."""

    def __init__(self, reason: Unusable):
        super().__init__(reason.value)
        self.reason = reason


@dataclass(frozen=True)
class SignInServer:
    """Where a system's admin signs in, as checked. ``resource`` is what the sign-in is for."""

    issuer: str
    resource: str = field(repr=False)
    authorize: Address
    token: Address
    register: Address | None
    revoke: Address | None
    scope: str | None
    names_itself: bool  # it says ``iss`` when the browser comes back, so a missing one is wrong
    takes_document: bool  # it reads a client's description from the client's own address
    methods: tuple[str, ...] | None  # how a client may prove itself; None when it doesn't say


@dataclass(frozen=True)
class Client:
    client_id: str
    secret: str | None = field(default=None, repr=False)
    method: str = "none"


@dataclass(frozen=True)
class Tokens:
    access: str = field(repr=False)
    refresh: str | None = field(repr=False)
    lifetime: int | None  # seconds; None when the server doesn't say


def challenge_words(challenge: str | None) -> dict[str, str]:
    """The parameters of a ``WWW-Authenticate``; the first of a name counts."""
    found: dict[str, str] = {}
    for name, quoted, plain in _PARAMETER.findall(challenge or ""):
        found.setdefault(name.lower(), re.sub(r"\\(.)", r"\1", quoted) or plain)
    return found


async def find_sign_in(
    http: OutsideHttp, address: Address, challenge: str | None, *, until: float
) -> SignInServer:
    """The sign-in of the server at ``address``, which answered 401 with ``challenge``."""
    said = challenge_words(challenge)
    named = said.get("resource_metadata")
    path = "" if address.target == "/" else address.target
    places = [f"https://{address.host}/.well-known/oauth-protected-resource{path}"]
    if path:
        places.append(f"https://{address.host}/.well-known/oauth-protected-resource")
    resource = await _first(http, [named] if named else places, until)
    if resource is None:
        raise SignInError(Unusable.NOT_SUPPORTED if named else Unusable.ONLY_A_KEY)
    servers = resource.get("authorization_servers")
    if not isinstance(servers, list) or not servers:
        raise SignInError(Unusable.ONLY_A_KEY)
    # Many systems describe a whole host or a path above their address, and the protocol's own
    # clients accept that. The token still goes to this one address only.
    if not _covers(resource.get("resource"), address.url):
        raise SignInError(Unusable.NOT_SUPPORTED)

    issuer = _address(servers[0])
    if "?" in issuer.target:
        raise SignInError(Unusable.NOT_SUPPORTED)
    root, path = f"https://{issuer.host}", issuer.target.rstrip("/")
    places = [
        f"{root}/.well-known/oauth-authorization-server{path}",
        f"{root}/.well-known/openid-configuration{path}",
    ]
    if path:
        places.append(f"{root}{path}/.well-known/openid-configuration")
    server = await _first(http, places, until)
    if server is None or not _same(server.get("issuer"), issuer.url):
        raise SignInError(Unusable.NOT_SUPPORTED)
    if "S256" not in (_texts(server.get("code_challenge_methods_supported")) or ()):
        raise SignInError(Unusable.NOT_SUPPORTED)
    methods = _texts(server.get("token_endpoint_auth_methods_supported"))
    takes_document = server.get("client_id_metadata_document_supported") is True
    return SignInServer(
        issuer=server["issuer"],
        resource=resource["resource"],
        authorize=_address(server.get("authorization_endpoint")),
        token=_address(server.get("token_endpoint")),
        register=_optional_address(server.get("registration_endpoint")),
        revoke=_optional_address(server.get("revocation_endpoint")),
        scope=_scope(said.get("scope"), resource, server),
        names_itself=server.get("authorization_response_iss_parameter_supported") is True,
        takes_document=takes_document and (methods is None or "none" in methods),
        methods=methods,
    )


def client_document(document: str, callback: str) -> dict[str, Any]:
    """What a sign-in server reads about us at ``document``, which is also our client ID."""
    return {"client_id": document, **_described(callback, "none")}


def _described(callback: str, method: str) -> dict[str, Any]:
    return {
        "client_name": CLIENT_NAME,
        "redirect_uris": [callback],
        "grant_types": ["authorization_code", "refresh_token"],
        "response_types": ["code"],
        "token_endpoint_auth_method": method,
        "application_type": "web",
    }


async def register(
    http: OutsideHttp, server: SignInServer, callback: str, *, until: float
) -> Client:
    """Become a client of a server that doesn't read our document. An answer that is lost
    leaves a client behind that nothing uses."""
    wanted = ("none", *SECRET_METHODS)
    method = next((m for m in wanted if server.methods is None or m in server.methods), None)
    if server.register is None or method is None:
        raise SignInError(Unusable.NOT_SUPPORTED)
    body = json.dumps(_described(callback, method)).encode()
    headers = (("Accept", "application/json"), ("Content-Type", "application/json"))
    request = Request("POST", server.register, headers, body)
    said = await http.exchange(request, _read_registered, until=until)
    client_id, method = said.get("client_id"), said.get("token_endpoint_auth_method") or method
    secret = None if method == "none" else said.get("client_secret")
    if not _is_visible(client_id) or method not in wanted:
        raise SignInError(Unusable.NOT_SUPPORTED)
    if method != "none" and not _is_visible(secret):
        raise SignInError(Unusable.NOT_SUPPORTED)
    return Client(client_id, secret, method)


def authorization_url(
    server: SignInServer, client: Client, callback: str, state: str, verifier: str
) -> str:
    digest = hashlib.sha256(verifier.encode()).digest()
    query = {
        "response_type": "code",
        "client_id": client.client_id,
        "redirect_uri": callback,
        "state": state,
        "code_challenge": base64.urlsafe_b64encode(digest).rstrip(b"=").decode(),
        "code_challenge_method": "S256",
        "resource": server.resource,
    }
    if server.scope is not None:
        query["scope"] = server.scope
        if "offline_access" in server.scope.split():
            query["prompt"] = "consent"  # else a server may leave the refresh token out
    url = server.authorize.url
    return f"{url}{'&' if '?' in url else '?'}{urlencode(query)}"


async def exchange(
    http: OutsideHttp,
    server: SignInServer,
    client: Client,
    callback: str,
    code: str,
    verifier: str,
    *,
    until: float,
) -> Tokens:
    grant = {
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": callback,
        "code_verifier": verifier,
        "resource": server.resource,
    }
    return await http.exchange(_form(server.token, client, grant), _read_tokens, until=until)


async def refresh(
    http: OutsideHttp,
    token: Address,
    client: Client,
    refresh_token: str,
    resource: str,
    *,
    until: float,
) -> Tokens:
    """New tokens. ``refresh`` is None when the old refresh token stays the one to use."""
    grant = {"grant_type": "refresh_token", "refresh_token": refresh_token, "resource": resource}
    return await http.exchange(_form(token, client, grant), _read_tokens, until=until)


async def revoke(
    http: OutsideHttp, revoke_at: Address, client: Client, tokens: Tokens, *, until: float
) -> None:
    """End a sign-in at its server. Ending the refresh token ends what came from it too."""
    kind = "access_token" if tokens.refresh is None else "refresh_token"
    form = {"token": tokens.refresh or tokens.access, "token_type_hint": kind}
    await http.exchange(_form(revoke_at, client, form), _read_done, until=until)


def _form(address: Address, client: Client, form: dict[str, str]) -> Request:
    headers = [
        ("Accept", "application/json"),
        ("Content-Type", "application/x-www-form-urlencoded"),
    ]
    if client.method == "client_secret_basic":
        pair = f"{quote_plus(client.client_id)}:{quote_plus(client.secret or '')}"
        headers.append(("Authorization", f"Basic {base64.b64encode(pair.encode()).decode()}"))
    else:
        form = {**form, "client_id": client.client_id}
        if client.method == "client_secret_post":
            form["client_secret"] = client.secret or ""
    return Request("POST", address, tuple(headers), urlencode(form).encode())


def _failure(head: Head) -> OutsideError:
    if head.status in (408, 425, 429):
        return OutsideError(Fault.RATE_LIMITED, status=head.status)
    fault = Fault.REFUSED if 400 <= head.status < 500 else Fault.SERVER_ERROR
    return OutsideError(fault, status=head.status)


async def _read_document(head: Head, chunks: AsyncIterator[bytes]) -> dict[str, Any]:
    if head.status != 200:
        raise _failure(head)
    return await _object(chunks)


async def _read_registered(head: Head, chunks: AsyncIterator[bytes]) -> dict[str, Any]:
    if head.status not in (200, 201):
        raise _failure(head)
    return await _object(chunks)


async def _read_tokens(head: Head, chunks: AsyncIterator[bytes]) -> Tokens:
    if head.status != 200:
        raise _failure(head)
    said = await _object(chunks)
    access, again = said.get("access_token"), said.get("refresh_token")
    kind, lifetime = said.get("token_type"), said.get("expires_in")
    is_bearer = isinstance(kind, str) and kind.lower() == "bearer"
    if not is_bearer or not _is_visible(access) or not (again is None or _is_visible(again)):
        raise OutsideError(Fault.UNREADABLE)
    if type(lifetime) is not int or lifetime < 0:
        lifetime = None
    return Tokens(access, again, None if lifetime is None else min(lifetime, MAX_LIFETIME))


async def _read_done(head: Head, _: AsyncIterator[bytes]) -> None:
    if head.status not in (200, 204):
        raise _failure(head)


async def _object(chunks: AsyncIterator[bytes]) -> dict[str, Any]:
    said = read_json(await whole(chunks))
    if not isinstance(said, dict):
        raise OutsideError(Fault.UNREADABLE)
    return said


async def _first(http: OutsideHttp, places: list[str], until: float) -> dict[str, Any] | None:
    """The first of these documents the server has; None when it has none."""
    for place in places:
        request = Request("GET", _address(place), (("Accept", "application/json"),))
        try:
            return await http.exchange(request, _read_document, until=until)
        except OutsideError as err:
            if err.fault not in _NOT_HERE:
                raise
    return None


def _address(text: Any) -> Address:
    if isinstance(text, str):
        try:
            return Address.parse(text)
        except OutsideError:
            pass
    raise SignInError(Unusable.NOT_SUPPORTED)


def _optional_address(text: Any) -> Address | None:
    return None if text is None else _address(text)


def _same(text: Any, url: str) -> bool:
    """Whether ``text`` is this very address. Only the lone slash of a host may differ."""
    return isinstance(text, str) and (text == url or f"{text}/" == url == f"{_root(url)}/")


def _covers(text: Any, url: str) -> bool:
    """Whether ``text`` is this address, or one above it on the same host."""
    if _same(text, url):
        return True
    try:
        above = _address(text)
    except SignInError:
        return False
    path = url.partition("?")[0]
    return "?" not in above.target and path.startswith(f"{above.url.rstrip('/')}/")


def _root(url: str) -> str:
    return "/".join(url.split("/")[:3])


def _texts(value: Any) -> tuple[str, ...] | None:
    if not isinstance(value, list):
        return None
    return tuple(item for item in value if isinstance(item, str))


def _scope(challenged: str | None, resource: dict[str, Any], server: dict[str, Any]) -> str | None:
    """What the server says a caller needs, and nothing more but staying signed in."""
    wanted = challenged or " ".join(_texts(resource.get("scopes_supported")) or ())
    if not wanted or not _SCOPE.fullmatch(wanted):
        return None
    offered = _texts(server.get("scopes_supported")) or ()
    if "offline_access" in offered and "offline_access" not in wanted.split():
        wanted += " offline_access"
    return wanted


def _is_visible(value: Any) -> bool:
    return isinstance(value, str) and len(value) <= MAX_SECRET and bool(_VISIBLE.fullmatch(value))
