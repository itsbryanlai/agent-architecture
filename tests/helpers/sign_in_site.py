"""A customer's system that asks for a sign-in, and the server one signs in at, on this Mac.

Written from the specifications (OAuth 2.1, RFC 7009, 7591, 8414, 8707, 9207 and 9728), not from
the client: it refuses what they say is refused. A code and a refresh token work once.
``loses`` names the paths that carry a request out and then break the connection, ``fails``
those that carry nothing out and say so."""

from __future__ import annotations

import base64
import hashlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from urllib.parse import parse_qs, parse_qsl, urlsplit

from tests.helpers.mcp_server import (
    HOST,
    SIGN_IN_HOST,
    URL,
    Answer,
    McpServer,
    json_reply,
    raw,
    reply,
)

ISSUER = f"https://{SIGN_IN_HOST}"
RESOURCE_DOCUMENT = f"https://{HOST}/.well-known/oauth-protected-resource/mcp"
SERVER_DOCUMENT = f"{ISSUER}/.well-known/oauth-authorization-server"
OUR_DOCUMENT = "https://console.example.com/auth/systems/client.json"


def _json(value: dict, status: int = 200) -> Answer:
    return json_reply(json.dumps(value).encode(), status)


@dataclass
class SignInSite(McpServer):
    """``resource`` and ``server`` are the two descriptions; None for one it doesn't have."""

    challenge: str | None = f'Bearer resource_metadata="{RESOURCE_DOCUMENT}", scope="tools:use"'
    resource: dict | None = field(
        default_factory=lambda: {"resource": URL, "authorization_servers": [ISSUER]}
    )
    server: dict | None = field(
        default_factory=lambda: {
            "issuer": ISSUER,
            "authorization_endpoint": f"{ISSUER}/authorize",
            "token_endpoint": f"{ISSUER}/token",
            "registration_endpoint": f"{ISSUER}/register",
            "revocation_endpoint": f"{ISSUER}/revoke",
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": ["none"],
            "client_id_metadata_document_supported": True,
            "authorization_response_iss_parameter_supported": True,
        }
    )
    # Each client that may sign in, with the addresses it is sent back to and its secret.
    clients: dict[str, dict] = field(default_factory=dict)
    gives_refresh: bool = True
    lists_openly: bool = False  # it shows anybody its tools
    loses: set[str] = field(default_factory=set)
    fails: set[str] = field(default_factory=set)
    before: dict[str, Callable[[], Awaitable[None]]] = field(default_factory=dict)
    asked: list[tuple[str, dict]] = field(default_factory=list)
    let_in: set[str] = field(default_factory=set)  # the access tokens that work now
    refreshable: dict[str, str] = field(default_factory=dict)  # a refresh token, its access token
    _codes: dict[str, dict] = field(default_factory=dict)
    _count: int = 0

    def requests(self, path: str) -> list[dict]:
        return [form for asked, form in self.asked if asked == path]

    def person_signs_in(self, url: str) -> dict[str, str]:
        """What the browser brings back after somebody signed in at ``url``."""
        parts = urlsplit(url)
        query = dict(parse_qsl(parts.query, strict_parsing=True))
        assert f"{parts.scheme}://{parts.netloc}{parts.path}" == f"{ISSUER}/authorize"
        assert query["redirect_uri"] in self.clients[query["client_id"]]["redirect_uris"]
        assert (query["response_type"], query["code_challenge_method"]) == ("code", "S256")
        assert query["resource"] == self.resource["resource"]
        code = self._new("code")
        self._codes[code] = query
        return {"code": code, "state": query["state"], "iss": ISSUER}

    def _new(self, kind: str) -> str:
        self._count += 1
        return f"{kind}-{self._count}"

    async def _elsewhere(self, method, target, headers, body) -> Answer | None:
        host, path = headers["host"], target.partition("?")[0]
        if method == "GET":
            found = {RESOURCE_DOCUMENT: self.resource, SERVER_DOCUMENT: self.server}
            if path in self.loses:
                return raw(b"")
            if path in self.fails:
                return reply(503)
            document = found.get(f"https://{host}{path}")
            return reply(404) if document is None else _json(document)
        if host == HOST:
            token = headers.get("authorization", "").removeprefix("Bearer ")
            asks = json.loads(body)["method"]
            if token in self.let_in or (self.lists_openly and asks != "tools/call"):
                return None
            said = {} if self.challenge is None else {"www-authenticate": self.challenge}
            return reply(401, said)
        form = (
            json.loads(body)
            if path == "/register"
            else {name: value for name, [value] in parse_qs(body.decode()).items()}
        )
        self.asked.append((path, form))
        if path in self.before:
            await self.before[path]()
        if path in self.fails:
            answer = reply(503)
        elif path == "/register":
            answer = self._register(form)
        elif not self._is_client(form, headers):
            answer = _json({"error": "invalid_client"}, 401)
        else:
            answer = self._revoke(form) if path == "/revoke" else self._token(form)
        return raw(b"") if path in self.loses else answer

    def _register(self, form: dict) -> Answer:
        method = form["token_endpoint_auth_method"]
        if method not in self.server["token_endpoint_auth_methods_supported"]:
            return _json({"error": "invalid_client_metadata"}, 400)
        secret = {} if method == "none" else {"client_secret": self._new("secret/+")}
        client_id = self._new("client")
        self.clients[client_id] = {**form, **secret}
        return _json({**form, "client_id": client_id, **secret}, 201)

    def _is_client(self, form: dict, headers: dict[str, str]) -> bool:
        client_id, secret = form.get("client_id"), form.get("client_secret")
        if "authorization" in headers:
            pair = base64.b64decode(headers["authorization"].removeprefix("Basic ")).decode()
            [(client_id, secret)] = parse_qsl(pair.replace(":", "=", 1))
        client = self.clients.get(client_id)
        return client is not None and client.get("client_secret") == secret

    def _token(self, form: dict) -> Answer:
        if form["resource"] != self.resource["resource"]:
            return _json({"error": "invalid_target"}, 400)
        if form["grant_type"] == "authorization_code":
            asked = self._codes.pop(form["code"], None)
            digest = hashlib.sha256(form["code_verifier"].encode()).digest()
            challenge = base64.urlsafe_b64encode(digest).decode().rstrip("=")
            good = asked is not None and asked["code_challenge"] == challenge
            good = good and asked["redirect_uri"] == form["redirect_uri"]
        else:
            old = self.refreshable.pop(form["refresh_token"], None)
            good = old is not None
            self.let_in.discard(old)
        if not good:
            return _json({"error": "invalid_grant"}, 400)
        access, again = self._new("access"), self._new("refresh")
        self.let_in.add(access)
        given = {"access_token": access, "token_type": "bearer", "expires_in": 3600}
        if self.gives_refresh:
            self.refreshable[again] = access
            given["refresh_token"] = again
        return _json(given)

    def _revoke(self, form: dict) -> Answer:
        self.let_in.discard(self.refreshable.pop(form["token"], form["token"]))
        return reply(200)
