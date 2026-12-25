"""How a person's own AI assistant is let in: what it registers, asks for and is told.

The console is the authorization server and people sign in with Slack as always. This module
holds the rules that need no store: which callbacks are allowed, the signed values that stand in
for rows, and the metadata documents.

Registering stores nothing and fetches nothing. The client ID is what the client said about itself
(its name and callbacks), signed, so a stranger can neither fill the database nor make the
console call an address. That is also why client ID metadata documents are not supported: they
are fetched from an address the client names. The name is only ever shown, as text somebody wrote.

A callback is on the person's own computer (any port), is Claude's, or is one this deployment
names in ``AGENTOS_OWN_ASSISTANT_CALLBACKS``. A code goes nowhere else.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from urllib.parse import urlencode, urlsplit

from agentos.config import ConfigError, Settings
from agentos.own_assistant_store import CodeGrant

ENDPOINT_PATH = "/connect"
REGISTER_PATH = "/connect/register"
AUTHORIZE_PATH = "/connect/authorize"
TOKEN_PATH = "/connect/token"
RESOURCE_METADATA_PATH = "/.well-known/oauth-protected-resource"
SERVER_METADATA_PATHS = (
    "/.well-known/oauth-authorization-server",
    "/.well-known/openid-configuration",
)

CLAUDE_CALLBACK = "https://claude.ai/api/mcp/auth_callback"
REQUEST_LIFETIME = timedelta(minutes=10)
MAX_CLIENT_NAME = 80
MAX_CALLBACKS = 5
MAX_CALLBACK = 300
MAX_STATE = 1024
UNNAMED = "An assistant without a name"

# Nothing a browser and this check could read differently: no user, query, fragment or escapes.
_LOOPBACK = re.compile(
    r"(http://(?:127\.0\.0\.1|localhost|\[::1\]))(?::[0-9]{1,5})?(/[A-Za-z0-9._~/-]*)?"
)
_CALLBACK_SETTING = re.compile(r"https://[a-z0-9.-]+(?::[0-9]{1,5})?/[A-Za-z0-9._~/-]*")
_CHALLENGE = re.compile(r"[A-Za-z0-9_-]{43}")


@dataclass(frozen=True)
class OwnAssistantConfig:
    """Present only while the feature is on. ``callbacks`` are the allowed ones that are not on
    the person's own computer."""

    callbacks: tuple[str, ...] = (CLAUDE_CALLBACK,)


def own_assistant_from_settings(settings: Settings) -> OwnAssistantConfig | None:
    switch = (settings.own_assistant or "").strip()
    if switch in ("", "0"):
        return None
    if switch != "1":
        raise ConfigError(f"AGENTOS_OWN_ASSISTANT must be 1 or unset; got {switch!r}")
    more = [c.strip() for c in (settings.own_assistant_callbacks or "").split(",") if c.strip()]
    wrong = [c for c in more if len(c) > MAX_CALLBACK or not _CALLBACK_SETTING.fullmatch(c)]
    if wrong:
        raise ConfigError(
            "AGENTOS_OWN_ASSISTANT_CALLBACKS is comma-separated https:// addresses with a path "
            f"and no query; not one: {wrong[0]!r}"
        )
    return OwnAssistantConfig(tuple(dict.fromkeys((CLAUDE_CALLBACK, *more))))


class AuthError(Exception):
    """A refusal in the words of OAuth: ``code`` is one of its error codes."""

    def __init__(self, code: str, text: str):
        super().__init__(text)
        self.code = code


# --- signed values ----------------------------------------------------------------------


class Signer:
    """Signs what the console hands out instead of storing it. The key comes from a secret the
    process already has; a value signed for one purpose is worth nothing for another."""

    def __init__(self, secret: str):
        self._key = hmac.new(secret.encode(), b"agentos own assistant v1", hashlib.sha256).digest()

    def _mac(self, purpose: str, body: str) -> str:
        mac = hmac.new(self._key, f"{purpose}.{body}".encode(), hashlib.sha256).digest()
        return base64.urlsafe_b64encode(mac).decode().rstrip("=")

    def sign(self, purpose: str, value: dict[str, Any]) -> str:
        raw = json.dumps(value, separators=(",", ":"), sort_keys=True).encode()
        body = base64.urlsafe_b64encode(raw).decode().rstrip("=")
        return f"{body}.{self._mac(purpose, body)}"

    def read(self, purpose: str, signed: str) -> dict[str, Any] | None:
        body, _, mac = signed.partition(".")
        if not signed.isascii() or not hmac.compare_digest(mac, self._mac(purpose, body)):
            return None
        try:
            return json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))
        except (binascii.Error, ValueError):
            return None


# --- callbacks and registration -----------------------------------------------------------


def _loopback(uri: str) -> tuple[str, str] | None:
    """A callback on the person's own computer as host and path, whatever its port."""
    match = _LOOPBACK.fullmatch(uri)
    return None if match is None else (match.group(1), match.group(2) or "/")


def callback_allowed(config: OwnAssistantConfig, uri: Any) -> bool:
    if not isinstance(uri, str) or len(uri) > MAX_CALLBACK:
        return False
    return uri in config.callbacks or _loopback(uri) is not None


def _registered(uri: str, registered: list[str]) -> bool:
    """Exactly a registered callback, or one on the same computer at another port (RFC 8252)."""
    if uri in registered:
        return True
    here = _loopback(uri)
    return here is not None and here in [_loopback(r) for r in registered]


def register(config: OwnAssistantConfig, signer: Signer, said: Any) -> dict[str, Any]:
    """The answer to a registration (RFC 7591)."""
    if not isinstance(said, dict):
        raise AuthError("invalid_client_metadata", "the registration must be a JSON object")
    callbacks = said.get("redirect_uris")
    if not isinstance(callbacks, list) or not 0 < len(callbacks) <= MAX_CALLBACKS:
        raise AuthError(
            "invalid_redirect_uri", f"name one to {MAX_CALLBACKS} callbacks in redirect_uris"
        )
    if not all(callback_allowed(config, uri) for uri in callbacks):
        raise AuthError("invalid_redirect_uri", "this callback is not allowed here")
    if said.get("token_endpoint_auth_method", "none") != "none":
        raise AuthError("invalid_client_metadata", "token_endpoint_auth_method must be none")
    name = said.get("client_name")
    # Without what cannot be seen or stored, such as a character that turns the text around.
    shown = "".join(c if c.isprintable() else " " for c in name) if isinstance(name, str) else ""
    name = " ".join(shown.split())[:MAX_CLIENT_NAME].strip() or UNNAMED
    return {
        "client_id": signer.sign("client", {"name": name, "callbacks": callbacks}),
        "client_name": name,
        "redirect_uris": callbacks,
        "token_endpoint_auth_method": "none",
        "grant_types": ["authorization_code", "refresh_token"],
        "response_types": ["code"],
    }


def client_sha256(client_id: str) -> str:
    return hashlib.sha256(client_id.encode()).hexdigest()


# --- one request to be let in ---------------------------------------------------------------


@dataclass(frozen=True)
class AccessRequest:
    """What an assistant asks for, checked: what the consent page shows and a code is bound to."""

    client_name: str
    grant: CodeGrant
    state: str | None

    @property
    def on_this_computer(self) -> bool:
        return _loopback(self.grant.redirect_uri) is not None

    @property
    def goes_to(self) -> str:
        """The host the person is sent back to."""
        return urlsplit(self.grant.redirect_uri).hostname or ""

    def signed(self, signer: Signer, now: datetime) -> str:
        return signer.sign(
            "request",
            {
                "name": self.client_name,
                "client": self.grant.client_sha256,
                "callback": self.grant.redirect_uri,
                "challenge": self.grant.challenge,
                "state": self.state,
                "until": int((now + REQUEST_LIFETIME).timestamp()),
            },
        )

    @classmethod
    def read(cls, signer: Signer, signed: str, now: datetime) -> AccessRequest | None:
        value = signer.read("request", signed)
        if value is None or value["until"] <= now.timestamp():
            return None
        grant = CodeGrant(value["client"], value["callback"], value["challenge"])
        return cls(value["name"], grant, value["state"])


def callback_url(redirect_uri: str, issuer: str, state: str | None, **answer: str) -> str:
    """Where the person's browser goes with the answer. ``iss`` says who answered (RFC 9207)."""
    query = answer | ({} if state is None else {"state": state}) | {"iss": issuer}
    return f"{redirect_uri}?{urlencode(query)}"


class RequestRefused(AuthError):
    """A refusal the assistant is told of, at its own registered callback."""

    def __init__(self, code: str, text: str, redirect_uri: str, state: str | None):
        super().__init__(code, text)
        self.redirect_uri = redirect_uri
        self.state = state


def check_resource(resource: str | None, endpoint: str) -> None:
    """A token is only ever for this endpoint. Assistants of before RFC 8707 name none."""
    if resource is not None and resource.rstrip("/") != endpoint:
        raise AuthError("invalid_target", "tokens are given for this console's address only")


def read_access_request(
    config: OwnAssistantConfig, signer: Signer, query: Any, endpoint: str
) -> AccessRequest:
    """Check an authorization request. A plain ``AuthError`` is shown to the person: nothing
    says yet where an answer may go. ``RequestRefused`` goes back to the assistant."""
    client_id = query.get("client_id", "")
    client = signer.read("client", client_id)
    if client is None:
        raise AuthError("invalid_client", "This assistant is not known here. Connect it again.")
    callback = query.get("redirect_uri", "")
    # Asked again, since the setting may have changed since the client registered.
    if not callback_allowed(config, callback) or not _registered(callback, client["callbacks"]):
        raise AuthError("invalid_request", "This assistant may not be answered at that address.")
    state = query.get("state")
    if state is not None and len(state) > MAX_STATE:
        raise RequestRefused("invalid_request", "state is too long", callback, None)

    def refuse(code: str, text: str) -> RequestRefused:
        return RequestRefused(code, text, callback, state)

    if query.get("response_type") != "code":
        raise refuse("unsupported_response_type", "response_type must be code")
    challenge = query.get("code_challenge", "")
    if query.get("code_challenge_method") != "S256" or not _CHALLENGE.fullmatch(challenge):
        raise refuse("invalid_request", "an S256 code_challenge is required")
    try:
        check_resource(query.get("resource"), endpoint)
    except AuthError as err:
        raise refuse(err.code, str(err)) from err
    grant = CodeGrant(client_sha256(client_id), callback, challenge)
    return AccessRequest(client["name"], grant, state)


# --- metadata -----------------------------------------------------------------------------


def resource_metadata(issuer: str) -> dict[str, Any]:
    """RFC 9728: what the endpoint is and who lets people in."""
    return {
        "resource": issuer + ENDPOINT_PATH,
        "authorization_servers": [issuer],
        "bearer_methods_supported": ["header"],
        "resource_name": "Agent console",
    }


def server_metadata(issuer: str) -> dict[str, Any]:
    """RFC 8414: the console as authorization server."""
    return {
        "issuer": issuer,
        "authorization_endpoint": issuer + AUTHORIZE_PATH,
        "token_endpoint": issuer + TOKEN_PATH,
        "registration_endpoint": issuer + REGISTER_PATH,
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none"],
        "authorization_response_iss_parameter_supported": True,
        "client_id_metadata_document_supported": False,
    }
