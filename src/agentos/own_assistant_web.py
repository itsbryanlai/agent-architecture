"""The addresses a person's own AI assistant uses, and the console's pages about it.

``install_own_assistant`` adds them, and is called only while ``AGENTOS_OWN_ASSISTANT`` is on: off,
none of these routes exists.

The endpoint speaks the Model Context Protocol over one POST, answered as JSON: the 2026-07-28
version, which has no handshake and names its version in every request, and the three before it,
which begin with ``initialize``. Nothing is kept between calls, so any process can answer.
JSON-RPC is written out here: the Python SDK (``mcp``) brings an app and sessions of its own and
no way to sign people in.

Sign-in. ``/connect/authorize`` checks what the assistant asks, keeps it signed in a cookie and
goes to Slack's sign-in when there is no session. The consent page's form carries the signed
request itself, so what the person read is what the button allows. The page, its cookie, its
Origin and its CSRF token are the console's own (``web_ui.WebUI.route``). ``/connect/token`` reads no
cookie: a code or a token is all it goes by.
"""

from __future__ import annotations

import base64
import binascii
import json
import logging
from datetime import datetime
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, quote, urlencode

from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from agentos.own_assistant import INSTRUCTIONS, TOOLS, OwnAssistants, TooManyCalls
from agentos.own_assistant_auth import (
    AUTHORIZE_PATH,
    ENDPOINT_PATH,
    REGISTER_PATH,
    REQUEST_LIFETIME,
    RESOURCE_METADATA_PATH,
    SERVER_METADATA_PATHS,
    TOKEN_PATH,
    AccessRequest,
    AuthError,
    OwnAssistantConfig,
    RequestRefused,
    Signer,
    callback_url,
    check_resource,
    read_access_request,
    register,
    resource_metadata,
    server_metadata,
)
from agentos.own_assistant_store import (
    CODE,
    REFRESH,
    AssistantConnection,
    IssuedTokens,
)
from agentos.slack_signin import ASSISTANT_CONTINUE_PATH, read_session_cookie

if TYPE_CHECKING:
    from agentos.web_ui import Ctx, WebUI

log = logging.getLogger("agentos.own_assistant_web")

REQUEST_COOKIE = "agentos_assistant"
MAX_BODY = 256 * 1024
MAX_FIELDS = 20

MODERN = "2026-07-28"
LEGACY = ("2025-11-25", "2025-06-18", "2025-03-26")
_VERSION_KEY = "io.modelcontextprotocol/protocolVersion"
SERVER_INFO = {"name": "agent-console", "title": "Agent console", "version": "1"}
# How long an assistant may keep the list of tools, in milliseconds.
LIST_TTL_MS = 3_600_000

PARSE_ERROR, INVALID_REQUEST, NO_METHOD, INVALID_PARAMS = -32700, -32600, -32601, -32602
HEADER_MISMATCH, UNSUPPORTED_VERSION = -32020, -32022


class _TooLarge(Exception):
    pass


class _RpcError(Exception):
    def __init__(self, code: int, message: str, status: int = 200, data: Any = None):
        super().__init__(message)
        self.code, self.status, self.data = code, status, data


async def _body(request: Request) -> bytes:
    """The body, read no further than it may be long."""
    body = b""
    async for part in request.stream():
        body += part
        if len(body) > MAX_BODY:
            raise _TooLarge
    return body


def _is_text(message: Any) -> bool:
    """Whether all text in it can be written as UTF-8. JSON may name half a character, which
    could be neither stored nor sent back."""
    try:
        json.dumps(message, ensure_ascii=False).encode()
    except UnicodeEncodeError:
        return False
    return True


def _token_parts(value: str) -> tuple[str, str] | None:
    """The organisation a code or token names, and the whole of it; None for another shape."""
    parsed = read_session_cookie(value)
    return None if parsed is None else (parsed[0], value)


def _oauth_error(err: AuthError) -> JSONResponse:
    status = 401 if err.code == "invalid_client" else 400
    return JSONResponse({"error": err.code, "error_description": str(err)}, status_code=status)


def _header_name(value: str | None) -> str | None:
    """A header a client may have sent as ``=?base64?...?=``."""
    if value and value.startswith("=?base64?") and value.endswith("?="):
        try:
            return base64.b64decode(value[9:-2], validate=True).decode()
        except (binascii.Error, ValueError):
            return None
    return value


class OwnAssistantRoutes:
    def __init__(self, ui: WebUI, config: OwnAssistantConfig):
        self.ui = ui
        self.config = config
        self.sign_in = ui.deps.console.sign_in
        self.issuer = self.sign_in.origin
        self.endpoint = self.issuer + ENDPOINT_PATH
        self.signer = Signer(self.sign_in.client_secret)
        app = ui.app
        app.add_route(ENDPOINT_PATH, self.connect, methods=["POST"])
        for path in (RESOURCE_METADATA_PATH, RESOURCE_METADATA_PATH + ENDPOINT_PATH):
            app.add_route(path, self.about_resource, methods=["GET"])
        for path in SERVER_METADATA_PATHS:
            app.add_route(path, self.about_server, methods=["GET"])
        app.add_route(REGISTER_PATH, self.register, methods=["POST"])
        app.add_route(AUTHORIZE_PATH, self.authorize, methods=["GET"])
        app.add_route(ASSISTANT_CONTINUE_PATH, self.go_on, methods=["GET"])
        app.add_route(TOKEN_PATH, self.token, methods=["POST"])
        page = "/ui/{tenant_id}/assistant"
        ui.route("GET", page, self.page)
        ui.route("GET", page + "/allow", self.consent)
        ui.route("POST", page + "/allow", self.allow)
        ui.route("POST", page + "/disconnect", self.disconnect)

    @property
    def door(self) -> OwnAssistants:
        return self.ui.deps.assistants

    def now(self):
        return self.ui.deps.console.clock()

    # --- signing in ---------------------------------------------------------------------

    async def about_resource(self, request: Request) -> Response:
        return JSONResponse(resource_metadata(self.issuer))

    async def about_server(self, request: Request) -> Response:
        return JSONResponse(server_metadata(self.issuer))

    async def register(self, request: Request) -> Response:
        try:
            said = json.loads(await _body(request))
            return JSONResponse(register(self.config, self.signer, said), status_code=201)
        except _TooLarge:
            return JSONResponse({"error": "invalid_client_metadata"}, status_code=413)
        except (ValueError, RecursionError):
            return JSONResponse({"error": "invalid_client_metadata"}, status_code=400)
        except AuthError as err:
            return _oauth_error(err)

    async def authorize(self, request: Request) -> Response:
        """Check what the assistant asks and remember it over the sign-in."""
        from agentos.web_ui import _cookie_options, _message, _redirect

        try:
            asked = read_access_request(
                self.config, self.signer, request.query_params, self.endpoint
            )
        except RequestRefused as err:
            answer = {"error": err.code, "error_description": str(err)}
            return _redirect(callback_url(err.redirect_uri, self.issuer, err.state, **answer))
        except AuthError as err:
            return _message("Not connected", str(err), 400)
        response = _redirect(ASSISTANT_CONTINUE_PATH)
        response.set_cookie(
            REQUEST_COOKIE,
            asked.signed(self.signer, self.now()),
            max_age=int(REQUEST_LIFETIME.total_seconds()),
            path="/",
            **_cookie_options(self.sign_in.secure_cookies),
        )
        return response

    async def go_on(self, request: Request) -> Response:
        """To the consent page of the signed-in person's organisation, or to sign in first."""
        from agentos.web_ui import _redirect

        session = await self.ui.session_of(request)
        if session is None:
            return _redirect(f"/login?{urlencode({'next': ASSISTANT_CONTINUE_PATH})}")
        return _redirect(f"/ui/{quote(session.tenant_id, safe='')}/assistant/allow")

    def _expired(self, ctx: Ctx) -> Response:
        from agentos.web_ui import _message

        text = "This request has ended. Go back to your assistant and connect it again."
        return _message("Connect again", text, 409, ctx)

    async def consent(self, request: Request, ctx: Ctx) -> Response:
        from agentos.web_ui import _page

        signed = request.cookies.get(REQUEST_COOKIE, "")
        asked = AccessRequest.read(self.signer, signed, self.now())
        if asked is None:
            return self._expired(ctx)
        config = await self.ui.deps.tenants.get(ctx.tenant_id)
        return _page(
            "assistant_allow.html",
            ctx=ctx,
            base=self.ui.base(ctx),
            asked=asked,
            signed=signed,
            workspace=config.slack_team_id,
        )

    async def allow(self, request: Request, ctx: Ctx) -> Response:
        from agentos.web_ui import _forward

        asked = AccessRequest.read(self.signer, ctx.get("request"), self.now())
        if asked is None:
            return self._expired(ctx)
        code = await self.door.allow(ctx.tenant_id, ctx.user_id, asked, self.now())
        url = callback_url(asked.grant.redirect_uri, self.issuer, asked.state, code=code)
        response = _forward(url, "your assistant")
        response.delete_cookie(REQUEST_COOKIE, path="/")
        return response

    async def token(self, request: Request) -> Response:
        try:
            fields = parse_qs((await _body(request)).decode(), max_num_fields=MAX_FIELDS)
            now = self.now()
            issued = await self._trade({name: values[0] for name, values in fields.items()}, now)
        except _TooLarge:
            return JSONResponse({"error": "invalid_request"}, status_code=413)
        except ValueError:
            return JSONResponse({"error": "invalid_request"}, status_code=400)
        except AuthError as err:
            return _oauth_error(err)
        return JSONResponse(
            {
                "access_token": issued.access,
                "token_type": "Bearer",
                "expires_in": int((issued.access_until - now).total_seconds()),
                "refresh_token": issued.refresh,
            }
        )

    async def _trade(self, form: dict[str, str], now: datetime) -> IssuedTokens:
        kinds = {"authorization_code": (CODE, "code"), "refresh_token": (REFRESH, "refresh_token")}
        if form.get("grant_type") not in kinds:
            raise AuthError("unsupported_grant_type", "use authorization_code or refresh_token")
        kind, name = kinds[form["grant_type"]]
        client_id = form.get("client_id", "")
        if self.signer.read("client", client_id) is None:
            raise AuthError("invalid_client", "this client is not known here; register again")
        check_resource(form.get("resource"), self.endpoint)
        parts = _token_parts(form.get(name, ""))
        if parts is None:
            raise AuthError("invalid_grant", "This sign-in is over. Connect again.")
        return await self.door.trade(
            *(parts[0], kind, parts[1], client_id, now),
            redirect_uri=form.get("redirect_uri", ""),
            verifier=form.get("code_verifier", ""),
        )

    # --- the console's pages --------------------------------------------------------------

    async def page(self, request: Request, ctx: Ctx) -> Response:
        from agentos.web_ui import _page

        return _page(
            "assistant.html",
            ctx=ctx,
            base=self.ui.base(ctx),
            notice=self.ui.notice(request),
            address=self.endpoint,
            connections=await self.door.store.of_person(ctx.tenant_id, ctx.user_id, ctx.now),
        )

    async def disconnect(self, request: Request, ctx: Ctx) -> Response:
        await self.door.disconnect(ctx.tenant_id, ctx.user_id, ctx.get("connection"))
        # One that was gone already is as the person wants it.
        return self.ui.done(ctx, "/assistant", "assistant-disconnected")

    # --- the endpoint -----------------------------------------------------------------------

    def _challenge(self, had_token: bool) -> Response:
        where = f"{self.issuer}{RESOURCE_METADATA_PATH}{ENDPOINT_PATH}"
        error = 'error="invalid_token", ' if had_token else ""
        return JSONResponse(
            {"error": "sign in required"},
            status_code=401,
            headers={"WWW-Authenticate": f'Bearer {error}resource_metadata="{where}"'},
        )

    async def connect(self, request: Request) -> Response:
        """One message of the protocol, from whomever the token was given to."""
        scheme, _, given = request.headers.get("authorization", "").partition(" ")
        parts = _token_parts(given.strip()) if scheme.lower() == "bearer" else None
        who = None if parts is None else await self.door.caller(*parts, self.now())
        if who is None:
            return self._challenge(bool(given))
        message_id = None
        try:
            await self.door.count(who, self.now())
            message = json.loads(await _body(request))
            if not _is_text(message):
                raise _RpcError(INVALID_REQUEST, "the message holds text that is not Unicode", 400)
            if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
                raise _RpcError(INVALID_REQUEST, "send one JSON-RPC 2.0 message", 400)
            method, params = message.get("method"), message.get("params", {})
            if "id" not in message or method is None:
                return Response(status_code=202)  # a notification, or an answer to nothing
            if not isinstance(message["id"], str | int) or isinstance(message["id"], bool):
                raise _RpcError(INVALID_REQUEST, "the id must be a text or a number", 400)
            message_id = message["id"]
            if not isinstance(method, str) or not isinstance(params, dict):
                raise _RpcError(INVALID_REQUEST, "method or params have the wrong type", 400)
            modern = self._speaks_modern(request, method, params)
            result = await self._answer(who, method, params, modern)
            return JSONResponse({"jsonrpc": "2.0", "id": message_id, "result": result})
        except TooManyCalls:
            text = "too many calls; wait a minute"
            return JSONResponse({"error": text}, status_code=429, headers={"Retry-After": "60"})
        except _TooLarge:
            return JSONResponse({"error": "too large"}, status_code=413)
        except (ValueError, RecursionError):
            err = _RpcError(PARSE_ERROR, "the message is not JSON", 400)
        except _RpcError as refused:
            err = refused
        body: dict[str, Any] = {"code": err.code, "message": str(err)}
        if err.data is not None:
            body["data"] = err.data
        return JSONResponse(
            {"jsonrpc": "2.0", "id": message_id, "error": body}, status_code=err.status
        )

    @staticmethod
    def _speaks_modern(request: Request, method: str, params: dict) -> bool:
        """Whether this request is of the version without a handshake, its headers checked."""
        header = request.headers.get("mcp-protocol-version")
        meta = params.get("_meta")
        said = meta.get(_VERSION_KEY) if isinstance(meta, dict) else None
        if method == "initialize" or (said is None and (header is None or header in LEGACY)):
            return False
        if said is not None and header != said:
            raise _RpcError(HEADER_MISMATCH, "MCP-Protocol-Version does not match _meta", 400)
        if (said or header) != MODERN:
            supported = {"supported": [MODERN, *LEGACY], "requested": said or header}
            raise _RpcError(UNSUPPORTED_VERSION, "unsupported protocol version", 400, supported)
        if said is None:
            raise _RpcError(HEADER_MISMATCH, f"_meta must hold {_VERSION_KEY}", 400)
        if request.headers.get("mcp-method") != method:
            raise _RpcError(HEADER_MISMATCH, "Mcp-Method does not match the method", 400)
        named = _header_name(request.headers.get("mcp-name"))
        if method == "tools/call" and named != params.get("name"):
            raise _RpcError(HEADER_MISMATCH, "Mcp-Name does not match the tool", 400)
        return True

    async def _answer(
        self, who: AssistantConnection, method: str, params: dict, modern: bool
    ) -> dict[str, Any]:
        about = {"capabilities": {"tools": {}}, "instructions": INSTRUCTIONS}
        kept = {"ttlMs": LIST_TTL_MS, "cacheScope": "public"}
        match method:
            case "initialize":
                asked = params.get("protocolVersion")
                version = asked if asked in LEGACY else LEGACY[0]
                return about | {"protocolVersion": version, "serverInfo": SERVER_INFO}
            case "ping" if not modern:
                return {}
            case "server/discover" if modern:
                found = {"supportedVersions": [MODERN, *LEGACY]} | about | kept
                meta = {"io.modelcontextprotocol/serverInfo": SERVER_INFO}
                return found | {"resultType": "complete", "_meta": meta}
            case "tools/list":
                listed = {"tools": [tool.listed() for tool in TOOLS.values()]}
                return listed | ({"resultType": "complete"} | kept if modern else {})
            case "tools/call":
                result = await self._call(who, params)
                return result | ({"resultType": "complete"} if modern else {})
        raise _RpcError(NO_METHOD, "there is no such method", 404 if modern else 200)

    async def _call(self, who: AssistantConnection, params: dict) -> dict[str, Any]:
        name = params.get("name")
        if not isinstance(name, str) or name not in TOOLS:
            raise _RpcError(INVALID_PARAMS, "there is no such tool")
        try:
            done = await self.door.call(who, name, params.get("arguments") or {})
            text, failed = done.text, done.is_error
        except Exception as err:  # noqa: BLE001 - the assistant is told, and nothing of the cause
            log.error(
                "assistant tool failed tenant_id=%s connection=%s tool=%s error=%s",
                *(who.tenant_id, who.connection_id, name, type(err).__name__),
            )
            text, failed = "unavailable: That did not work just now. Try again.", True
        return {"content": [{"type": "text", "text": text}], "isError": failed}


def install_own_assistant(ui: WebUI, config: OwnAssistantConfig) -> None:
    OwnAssistantRoutes(ui, config)
