"""The console's pages for the systems a tenant connects itself.

``install_custom_systems`` adds them, and is called only while ``AGENTOS_CUSTOM_CONNECTORS`` is
on: off, none of these routes exists.

An admin types an address, reads which hosts it leads to, signs in there and is back on the
system's own page. What was found, and then the trip to the sign-in, waits in this process under a
random value that works once, for ten minutes, for this admin in this browser session. A system's
address can hold a secret, so a page shows its host only.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from agentos.connectors.mcp_client import OutsideTool
from agentos.connectors.outside_sign_in import client_document
from agentos.control import ToolChoices
from agentos.control_errors import REFUSALS, page_status, status_of
from agentos.crypto_keys import TenantKeyError
from agentos.custom_connectors import MAX_NAME, READ, CustomConnector, CustomTool
from agentos.custom_systems import Found, Leaving, SystemRefused
from agentos.custom_tools import label_of, pause_text, why_unusable
from agentos.notion_picker import Flow, PickerSessions
from agentos.sessions import session_hash
from agentos.slack_signin import SESSION_COOKIE, read_session_cookie

if TYPE_CHECKING:
    from agentos.web_ui import Ctx, WebUI

log = logging.getLogger("agentos.custom_web")

SYSTEM_CALLBACK_PATH = "/auth/systems/callback"
CLIENT_DOCUMENT_PATH = "/auth/systems/client.json"
MAX_CODE = 4096


@dataclass(frozen=True)
class _Pending(Flow):
    """What waits for one admin: a system found, or their trip to its sign-in."""

    carried: Found | Leaving | None = None


# What a system may hint about a tool. Nothing depends on it.
_HINTS = {
    ("readOnlyHint", True): "it only reads",
    ("readOnlyHint", False): "it changes something",
    ("destructiveHint", True): "it can delete or overwrite",
    ("destructiveHint", False): "it only adds",
    ("idempotentHint", True): "doing it twice is the same as once",
    ("openWorldHint", True): "it reaches other systems",
}


@dataclass(frozen=True)
class ToolField:
    name: str
    is_needed: bool
    said: str


@dataclass(frozen=True)
class ToolLine:
    """One tool on the page. What the system says of it is shown as it is, in full."""

    action: str
    label: str
    name: str
    description: str
    fields: list[ToolField]
    hints: list[str]
    everything: str
    seen: str  # the hash of what is shown, which a decision about it sends back
    is_on: bool
    runs_unasked: bool
    unusable: str | None
    paused: str = ""  # what happened to it
    # For a paused tool that is still there: each part that is different, before and now.
    changes: list[tuple[str, str, str]] = field(default_factory=list)
    can_allow: bool = False

    @classmethod
    def of(cls, system: CustomConnector, tool: CustomTool) -> ToolLine:
        shown, seen, paused = tool.reviewed, tool.sha256, tool.paused
        if paused is not None and paused.now is not None and paused.sha256 is not None:
            shown, seen = paused.now, paused.sha256
        there = paused is None or paused.now is not None
        unusable = why_unusable(shown)
        return cls(
            action=tool.action,
            label=label_of(shown),
            name=shown.name,
            description=shown.description,
            fields=_fields(shown),
            hints=[
                words
                for (hint, value), words in _HINTS.items()
                if shown.annotations.get(hint) is value
            ],
            everything=_pretty(_parts(shown)),
            seen=seen,
            is_on=tool.is_on,
            runs_unasked=tool.effect == READ,
            unusable=unusable,
            paused="" if paused is None else pause_text(system, tool),
            changes=_changes(tool.reviewed, shown),
            can_allow=there and unusable is None,
        )


def _parts(tool: OutsideTool) -> dict[str, object]:
    return {
        "Name": tool.name,
        "Title": tool.title,
        "Description": tool.description,
        "What it asks for": tool.input_schema,
        "Hints": tool.annotations,
    }


def _changes(old: OutsideTool, new: OutsideTool) -> list[tuple[str, str, str]]:
    before, now = _parts(old), _parts(new)
    return [
        (part, _pretty(before[part]), _pretty(now[part]))
        for part in before
        if before[part] != now[part]
    ]


def _pretty(value: object) -> str:
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, indent=2)


def _fields(tool: OutsideTool) -> list[ToolField]:
    properties = tool.input_schema.get("properties")
    needed = tool.input_schema.get("required")
    needed = needed if isinstance(needed, list) else []
    return [
        ToolField(
            name,
            name in needed,
            str(inner.get("description") or "") if isinstance(inner, dict) else "",
        )
        for name, inner in (properties if isinstance(properties, dict) else {}).items()
    ]


class CustomSystemRoutes:
    def __init__(self, ui: WebUI):
        self.ui = ui
        self.pending = PickerSessions()
        origin = ui.deps.console.sign_in.origin
        self.callback_url = origin + SYSTEM_CALLBACK_PATH
        self.document_url = origin + CLIENT_DOCUMENT_PATH
        ui.app.add_route(CLIENT_DOCUMENT_PATH, self.document, methods=["GET"])
        ui.app.add_route(SYSTEM_CALLBACK_PATH, self.callback, methods=["GET"])
        page = "/ui/{tenant_id}/systems"
        ui.route("POST", page, self.connect)
        ui.route("POST", page + "/sign-in", self.sign_in)
        ui.route("GET", page + "/{system_id}", self.page)
        ui.route("POST", page + "/{system_id}/again", self.again)
        ui.route("POST", page + "/{system_id}/look", self.look)
        ui.route("POST", page + "/{system_id}/tools", self.choose)
        ui.route("POST", page + "/{system_id}/tools/decide", self.decide)
        ui.route("POST", page + "/{system_id}/rename", self.rename)
        ui.route("POST", page + "/{system_id}/disconnect", self.disconnect)

    async def document(self, request: Request) -> Response:
        """What a system's sign-in reads about this console. The same for everybody."""
        return JSONResponse(client_document(self.document_url, self.callback_url))

    # --- connecting ---------------------------------------------------------------------

    async def connect(self, request: Request, ctx: Ctx) -> Response:
        address = ctx.get("address")
        try:
            found = await ctx.plane.find_system(ctx.tenant_id, ctx.principal, address)
            return await self._found(request, ctx, found)
        except SystemRefused as err:
            return self._ask(ctx, status_of(err) or 409, address=address, error=str(err))

    async def again(self, request: Request, ctx: Ctx, system_id: str) -> Response:
        """Sign in again to a system that is connected."""
        view = await ctx.plane.system(ctx.tenant_id, ctx.principal, _connector(system_id))
        try:
            address = view.system.address
            found = await ctx.plane.find_system(ctx.tenant_id, ctx.principal, address)
            return await self._found(request, ctx, found)
        except SystemRefused as err:
            return await self.page(request, ctx, system_id, status_of(err) or 409, str(err))

    async def _found(self, request: Request, ctx: Ctx, found: Found) -> Response:
        if found.sign_in is None:
            system = await ctx.plane.connect_open_system(
                ctx.tenant_id, ctx.user_id, found, request_id=self._request_id(ctx)
            )
            return self.ui.done(ctx, _path(system.connector), "system-connected")
        return self._ask(ctx, found=found, pending=self._keep(request, ctx, found))

    async def sign_in(self, request: Request, ctx: Ctx) -> Response:
        """The admin read where it goes. Send them there."""
        from agentos.web_ui import _forward

        found = self._take(request, ctx.get("found"), ctx.tenant_id, ctx.user_id)
        if not isinstance(found, Found):
            return self._ask(ctx, 409, error="That took too long. Give the address again.")
        try:
            trip = await ctx.plane.leave_for_system(
                ctx.tenant_id, ctx.principal, found, self.callback_url, self.document_url
            )
        except SystemRefused as err:
            return self._ask(ctx, status_of(err) or 409, error=str(err))
        return _forward(trip.url(self._keep(request, ctx, trip)), trip.server.authorize.host)

    async def callback(self, request: Request) -> Response:
        """A system's sign-in sent the browser back. The state must be one this session began,
        and the server must be the one it was sent to, before anything it says counts."""
        from agentos.web_ui import _console_refusal, _message, _redirect

        session = await self.ui.session_of(request)
        if session is None:
            return _redirect("/login")
        tenant_id, user_id = session.tenant_id, session.user_id
        query = request.query_params
        trip = self._take(request, query.get("state", ""), tenant_id, user_id)
        if not isinstance(trip, Leaving) or not trip.came_from(query.get("iss")):
            return _message("Not connected", "That sign-in is not valid. Start it again.", 400)
        home = self.ui.base_of(tenant_id)
        back = home + "/settings"
        code = query.get("code", "")
        if query.get("error") or not code or len(code) > MAX_CODE:
            return _message(
                "Not connected",
                "The sign-in was not finished. Nothing was changed.",
                409,
                back=back,
            )
        try:
            system = await self.ui.deps.plane.arrive_from_system(tenant_id, user_id, trip, code)
        except REFUSALS as err:
            words = _console_refusal(err) or str(err)
            status = page_status(status_of(err) or 409)
            return _message("Not connected", words, status, back=back)
        except TenantKeyError as err:
            log.warning("system not connected tenant_id=%s: %s", tenant_id, err)
            return _message(
                "Not available",
                "This organisation's encryption key is not available yet. Try again in a moment.",
                503,
                back=back,
            )
        return _redirect(f"{home}{_path(system.connector)}?done=system-connected")

    def _ask(
        self,
        ctx: Ctx,
        status: int = 200,
        *,
        address: str = "",
        error: str | None = None,
        found: Found | None = None,
        pending: str = "",
    ) -> Response:
        """Which address to connect; or, once something was ``found`` there, whether to go on."""
        from agentos.web_ui import _page

        return _page(
            "system_connect.html",
            status,
            ctx=ctx,
            base=self.ui.base(ctx),
            address=address,
            error=error,
            found=found,
            pending=pending,
        )

    def _keep(self, request: Request, ctx: Ctx, carried: Found | Leaving) -> str:
        session = _session(request)
        waiting = _Pending(ctx.tenant_id, ctx.user_id, session, "", 0, carried=carried)
        return self.pending.begin(waiting, ctx.now)

    def _take(
        self, request: Request, key: str, tenant_id: str, user_id: str
    ) -> Found | Leaving | None:
        """What waits under ``key``, once, and only for whom it was kept."""
        waiting = self.pending.finish(key, self.ui.deps.console.clock())
        who = (tenant_id, user_id, _session(request))
        if not isinstance(waiting, _Pending):
            return None
        mine = (waiting.tenant_id, waiting.user_id, waiting.session_hash) == who
        return waiting.carried if mine else None

    # --- one system ---------------------------------------------------------------------

    async def page(
        self,
        request: Request,
        ctx: Ctx,
        system_id: str,
        status: int = 200,
        error: str | None = None,
    ) -> Response:
        from agentos.web_ui import _page

        view = await ctx.plane.system(ctx.tenant_id, ctx.principal, _connector(system_id))
        tools = await ctx.plane.system_tools(ctx.tenant_id, ctx.principal, view.system.connector)
        lines = [ToolLine.of(view.system, tool) for tool in tools]
        await ctx.names.resolve(users=[view.system.connected_by])
        return _page(
            "system.html",
            status,
            ctx=ctx,
            base=self.ui.base(ctx),
            here=self.ui.base(ctx) + _path(view.system.connector),
            system=view.system,
            connection=view.connection,
            paused=[line for line in lines if line.is_on and line.paused],
            tools=[line for line in lines if not (line.is_on and line.paused)],
            max_name=MAX_NAME,
            notice=None if error else self.ui.notice(request),
            error=error,
        )

    async def look(self, request: Request, ctx: Ctx, system_id: str) -> Response:
        """Read again what the system offers."""
        connector = _connector(system_id)
        try:
            await ctx.plane.look_at_system(ctx.tenant_id, ctx.principal, connector)
        except SystemRefused as err:
            return await self.page(request, ctx, system_id, status_of(err) or 409, str(err))
        return self.ui.done(ctx, _path(connector), "system-looked")

    async def choose(self, request: Request, ctx: Ctx, system_id: str) -> Response:
        """Save which tools are on and which run without asking. The form carries what the
        admin saw of each, so a tool that changed meanwhile isn't turned on unseen."""
        connector = _connector(system_id)
        seen = dict(pair.split(":", 1) for pair in ctx.getlist("seen") if ":" in pair)
        chosen = ToolChoices(
            on=frozenset(ctx.getlist("on")), unasked=frozenset(ctx.getlist("unasked")), seen=seen
        )
        try:
            await ctx.plane.choose_system_tools(
                ctx.tenant_id, ctx.user_id, connector, chosen, request_id=self._request_id(ctx)
            )
        except SystemRefused as err:
            return await self.page(request, ctx, system_id, status_of(err) or 409, str(err))
        return self.ui.done(ctx, _path(connector), "system-tools-saved")

    async def decide(self, request: Request, ctx: Ctx, system_id: str) -> Response:
        """Allow the new version of a paused tool, or turn it off."""
        connector, allow = _connector(system_id), ctx.get("decision") == "allow"
        try:
            await ctx.plane.decide_paused_tool(
                ctx.tenant_id,
                ctx.user_id,
                connector,
                ctx.get("action"),
                ctx.get("seen") if allow else None,
                unasked=ctx.get("unasked") == "yes",
                request_id=self._request_id(ctx),
            )
        except SystemRefused as err:
            return await self.page(request, ctx, system_id, status_of(err) or 409, str(err))
        return self.ui.done(
            ctx, _path(connector), "system-tool-allowed" if allow else "system-tool-off"
        )

    async def rename(self, request: Request, ctx: Ctx, system_id: str) -> Response:
        connector = _connector(system_id)
        try:
            await ctx.plane.rename_system(
                ctx.tenant_id,
                ctx.user_id,
                connector,
                ctx.get("name"),
                request_id=self._request_id(ctx),
            )
        except SystemRefused as err:
            return await self.page(request, ctx, system_id, status_of(err) or 409, str(err))
        return self.ui.done(ctx, _path(connector), "system-renamed")

    async def disconnect(self, request: Request, ctx: Ctx, system_id: str) -> Response:
        await ctx.plane.disconnect_system(
            ctx.tenant_id, ctx.user_id, _connector(system_id), request_id=self._request_id(ctx)
        )
        # One that was gone already is as the admin wants it.
        return self.ui.done(ctx, "/settings", "system-disconnected")

    @staticmethod
    def _request_id(ctx: Ctx) -> str | None:
        from agentos.web_ui import _form_request_id

        return _form_request_id(ctx)


def _session(request: Request) -> str:
    parsed = read_session_cookie(request.cookies.get(SESSION_COOKIE))
    return session_hash(parsed[1] if parsed else "")


def _connector(system_id: str) -> str:
    return f"custom:{system_id}"


def _path(connector: str) -> str:
    return f"/systems/{connector.removeprefix('custom:')}"


def install_custom_systems(ui: WebUI) -> None:
    CustomSystemRoutes(ui)
