"""The console's pages for setting an agent up by conversation, and the welcome page.

They show what ``SetupChat`` holds and run what a person presses. A card grants and publishes
nothing of its own: its button goes through the same handler or ``ControlPlane`` method as the
page it stands for, as the signed-in person, and ``record_card`` is told afterwards. A page on
the way carries the card's reference in ``card``, so the last step comes back here.

Every form works by a post and a reload. The script asks for the same forms with
``X-Fragment`` and gets the changed parts of the page, rendered here (``_talk_news.html``).
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any
from urllib.parse import quote, urlsplit

from starlette.requests import Request
from starlette.responses import Response

from agentos.actions_view import action_sections
from agentos.agent_store import (
    PENDING,
    DraftChanged,
    WaitingForApproval,
    open_version,
)
from agentos.control import RoleForbidden
from agentos.control_errors import REFUSALS, page_status, status_of
from agentos.setup_chat import NO_CARD_TEXT, PLACEHOLDER_NAME, CardItem, SetupLine
from agentos.setup_errors import SetupRefused
from agentos.setup_store import TALK, TRY, WORKING
from agentos.web_ui import (
    PageOutOfDate,
    WebUI,
    _ago,
    _console_refusal,
    _env,
    _form_request_id,
    _held,
    _message,
    _page,
    _redirect,
)

_CARD_REF = re.compile(r"[A-Za-z0-9_-]{1,128}")
_BULLET = re.compile(r"\s*[-*\u2022]\s+")

NOTHING_NEW = "There is nothing new to turn on."
CARD_IS_OLD = "This agent changed after that button was shown. Look at it again, then press it."
ASKED = CardItem("asked", "An admin was asked to turn it on")
TURNED_ON = CardItem("on", "Turned on")


def said(text: str) -> list[tuple[str, list[str]]]:
    """The assistant's words as paragraphs ("p") and lists ("ul"), each with its lines. It is
    the only formatting the page takes from them."""
    blocks: list[tuple[str, list[str]]] = []
    for part in re.split(r"\n\s*\n", text.strip()):
        kind = ""
        for line in part.splitlines():
            now = "ul" if _BULLET.match(line) else "p"
            if now != kind:
                blocks.append((now, []))
                kind = now
            blocks[-1][1].append(_BULLET.sub("", line, count=1) if now == "ul" else line)
    return blocks


_env.filters["said"] = said
_env.filters["web_address"] = lambda url: url if urlsplit(url).scheme in ("https", "http") else ""


def card_ref(request: Request, ctx: Any) -> str:
    """The card a page was opened from, or "" when it was opened by itself."""
    raw = ctx.get("card") or request.query_params.get("card", "")
    return raw if _CARD_REF.fullmatch(raw) else ""


def _number(raw: str | None) -> int | None:
    """A message number the page sent, or None when it sent none."""
    return int(raw) if raw and raw.isascii() and raw.isdigit() and len(raw) < 10 else None


class TalkPages:
    def __init__(self, ui: WebUI):
        self.ui = ui
        base = "/ui/{tenant_id}"
        talk = base + "/agents/{agent_id}/talk"
        ui.route("GET", base + "/welcome", self.welcome)
        ui.route("GET", base + "/agents/new", self.new)
        for method, path, handler in (
            ("POST", base + "/agents/new", self.begin),
            ("GET", talk, self.page),
            ("POST", talk, self.send),
            ("GET", talk + "/messages", self.messages),
            ("POST", talk + "/try", self.ask),
            ("POST", talk + "/resend", self.resend),
            ("POST", talk + "/again", self.again),
            ("POST", talk + "/card", self.card),
        ):
            ui.route(method, path, self._where_offered(handler))

    def _where_offered(self, handler):
        """The handler, or a plain page where this deployment has no setup by conversation."""

        async def offered(request: Request, ctx: Any, **path: str) -> Response:
            if self.setup is None:
                text = "Setup by conversation is not available here."
                return _message("Not available", text, 404, ctx)
            return await handler(request, ctx, **path)

        return offered

    @property
    def setup(self):
        return self.ui.deps.setup

    @staticmethod
    def url(tenant_id: str, agent_id: str) -> str:
        return f"/ui/{quote(tenant_id, safe='')}/agents/{quote(agent_id, safe='')}/talk"

    # --- pages ------------------------------------------------------------------------

    async def welcome(self, request: Request, ctx: Any) -> Response:
        """Where a new organisation's first admin lands: one button."""
        first = (ctx.names.users.get(ctx.user_id) or "").split()
        return _page(
            "welcome.html", ctx=ctx, first_name=first[0] if first else "", base=self.ui.base(ctx)
        )

    async def new(self, request: Request, ctx: Any) -> Response:
        """The empty conversation. It creates nothing; the first message does."""
        if self.setup is None:
            return _redirect(self.ui.base(ctx) + "/new-agent")
        return await self._new_page(request, ctx)

    async def _new_page(
        self, request: Request, ctx: Any, status: int = 200, problem: str = ""
    ) -> Response:
        view = await self.setup.open(ctx.tenant_id, ctx.user_id)
        if self._wants_fragment(request):
            return _page("_talk_refused.html", status, problem=problem)
        return _page(
            "talk.html",
            status,
            ctx=ctx,
            base=self.ui.base(ctx),
            agent_id=None,
            talk_url="",
            talk=view,
            tries=None,
            problem=problem or view.paused or "",
            typed=ctx.get("text"),
            unfinished=await self.setup.unfinished(ctx.tenant_id, ctx.user_id),
        )

    async def page(self, request: Request, ctx: Any, agent_id: str) -> Response:
        return await self._show(request, ctx, agent_id, notice=self.ui.notice(request))

    async def messages(self, request: Request, ctx: Any, agent_id: str) -> Response:
        """What is new since the message the page has last. Asked each second while an answer
        is being written."""
        return await self._news(request, ctx, agent_id)

    # --- what a person does -------------------------------------------------------------

    async def begin(self, request: Request, ctx: Any) -> Response:
        """The first message: it makes the agent's draft, once for each page shown."""
        try:
            view = await self.setup.send(
                ctx.tenant_id, ctx.user_id, ctx.get("text"), self._request_id(ctx)
            )
        except REFUSALS as err:
            if isinstance(err, RoleForbidden):
                raise
            return await self._new_page(request, ctx, *await self._refusal(ctx, err))
        # The person's agents were read before this one was made.
        ctx.principal = await ctx.plane.principal(ctx.tenant_id, ctx.user_id)
        return await self._after(request, ctx, view.agent_id)

    async def send(self, request: Request, ctx: Any, agent_id: str) -> Response:
        try:
            await self.setup.send(
                ctx.tenant_id, ctx.user_id, ctx.get("text"), self._request_id(ctx), agent_id
            )
        except REFUSALS as err:
            return await self._refused(request, ctx, agent_id, err)
        return await self._after(request, ctx, agent_id)

    async def ask(self, request: Request, ctx: Any, agent_id: str) -> Response:
        """A question to the draft itself, from the Try box."""
        try:
            await self.setup.ask_draft(
                ctx.tenant_id, ctx.user_id, agent_id, ctx.get("text"), self._request_id(ctx)
            )
        except REFUSALS as err:
            return await self._refused(request, ctx, agent_id, err, trying=True)
        return await self._after(request, ctx, agent_id, "#try-end")

    async def resend(self, request: Request, ctx: Any, agent_id: str) -> Response:
        """Answer again the message whose answer failed."""
        trying = ctx.get("thread") == TRY
        try:
            await self.setup.resend(
                ctx.tenant_id, ctx.user_id, agent_id, thread=TRY if trying else TALK
            )
        except REFUSALS as err:
            return await self._refused(request, ctx, agent_id, err, trying=trying)
        return await self._after(request, ctx, agent_id, "#try-end" if trying else "#end")

    async def again(self, request: Request, ctx: Any, agent_id: str) -> Response:
        """Start this person's conversation again. The agent stays as it is."""
        await self.setup.start_again(ctx.tenant_id, ctx.user_id, agent_id)
        return _redirect(self.url(ctx.tenant_id, agent_id))

    # --- cards --------------------------------------------------------------------------

    async def card(self, request: Request, ctx: Any, agent_id: str) -> Response:
        """A card's button. What it leads to is decided by the card that is stored, never by
        the form."""
        try:
            return await self._press(request, ctx, agent_id)
        except DraftChanged as err:
            return await self._refused(request, ctx, agent_id, err, CARD_IS_OLD)
        except REFUSALS as err:
            return await self._refused(request, ctx, agent_id, err)

    async def _press(self, request: Request, ctx: Any, agent_id: str) -> Response:
        ref = card_ref(request, ctx)
        line = await self.find_card(ctx, agent_id, ref)
        if line is None:
            raise SetupRefused(NO_CARD_TEXT)
        if line.outcome:
            return await self._after(request, ctx, agent_id, also=ref)
        card, step = line.card, ctx.get("do")
        if step == "declined" or (step == "done" and card["kind"] == "share_files"):
            choice = "declined" if step == "declined" else "chosen"
            await self.setup.record_card(ctx.tenant_id, ctx.user_id, agent_id, ref, choice)
            return await self._after(request, ctx, agent_id, also=ref)
        if card["kind"] == "connect":
            if step == "notion" and step in card["systems"]:
                return await self.ui.notion_connect_start(request, ctx, agent_id, ref)
            if step == "drive" and step in card["systems"]:
                await ctx.plane.connect_drive(
                    ctx.tenant_id, ctx.user_id, request_id=_form_request_id(ctx)
                )
                items = [CardItem("drive", "Google Drive")]
                return await self.finish(ctx.tenant_id, ctx.user_id, agent_id, ref, items)
        elif card["kind"] in ("picker", "create_list"):
            record, _ = await ctx.plane.open_draft(
                ctx.tenant_id, ctx.user_id, agent_id, request_id=_form_request_id(ctx)
            )
            if record.status == PENDING:
                raise WaitingForApproval()
            if card.get("what") == "files":
                url = self.ui.version_url(ctx, agent_id, record.version)
                return _redirect(f"{url}/drive/pick?card={ref}")
            return await self.ui.pick_start(request, ctx, agent_id, record.version, ref)
        elif card["kind"] == "turn_on":
            return await self._turn_on(ctx, agent_id, ref)
        raise SetupRefused(NO_CARD_TEXT)

    async def _turn_on(self, ctx: Any, agent_id: str, ref: str) -> Response:
        """Send the draft for approval. A creator has then asked; an admin goes on to the page
        where it is checked and published."""
        rows = await ctx.plane.versions(ctx.tenant_id, ctx.principal, agent_id)
        record = open_version(rows)
        if record is None:
            raise SetupRefused(NOTHING_NEW)
        if record.status != PENDING:
            await ctx.plane.submit_version(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                record.version,
                request_id=_form_request_id(ctx),
                base_sha256=await self.ui.form_base(ctx, agent_id),
            )
        if ctx.is_admin:
            url = self.ui.version_url(ctx, agent_id, record.version)
            return _redirect(f"{url}?card={ref}")
        return await self.finish(ctx.tenant_id, ctx.user_id, agent_id, ref, [ASKED])

    async def published(self, ctx: Any, agent_id: str, ref: str) -> Response:
        return await self.finish(ctx.tenant_id, ctx.user_id, agent_id, ref, [TURNED_ON])

    async def find_card(self, ctx: Any, agent_id: str, ref: str) -> SetupLine | None:
        """The card in this person's own conversation."""
        if not ref or self.setup is None:
            return None
        view = await self.setup.read(ctx.tenant_id, ctx.user_id, agent_id)
        return next((line for line in view.lines if line.card_ref == ref), None)

    async def finish(
        self, tenant_id: str, member_id: str, agent_id: str, ref: str, items: Sequence[CardItem]
    ) -> Response:
        """Back to the conversation after the work behind a card is done. That work stands
        whatever becomes of the card, such as one from a conversation started again."""
        try:
            await self.setup.record_card(tenant_id, member_id, agent_id, ref, "chosen", items)
        except REFUSALS:
            pass
        return _redirect(self.url(tenant_id, agent_id) + "#end")

    # --- plumbing ---------------------------------------------------------------------

    @staticmethod
    def _wants_fragment(request: Request) -> bool:
        return request.headers.get("x-fragment") == "yes"

    @staticmethod
    def _request_id(ctx: Any) -> str:
        """The form's one-time token: it makes a double click one message."""
        found = _form_request_id(ctx)
        if found is None:
            raise PageOutOfDate()
        return found

    async def _refusal(self, ctx: Any, err: Exception, message: str | None = None):
        if message is None and isinstance(err, DraftChanged):
            message = await self.ui.changed_text(ctx, err)
        return page_status(status_of(err) or 409), message or _console_refusal(err) or str(err)

    async def _refused(
        self,
        request: Request,
        ctx: Any,
        agent_id: str,
        err: Exception,
        message: str | None = None,
        trying: bool = False,
    ) -> Response:
        """The conversation again, with why and what was typed. Someone who may not read it
        gets the refusal alone: reading it refuses too."""
        status, text = await self._refusal(ctx, err, message)
        said_where = {"try_problem": text} if trying else {"problem": text}
        if self._wants_fragment(request):
            return await self._news(request, ctx, agent_id, status, **said_where)
        typed = {"tried": ctx.get("text")} if trying else {"typed": ctx.get("text")}
        return await self._show(request, ctx, agent_id, status, **said_where, **typed)

    async def _after(
        self, request: Request, ctx: Any, agent_id: str, place: str = "#end", also: str = ""
    ) -> Response:
        """After a change: what is new for the script, the page again without it. ``also`` is a
        card the page has and that changed."""
        if self._wants_fragment(request):
            return await self._news(request, ctx, agent_id, also=also)
        return _redirect(self.url(ctx.tenant_id, agent_id) + place)

    async def _show(
        self, request: Request, ctx: Any, agent_id: str, status: int = 200, **values: Any
    ) -> Response:
        parts = await self._parts(ctx, agent_id)
        ref, _, number = request.query_params.get("ask", "").rpartition(".")
        asked = ""
        for line in parts["talk"].lines:
            if line.card and line.card["kind"] == "try" and line.card_ref == ref:
                at = _number(number)
                if at is not None and at < len(line.card["questions"]):
                    asked = line.card["questions"][at]
        cards = [i for i, line in enumerate(parts["talk"].lines) if _is_try(line)]
        values = {"typed": "", "tried": asked, "problem": "", "try_problem": ""} | values
        shown = bool(
            cards or parts["tries"].lines or "try" in request.query_params or values["try_problem"]
        )
        return _page(
            "talk.html",
            status,
            **parts,
            **values | {"problem": values["problem"] or parts["talk"].paused or ""},
            unfinished=[],
            zone_after=(cards[-1] if cards else -1) if shown else None,
        )

    async def _news(
        self,
        request: Request,
        ctx: Any,
        agent_id: str,
        status: int = 200,
        problem: str = "",
        try_problem: str = "",
        also: str = "",
    ) -> Response:
        """The parts of the page that changed after the messages it has. ``tried`` is the last
        question or answer in its Try box, left out while it shows no Try box."""
        asked = request.query_params if request.method == "GET" else ctx.form
        after = _number(asked.get("after")) or 0
        tried = _number(asked.get("tried"))
        parts = await self._parts(ctx, agent_id, after, tried or 0)
        talk, tries = parts["talk"], parts["tries"]
        lines = list(talk.lines)
        if also and all(line.card_ref != also for line in lines):
            changed = await self.find_card(ctx, agent_id, also)
            lines = [*([changed] if changed else []), *lines]
        new = talk.last_seq > after or tries.last_seq > (tried or 0) or not parts["working"]
        return _page(
            "_talk_news.html",
            status,
            **parts,
            lines=lines,
            new=new or request.method == "POST",
            refused=status >= 400,
            whole_try=tried is None and bool(tries.lines or any(map(_is_try, lines))),
            problem=problem or talk.paused or "",
            try_problem=try_problem,
            tried="",
        )

    async def _parts(
        self, ctx: Any, agent_id: str, after: int = 0, tried: int = 0
    ) -> dict[str, Any]:
        """Both threads and the agent as it is now, for the page and for its fragments."""
        where = (ctx.tenant_id, ctx.user_id, agent_id)
        talk = await self.setup.read(*where, after)
        tries = await self.setup.read(*where, tried, thread=TRY)
        record = await self.setup.current(*where)
        agent = record.agent()
        audience = await ctx.plane.audience_view(
            ctx.tenant_id, ctx.principal, agent_id, record.version, count=False
        )
        picker = self.ui.deps.picker
        reading = await ctx.plane.read_progress(
            ctx.tenant_id, ctx.principal, agent_id, record.version, can_pick=picker is not None
        )
        by_other = record.changed_by not in (None, ctx.user_id)
        await ctx.names.resolve(
            users=[record.changed_by] if by_other else [],
            channels=[*audience.effective.channels],
        )
        changed = ""
        if by_other and (after or talk.lines):
            changed = f"{ctx.person(record.changed_by)} changed this agent"
            if record.changed_at:
                changed += f" {_ago(record.changed_at, ctx.now)}"
        asks_notion = any(
            line.card and line.card["kind"] in ("picker", "create_list") and not line.outcome
            for line in talk.lines
        )
        agent_url = self.url(ctx.tenant_id, agent_id).removesuffix("/talk")
        return {
            "ctx": ctx,
            "base": self.ui.base(ctx),
            "agent_id": agent_id,
            "agent_url": agent_url,
            "talk_url": agent_url + "/talk",
            "version_url": self.ui.version_url(ctx, agent_id, record.version),
            "talk": talk,
            "tries": tries,
            "working": WORKING in (talk.state, tries.state),
            "record": record,
            "agent": agent,
            "unnamed": agent.name == PLACEHOLDER_NAME,
            "held": _held(agent),
            "action_sections": action_sections(agent),
            "audience": audience.effective,
            "reading": reading,
            "changed": changed,
            "keeps_sign_in": asks_notion
            and picker is not None
            and await ctx.plane.creator_consent(ctx.tenant_id, ctx.principal),
        }


def _is_try(line: SetupLine) -> bool:
    return bool(line.card) and line.card["kind"] == "try"
