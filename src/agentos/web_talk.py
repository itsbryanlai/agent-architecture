"""The console's pages for setting an agent up by conversation, and the welcome page.

They show what ``SetupChat`` holds and run what a person presses. A card grants and publishes
nothing of its own: its button goes through the same handler or ``ControlPlane`` method as the
page it stands for, as the signed-in person, and ``record_card`` is told afterwards. A page on
the way carries the card's reference in ``card``, so the last step comes back here; one opened
from the panel carries ``talk=yes`` for its way back.

Every form works by a post and a reload. The script asks for the same forms with
``X-Fragment`` and gets the changed parts of the page, rendered here (``_talk_news.html``).
"""

from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from typing import Any
from urllib.parse import quote, urlencode, urlsplit

from starlette.requests import Request
from starlette.responses import Response

from agentos import ids
from agentos.access_diff import AccessChanged, WideningNotAcknowledged
from agentos.actions_view import action_sections
from agentos.agent_store import (
    DRAFT,
    PENDING,
    PUBLISHED,
    AgentNotFound,
    AgentVersionRecord,
    DraftChanged,
    VersionChanged,
    WaitingForApproval,
    draft_changed,
    open_version,
)
from agentos.control import Forbidden, RoleForbidden
from agentos.control_errors import REFUSALS, page_status, status_of
from agentos.grant_checker import GrantCheckUnavailable, GrantProblems
from agentos.setup_chat import NO_CARD_TEXT, PLACEHOLDER_NAME, CardItem, SetupLine
from agentos.setup_errors import SetupRefused
from agentos.setup_store import TALK, TRY, WORKING
from agentos.web_ui import (
    NOTION_DOWN,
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
    _reveal,
    reviewed,
    wants_fragment,
)

log = logging.getLogger("agentos.web_talk")

_CARD_REF = re.compile(r"[A-Za-z0-9_-]{1,128}")
_BULLET = re.compile(r"\s*[-*\u2022]\s+")

NOTHING_NEW = "There is nothing new to turn on."
CARD_IS_OLD = "This agent changed after that button was shown. Look at it again, then press it."
ASKED = CardItem("asked", "An admin was asked to turn it on")
TURNED_ON = CardItem("on", "Turned on")
FILLED_IN = (
    "What it writes to was read from Google just now, and is part of what you agree to. Look at "
    "it below, then turn it on."
)
CHANGED = "It changed since you opened this page. Look at it again, then turn it on."
BROKE = "Something went wrong. Try again in a moment."

# What a card was for, by the step that may close it. A page keeps the card it was opened from
# in its address, so a step never closes a card for something else.
_CLOSES = {
    "connect": {"connect"},
    "choose": {"pages", "list"},
    "create": {"list", "create_list"},
    "files": {"files"},
    "turn_on": {"turn_on"},
}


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


# What a script asks for the news of a run at, after the address of the run's page.
_RUN_NEWS = re.compile(r"/(?:test-run|decision-check)$")


def web_address(url: str) -> str:
    """The address when it leads to a page on the web, else ""."""
    try:
        return url if urlsplit(url).scheme in ("https", "http") else ""
    except ValueError:
        return ""


_env.filters["web_address"] = web_address


def card_ref(request: Request | None, ctx: Any) -> str:
    """The card a page was opened from, or "" when it was opened by itself. Without a
    ``request`` only the form is asked."""
    raw = ctx.get("card") or ("" if request is None else request.query_params.get("card", ""))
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
            ui.route(method, path, self._where_set_up(handler))
        version = base + "/agents/{agent_id}/versions/{version:int}"
        ui.route("POST", version + "/turn-on", self.turn_on)

    def _where_set_up(self, handler):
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

    async def offered(self, tenant_id: str, member_id: str, installing: bool = False) -> bool:
        """Whether setup by conversation is offered to this person now. Where it is not, by
        this deployment or while it is paused, the console is as it is without it. A
        conversation already begun still opens, and says why it is paused."""
        return self.setup is not None and await self.setup.offered(tenant_id, member_id, installing)

    async def link(self, ctx: Any, agent_id: str) -> str:
        """The conversation about this agent, or "" where there is none and none is offered."""
        where = (ctx.tenant_id, ctx.user_id)
        if self.setup is None or not (
            await self.setup.begun(*where, agent_id) or await self.offered(*where)
        ):
            return ""
        return self.url(ctx.tenant_id, agent_id)

    def signed_out(self, request: Request) -> Response | None:
        """What the script gets when the session has ended: why, and the way back here. None
        for a request that is not the script's."""
        if not wants_fragment(request):
            return None
        path = request.scope.get("raw_path", b"").decode("ascii")
        page = re.sub(r"/talk/.*", "/talk", _RUN_NEWS.sub("", path))
        sign_in = f"/login?{urlencode({'next': page})}"
        if _RUN_NEWS.search(path):
            return _page("_test_run_ended.html", 401, sign_in=sign_in)
        return _page(
            "_talk_ended.html",
            401,
            sign_in=sign_in,
            sending=request.method == "POST",
        )

    @staticmethod
    def url(tenant_id: str, agent_id: str) -> str:
        return f"/ui/{quote(tenant_id, safe='')}/agents/{quote(agent_id, safe='')}/talk"

    # --- pages ------------------------------------------------------------------------

    async def welcome(self, request: Request, ctx: Any) -> Response:
        """Where a new organisation's first admin lands: one button."""
        if not await self.offered(ctx.tenant_id, ctx.user_id):
            return _redirect(self.ui.base(ctx) + "/agents")
        first = (ctx.names.users.get(ctx.user_id) or "").split()
        return _page(
            "welcome.html", ctx=ctx, first_name=first[0] if first else "", base=self.ui.base(ctx)
        )

    async def new(self, request: Request, ctx: Any) -> Response:
        """The empty conversation. It creates nothing; the first message does."""
        if not await self.offered(ctx.tenant_id, ctx.user_id):
            return _redirect(self.ui.base(ctx) + "/new-agent")
        return await self._new_page(request, ctx)

    async def _new_page(
        self, request: Request, ctx: Any, status: int = 200, problem: str = ""
    ) -> Response:
        view = await self.setup.open(ctx.tenant_id, ctx.user_id)
        if wants_fragment(request):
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
        """The first message: it makes the agent's draft, once for each page shown. Sent again
        from the same page, with the same words or others, it goes on with that agent."""
        try:
            request_id = self._request_id(ctx)
        except PageOutOfDate as err:
            return await self._new_page(request, ctx, *await self._refusal(ctx, err))
        made = ids.setup_agent_id(ctx.tenant_id, ctx.user_id, request_id)
        refused = None
        try:
            await self.setup.send(ctx.tenant_id, ctx.user_id, ctx.get("text"), request_id)
        except RoleForbidden:
            raise
        except REFUSALS as err:
            refused = err
        # The person's agents were read before this one was made.
        ctx.principal = await ctx.plane.principal(ctx.tenant_id, ctx.user_id)
        if refused is None:
            return await self._after(request, ctx, made)
        if await ctx.plane.versions(ctx.tenant_id, ctx.principal, made):
            return await self._refused(request, ctx, made, refused)
        return await self._new_page(request, ctx, *await self._refusal(ctx, refused))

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
        line = await self.find_card(ctx.tenant_id, ctx.user_id, agent_id, ref)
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
                return await self.finish(
                    ctx.tenant_id, ctx.user_id, agent_id, ref, "connect", items
                )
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
            return await self._ask_to_turn_on(ctx, agent_id, ref)
        raise SetupRefused(NO_CARD_TEXT)

    async def _ask_to_turn_on(self, ctx: Any, agent_id: str, ref: str) -> Response:
        """A creator sends the draft for approval. An admin only goes on to its page: nothing
        changes until they turn it on there (``turn_on``)."""
        rows = await ctx.plane.versions(ctx.tenant_id, ctx.principal, agent_id)
        record = open_version(rows)
        if record is None:
            raise SetupRefused(NOTHING_NEW)
        if ctx.is_admin:
            return _redirect(f"{self.ui.version_url(ctx, agent_id, record.version)}?card={ref}")
        if record.status != PENDING:
            await ctx.plane.submit_version(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                record.version,
                request_id=_form_request_id(ctx),
                base_sha256=await self.ui.form_base(ctx, agent_id),
            )
        return await self.finish(ctx.tenant_id, ctx.user_id, agent_id, ref, "turn_on", [ASKED])

    async def turn_on(self, request: Request, ctx: Any, agent_id: str, version: int) -> Response:
        """An admin turns on what the version's page showed, in one step. A refusal shows the
        page again, with why it is not on."""
        reports = None
        try:
            await self._submit_and_publish(ctx, agent_id, version)
        except (AgentNotFound, Forbidden):
            raise
        except REFUSALS as err:
            status = page_status(status_of(err) or 409)
            reports = err.reports if isinstance(err, GrantProblems) else None
            if isinstance(err, DraftChanged):
                text = await self.ui.changed_text(ctx, err, CHANGED)
            elif isinstance(err, VersionChanged):
                text = CHANGED
            elif isinstance(err, WideningNotAcknowledged) and not isinstance(err, AccessChanged):
                text = "Tick that you have seen what it adds, then turn it on."
            elif isinstance(err, GrantCheckUnavailable):
                text = NOTION_DOWN
            else:
                text = _console_refusal(err, "turn it on") or str(err)
        except Exception as err:  # noqa: BLE001 - the person is told that it is not on
            log.error(
                "turn on failed tenant_id=%s agent_id=%s error_type=%s",
                ctx.tenant_id,
                agent_id,
                type(err).__name__,
            )
            status, text = 503, BROKE
        else:
            return await self._turned_on(request, ctx, agent_id, version)
        return await self.ui.version_page(
            request, ctx, agent_id, version, status, f"It is not on yet. {text}", reports=reports
        )

    async def _submit_and_publish(self, ctx: Any, agent_id: str, version: int) -> None:
        """Send the version and publish it, as the two buttons of the ordinary page do. What is
        published is what the page showed, whose hash is ``base_sha256``. When it cannot be
        published, a draft sent here is a draft again."""
        plane, where = ctx.plane, (ctx.tenant_id, ctx.user_id, agent_id, version)
        request_id = _form_request_id(ctx)
        await plane.require_settings_admin(ctx.tenant_id, ctx.user_id)
        shown = await self.ui.form_base(ctx, agent_id)
        record = await plane.get_version(*where)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        if record.base_sha256 != shown:
            raise draft_changed(record)
        if record.status == PUBLISHED:
            return  # the same press, sent twice
        sent = None
        if record.status == DRAFT:
            sent = record = await plane.submit_version(
                *where, request_id=request_id, base_sha256=shown, tell_admins=False
            )
        try:
            if record.base_sha256 != shown:
                raise SetupRefused(FILLED_IN)
            await plane.publish_version(
                *where,
                request_id=request_id,
                reviewed_sha256=record.definition_sha256,
                **reviewed(ctx),
            )
        except Exception:
            if sent is None or not await self._is_on_after_all(ctx, sent):
                raise

    async def _is_on_after_all(self, ctx: Any, sent: AgentVersionRecord) -> bool:
        """After a publish that failed: whether it is on, as when only the answer was lost.
        When it still waits as it was sent, it is made a draft again."""
        where = (ctx.tenant_id, ctx.user_id, sent.agent_id, sent.version)
        try:
            now = await ctx.plane.get_version(*where)
            if now.status == PUBLISHED:
                return now.base_sha256 == sent.base_sha256
            if (now.status, now.submitted_at) == (PENDING, sent.submitted_at):
                await ctx.plane.withdraw_version(*where, request_id=_form_request_id(ctx))
        except Exception as err:  # noqa: BLE001 - it waits, and its page still turns it on
            log.warning(
                "not a draft again tenant_id=%s agent_id=%s error_type=%s",
                ctx.tenant_id,
                sent.agent_id,
                type(err).__name__,
            )
        return False

    async def _turned_on(self, request: Request, ctx: Any, agent_id: str, version: int) -> Response:
        if self.setup is None or not self.ui.carried(ctx, request):
            return _redirect(self.ui.version_url(ctx, agent_id, version, "published"))
        ref = card_ref(request, ctx)
        return await self.finish(ctx.tenant_id, ctx.user_id, agent_id, ref, "turn_on", [TURNED_ON])

    async def find_card(
        self, tenant_id: str, member_id: str, agent_id: str, ref: str
    ) -> SetupLine | None:
        """The card in this person's own conversation."""
        if not ref or self.setup is None:
            return None
        view = await self.setup.read(tenant_id, member_id, agent_id)
        return next((line for line in view.lines if line.card_ref == ref), None)

    async def finish(
        self,
        tenant_id: str,
        member_id: str,
        agent_id: str,
        ref: str,
        step: str,
        items: Sequence[CardItem],
        waiting: Sequence[CardItem] = (),
    ) -> Response:
        """Back to the conversation after the work behind a card is done. That work stands
        whatever becomes of the card, such as one from a conversation started again. A card
        that was for something else than this ``step`` stays open. ``waiting`` was chosen and
        not added; the page says so until it is, whether or not the assistant goes on."""
        try:
            line = await self.find_card(tenant_id, member_id, agent_id, ref)
            if line and line.card.get("what", line.card["kind"]) in _CLOSES[step]:
                await self.setup.record_card(
                    tenant_id, member_id, agent_id, ref, "chosen", items, waiting=waiting
                )
        except REFUSALS:
            pass
        return _redirect(self.url(tenant_id, agent_id) + "#end")

    # --- plumbing ---------------------------------------------------------------------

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
        if wants_fragment(request):
            return await self._news(request, ctx, agent_id, status, **said_where)
        typed = {"tried": ctx.get("text")} if trying else {"typed": ctx.get("text")}
        return await self._show(request, ctx, agent_id, status, **said_where, **typed)

    async def _after(
        self, request: Request, ctx: Any, agent_id: str, place: str = "#end", also: str = ""
    ) -> Response:
        """After a change: what is new for the script, the page again without it. ``also`` is a
        card the page has and that changed."""
        if wants_fragment(request):
            return await self._news(request, ctx, agent_id, also=also)
        return _redirect(self.url(ctx.tenant_id, agent_id) + place)

    async def _show(
        self, request: Request, ctx: Any, agent_id: str, status: int = 200, **values: Any
    ) -> Response:
        parts = await self._parts(ctx, agent_id)
        ref, _, number = request.query_params.get("ask", "").rpartition(".")
        asked: Any = ""
        for line in parts["talk"].lines:
            if line.card and line.card["kind"] == "try" and line.card_ref == ref:
                at = _number(number)
                if at is not None and at < len(line.card["questions"]):
                    # With its hidden characters shown, as on the button.
                    asked = _reveal(line.card["questions"][at]).striptags()
        values = {"typed": "", "tried": asked, "problem": "", "try_problem": ""} | values
        shown = bool(
            any(map(_is_try, parts["talk"].lines))
            or parts["tries"].lines
            or "try" in request.query_params
            or values["try_problem"]
        )
        return _page(
            "talk.html",
            status,
            **parts,
            **values | {"problem": values["problem"] or parts["talk"].paused or ""},
            unfinished=[],
            show_try=shown,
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
            changed = await self.find_card(ctx.tenant_id, ctx.user_id, agent_id, also)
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
            users=[record.changed_by if by_other else None, *(t.owner for t in agent.triggers)],
            channels=[*audience.effective.channels, *(t.post_to for t in agent.triggers)],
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
        not_added = (
            await ctx.plane.lists_to_set_up(ctx.tenant_id, ctx.principal, record, draft_only=False)
            if picker
            else []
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
            "action_sections": action_sections(
                agent, await ctx.plane.catalog.tools(ctx.tenant_id, agent)
            ),
            "asks": (
                (await ctx.plane.agents_to_ask(ctx.tenant_id, ctx.principal, agent)).chosen
                if agent.partners
                else []
            ),
            "audience": audience.effective,
            "reading": reading,
            "changed": changed,
            "not_added": not_added,
            "to_set_up": not_added if record.status == DRAFT else [],
            "keeps_sign_in": asks_notion
            and picker is not None
            and await ctx.plane.creator_consent(ctx.tenant_id, ctx.principal),
        }


def _is_try(line: SetupLine) -> bool:
    return bool(line.card) and line.card["kind"] == "try"
