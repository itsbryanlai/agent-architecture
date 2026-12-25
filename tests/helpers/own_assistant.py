"""A person's own AI assistant against the console on fakes: it registers, sends the person to
sign in, trades its code and calls tools, all over HTTP."""

from __future__ import annotations

import html
import json
import re
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx

from agentos.crypto_keys import KeyStore
from agentos.own_assistant import OwnAssistants
from agentos.own_assistant_auth import OwnAssistantConfig
from agentos.own_assistant_store import challenge_of
from agentos.setup_chat import SetupAccess
from agentos.slack_client import FakeSlack
from agentos.unit_of_work import InMemoryUnitOfWork
from tests.helpers.console_harness import (
    CONSOLE_URL,
    ConsoleHarness,
    csrf_in,
    fake_slack_for,
    forwarded_to,
    post,
)
from tests.helpers.setup_chat import talk_harness

CALLBACK = "http://localhost:3118/callback"
VERIFIER = "v" * 43
ENDPOINT = f"{CONSOLE_URL}/connect"
MODERN = "2026-07-28"


async def let_assistants_in(
    h: ConsoleHarness, keys: KeyStore, slack: FakeSlack | None = None
) -> OwnAssistants:
    """Fill what the process builds at its start, for a harness made with ``own_assistant``.
    ``slack`` is the workspace's own, which knows who still has an account."""
    chat = (await talk_harness(keys, h)).chat
    h.app.state.deps.assistants = OwnAssistants(
        access=SetupAccess(h.plane, h.switches),
        chat=chat,
        store=h.assistants,
        uow=InMemoryUnitOfWork(h.assistants, h.audit),
        audit=h.audit,
        tenants=h.app.state.deps.tenants,
        console_url=h.base_url,
        slack_for=fake_slack_for(slack or FakeSlack()),
    )
    return h.app.state.deps.assistants


def own_console(**more) -> ConsoleHarness:
    return ConsoleHarness(own_assistant=OwnAssistantConfig(), **more)


class Assistant:
    """One assistant. It has no cookies: the person's browser is another client."""

    def __init__(self, h: ConsoleHarness, name: str = "Claude", modern: bool = True):
        self.h, self.name, self.modern = h, name, modern
        self.http = h.client()
        self.client_id = ""
        self.access = self.refresh = ""

    async def register(self, *callbacks: str, **more: str) -> httpx.Response:
        said = {"client_name": self.name, "redirect_uris": list(callbacks or [CALLBACK])}
        answer = await self.http.post("/connect/register", json=said | more)
        self.client_id = answer.json().get("client_id", "")
        return answer

    def authorize_url(self, **changes: str) -> str:
        query = {
            "response_type": "code",
            "client_id": self.client_id,
            "redirect_uri": CALLBACK,
            "code_challenge": challenge_of(VERIFIER),
            "code_challenge_method": "S256",
            "state": "st-1",
            "resource": ENDPOINT,
        }
        return f"/connect/authorize?{urlencode(query | changes)}"

    async def consent_page(self, browser: httpx.AsyncClient, user: str, **changes: str):
        """The person opens the assistant's link, signs in with Slack, and reads the page."""
        started = await browser.get(self.authorize_url(**changes))
        assert started.headers["location"] == "/connect/continue", started.text
        to_login = await browser.get("/connect/continue")
        assert to_login.headers["location"].startswith("/login?")
        back = await self.h.sign_in_as(browser, user, begin=to_login.headers["location"])
        assert back.headers["location"] == "/connect/continue"
        page = await browser.get("/connect/continue")
        return await browser.get(page.headers["location"])

    async def code(self, user: str, **changes: str) -> str:
        """The code the person's browser brings back after they pressed Connect."""
        async with self.h.client() as browser:
            page = await self.consent_page(browser, user, **changes)
            action = re.search(r'action="([^"]+/allow)"', page.text).group(1)
            signed = html.unescape(re.search(r'name="request" value="([^"]+)"', page.text).group(1))
            done = await post(browser, action, csrf_in(page.text), request=signed)
        answer = urlsplit(forwarded_to(done))
        query = parse_qs(answer.query)
        assert (query["state"], query["iss"]) == (["st-1"], [CONSOLE_URL])
        return query["code"][0]

    async def token(self, **form: str) -> httpx.Response:
        form = {"client_id": self.client_id, "resource": ENDPOINT} | form
        kind = {"Content-Type": "application/x-www-form-urlencoded"}
        return await self.http.post("/connect/token", content=urlencode(form), headers=kind)

    async def trade_code(self, got: str, **changes: str) -> httpx.Response:
        form = {
            "grant_type": "authorization_code",
            "code": got,
            "redirect_uri": CALLBACK,
            "code_verifier": VERIFIER,
        }
        return self._keep(await self.token(**form | changes))

    async def trade_refresh(self, token: str | None = None, **changes: str) -> httpx.Response:
        form = {"grant_type": "refresh_token", "refresh_token": token or self.refresh}
        return self._keep(await self.token(**form | changes))

    def _keep(self, answer: httpx.Response) -> httpx.Response:
        if answer.status_code == 200:
            self.access = answer.json()["access_token"]
            self.refresh = answer.json()["refresh_token"]
        return answer

    async def connect(self, user: str) -> Assistant:
        await self.register()
        answer = await self.trade_code(await self.code(user))
        assert answer.status_code == 200, answer.text
        return self

    async def send(
        self, method: str, params: dict | None = None, headers: dict | None = None
    ) -> httpx.Response:
        """One JSON-RPC request. ``headers`` changes what it sends; None leaves a header out."""
        params = dict(params or {})
        sent: dict[str, str | None] = {"Authorization": f"Bearer {self.access}"}
        if self.modern:
            params["_meta"] = {"io.modelcontextprotocol/protocolVersion": MODERN}
            sent |= {"MCP-Protocol-Version": MODERN, "Mcp-Method": method}
            if "name" in params:
                sent["Mcp-Name"] = params["name"]
        sent |= headers or {}
        body = {"jsonrpc": "2.0", "id": 7, "method": method, "params": params}
        return await self.http.post(
            "/connect",
            content=json.dumps(body),
            headers={"Content-Type": "application/json"}
            | {k: v for k, v in sent.items() if v is not None},
        )

    async def use(self, tool: str, **args) -> tuple[bool, str]:
        """Whether the tool did it, and its text."""
        answer = await self.send("tools/call", {"name": tool, "arguments": args})
        assert answer.status_code == 200, answer.text
        result = answer.json()["result"]
        return not result["isError"], result["content"][0]["text"]

    async def base(self, agent: str) -> str:
        return version_in((await self.use("see_setup", agent=agent))[1])


def version_in(text: str) -> str:
    return re.search(r"Draft version: ([0-9a-f]{64})", text).group(1)
