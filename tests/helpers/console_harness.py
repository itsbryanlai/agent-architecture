"""A web console on fakes: in-memory stores, a fake Slack and a clock the test sets."""

import base64
import html
import json
import re
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from agentos.agent_feedback import InMemoryAgentFeedbackStore
from agentos.agent_health import InMemoryAgentHealthStore
from agentos.agent_store import InMemoryAgentStore
from agentos.approval_policy import InMemoryApprovalPolicyStore
from agentos.audience_pauses import InMemoryPauseStore
from agentos.audit import InMemoryAuditStore
from agentos.budgets import InMemoryBudgetStore
from agentos.config import TenantsConfig, parse_agents_config
from agentos.content_store import InMemoryContentStore
from agentos.control import ControlPlane
from agentos.control_api import create_app
from agentos.decision_checks import InMemoryDecisionCheckStore
from agentos.feedback import InMemoryFeedbackStore
from agentos.findings import InMemoryFindingsStore
from agentos.google_connections import InMemoryGoogleAddressStore
from agentos.grant_checker import NotionGrantChecker
from agentos.knowledge.reads import InMemoryKnowledgeReadStore
from agentos.knowledge.store import InMemoryKnowledgeStore
from agentos.members import InMemoryMemberStore
from agentos.own_assistant_store import InMemoryAssistantStore
from agentos.request_lists import RequestLists
from agentos.rollout_store import InMemoryRolloutStore
from agentos.sessions import InMemorySessionStore
from agentos.slack_directory import InMemorySlackDirectoryStore
from agentos.slack_signin import (
    ISSUER,
    TEAM_CLAIM,
    USER_CLAIM,
    Console,
    SignInConfig,
    SlackSession,
    SlackSignInError,
)
from agentos.stores import InMemoryExternalWriteStore, InMemoryHistoryStore
from agentos.switches import InMemorySwitchStore
from agentos.tasks import InMemoryTaskStore
from agentos.tenant_store import TenantDirectory
from agentos.test_sets import InMemoryTestSetStore
from agentos.trigger_store import InMemoryTriggerStore
from agentos.trigger_watches import InMemoryWatchStore
from agentos.usage import InMemoryUsageStore
from tests.conftest import (
    TEAM,
    TENANT,
    make_fake_notion,
    two_tenant_dicts,
)

CONSOLE_URL = "https://console.example.com"
CLIENT_ID = "1111.2222"
ROOT = "U_ROOT"  # an admin from the tenant file
ADMIN2 = "U_ADMIN2"
OWNER = "U_OWNER"  # a creator
OTHER = "U_OTHER"  # a creator who owns nothing
OUTSIDER = "U_OUTSIDER"  # no role


SIGNING_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
SIGNING_KID = "test-key-1"


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def id_token(claims: dict, key=SIGNING_KEY, kid: str = SIGNING_KID) -> str:
    """An RS256 ID token signed with ``key``; the harness's Slack publishes ``SIGNING_KEY``."""
    signing_input = (
        f"{_b64(json.dumps({'alg': 'RS256', 'kid': kid}).encode())}"
        f".{_b64(json.dumps(claims).encode())}"
    )
    signature = key.sign(signing_input.encode(), padding.PKCS1v15(), hashes.SHA256())
    return f"{signing_input}.{_b64(signature)}"


class Clock:
    def __init__(self) -> None:
        self.now = datetime(2026, 11, 14, 12, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta) -> None:
        self.now += timedelta(**delta)


class FakeSlack:
    """Stands in for Slack's token endpoint; no network."""

    def __init__(self, clock: Clock):
        self.clock = clock
        self.calls: list[tuple[str, str]] = []
        self.error: str | None = None
        self.user = ROOT
        self.team = TEAM
        self.nonce = ""
        self.overrides: dict = {}

    async def signing_key(self, kid: str):
        return SIGNING_KEY.public_key() if kid == SIGNING_KID else None

    async def exchange_code(self, code: str, redirect_uri: str) -> dict:
        self.calls.append((code, redirect_uri))
        if self.error:
            raise SlackSignInError(self.error)
        claims = {
            "iss": ISSUER,
            "aud": CLIENT_ID,
            "exp": int(self.clock().timestamp()) + 300,
            "nonce": self.nonce,
            USER_CLAIM: self.user,
            TEAM_CLAIM: self.team,
        }
        claims.update(self.overrides)
        return {"ok": True, "id_token": id_token(claims)}


class ConsoleHarness:
    def __init__(
        self,
        console_url: str = CONSOLE_URL,
        single_tenant: bool = False,
        audience=None,
        picker=None,
        require_grant_picker: bool = False,
        tenant_store=None,
        credentials=None,
        webhook_tokens=None,
        slack_for=None,
        directory_ttl: float = 0,
        creator_access=None,
        drive=None,
        google=None,
        calendar=None,
        google_signin=None,
        connector_health=None,
        start_test_run=None,
        start_decision_check=None,
        name_lookup_seconds: float = 2.0,
        own_assistant=None,
        systems=None,
        audit=None,
        triggers_on=False,
        event_triggers_on=False,
        partners_on=False,
        decisions_on=False,
    ):
        self.agents = InMemoryAgentStore()
        self.members = InMemoryMemberStore()
        self.audit = audit or InMemoryAuditStore()
        self.feedback = InMemoryFeedbackStore()
        self.history = InMemoryHistoryStore()
        self.feedback_reads = InMemoryAgentFeedbackStore(self.audit, self.feedback, self.history)
        self.content = InMemoryContentStore()
        self.findings = InMemoryFindingsStore(self.audit, self.feedback, self.history, self.content)
        self.usage = InMemoryUsageStore()
        self.budgets = InMemoryBudgetStore()
        self.pauses = InMemoryPauseStore()
        self.switches = InMemorySwitchStore()
        self.health = InMemoryAgentHealthStore()
        self.policies = InMemoryApprovalPolicyStore()
        self.sessions = InMemorySessionStore()
        self.notion = make_fake_notion()
        self.clock = Clock()
        self.test_sets = InMemoryTestSetStore(self.clock)
        self.decision_checks = InMemoryDecisionCheckStore(self.clock)
        self.rollouts = InMemoryRolloutStore()
        self.slack = FakeSlack(self.clock)
        acme, globex = two_tenant_dicts()
        acme["admins"] = globex["admins"] = [ROOT]
        configs = [parse_agents_config(acme)]
        if not single_tenant:
            configs.append(parse_agents_config(globex))
        self.tenants = TenantsConfig.of(*configs)
        # With a tenant store the settings writes are live: the plane and the app read
        # through a directory that re-reads the store on every ask (ttl 0), unless a
        # test sets a real TTL to exercise the cache.
        source = (
            self.tenants
            if tenant_store is None
            else TenantDirectory(tenant_store, ttl_seconds=directory_ttl)
        )
        self.knowledge = InMemoryKnowledgeStore()
        self.knowledge_reads = InMemoryKnowledgeReadStore()
        self.slack_directory = InMemorySlackDirectoryStore()
        self.assistants = InMemoryAssistantStore()
        self.triggers = InMemoryTriggerStore(self.usage)
        self.watches = InMemoryWatchStore(self.triggers)
        self.tasks = InMemoryTaskStore()
        self.google_addresses = InMemoryGoogleAddressStore()
        self.plane = ControlPlane(
            self.agents,
            self.members,
            self.audit,
            source,
            NotionGrantChecker(lambda tenant_id: self.notion),
            audience,
            usage=self.usage,
            budgets=self.budgets,
            clock=self.clock,
            pauses=self.pauses,
            switches=self.switches,
            require_grant_picker=require_grant_picker,
            can_choose_from_notion=picker is not None,
            credentials=credentials,
            tenant_store=tenant_store,
            webhook_tokens=webhook_tokens,
            slack_for=slack_for,
            health=self.health,
            creator_access=creator_access,
            feedback_reads=self.feedback_reads,
            policies=self.policies,
            test_sets=self.test_sets,
            drive=drive,
            google=google,
            calendar=calendar,
            google_addresses=self.google_addresses,
            connector_health=connector_health,
            start_test_run=start_test_run,
            decision_checks=self.decision_checks,
            start_decision_check=start_decision_check,
            rollouts=self.rollouts,
            name_lookup_seconds=name_lookup_seconds,
            knowledge=self.knowledge,
            knowledge_reads=self.knowledge_reads,
            slack_directory=self.slack_directory,
            request_lists=RequestLists(
                lambda tenant_id: self.notion,
                InMemoryExternalWriteStore(self.clock),
                look_interval=0,
            ),
            console_url=console_url,
            assistants=self.assistants,
            findings=self.findings,
            systems=systems,
            triggers_on=triggers_on,
            event_triggers_on=event_triggers_on,
            partners_on=partners_on,
            decisions_on=decisions_on,
            triggers=self.triggers,
            watches=self.watches,
            tasks=self.tasks,
        )
        self.sign_in = SignInConfig(CLIENT_ID, "made-up-client-secret", console_url)
        self.console = Console(self.sign_in, self.slack, self.clock)
        self.app = create_app(
            self.plane,
            source,
            SlackSession(),
            sessions=self.sessions,
            console=self.console,
            picker=picker,
            google_signin=google_signin,
            own_assistant=own_assistant,
            custom_systems=systems is not None,
        )
        self.base_url = console_url
        self._picker = picker

    def picker_state(self):
        """Everything the picker holds, for a test that looks for what must not be kept."""
        p = self._picker
        return None if p is None else (vars(p.sessions), vars(p.oauth), p.config)

    async def seed_members(self) -> None:
        await self.members.add_member(TENANT, ADMIN2, "admin", ROOT)
        await self.members.add_member(TENANT, OWNER, "creator", ROOT)
        await self.members.add_member(TENANT, OTHER, "creator", ROOT)

    def client(self) -> httpx.AsyncClient:
        transport = httpx.ASGITransport(app=self.app)
        return httpx.AsyncClient(transport=transport, base_url=self.base_url)

    async def sign_in_as(
        self, client: httpx.AsyncClient, user: str, team: str = TEAM, begin="/login"
    ):
        """Run the whole sign-in from ``begin``; the client keeps the session cookie. Returns the callback."""
        login = await client.get(begin)
        query = parse_qs(urlsplit(login.headers["location"]).query)
        self.slack.user, self.slack.team = user, team
        self.slack.nonce = query["nonce"][0]
        return await client.get(
            "/auth/slack/callback", params={"code": "made-up-code", "state": query["state"][0]}
        )

    async def signed_in(self, user: str, team: str = TEAM) -> httpx.AsyncClient:
        client = self.client()
        response = await self.sign_in_as(client, user, team)
        assert response.status_code == 303, response.text
        return client


async def access_shown(plane, version: int = 1, agent: str = "it-helper") -> str:
    """The digest an admin's version page carries now, or "none" for a missing version."""
    if await plane.get_version(TENANT, ROOT, agent, version) is None:
        return "none"
    return (await plane.version_review(TENANT, ROOT, agent, version)).diff.access_sha256


@asynccontextmanager
async def using(client: httpx.AsyncClient):
    """Close a client that ``signed_in`` already used."""
    try:
        yield client
    finally:
        await client.aclose()


def csrf_in(page: str) -> str:
    match = re.search(r'name="csrf" value="([^"]+)"', page)
    assert match, "the page carries no CSRF token"
    return match.group(1)


def words_in(markup: str) -> str:
    """What a person reads in a piece of a page: its text, without the tags."""
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", markup)).split())


def without_folds(page: str) -> str:
    """The page without what is folded away, which a reader may never open."""
    return re.sub(r"<details.*?</details>", "", page, flags=re.DOTALL)


def part_in(page: str, part: str) -> str:
    """One section of a page, by its ID, as it reads in plain sight."""
    found = re.search(rf'<section[^>]* id="{part}">(.*?)</section>', without_folds(page), re.DOTALL)
    assert found, f"the page has no part {part}"
    return words_in(found.group(1))


def changes_in(page: str) -> list[tuple[str, str, bool]]:
    """The changes a version's page lists in plain sight: kind, words, marked as more access."""
    found = re.search(r'<ul class="rows changes">(.*?)</ul>', without_folds(page), re.DOTALL)
    rows = re.findall(r"<li>(.*?)</li>", found.group(1), re.DOTALL) if found else []
    said = [re.findall(r"<span[^>]*>(.*?)</span>", row) for row in rows]
    return [(s[0].lower(), words_in(s[1]), "More access" in s[2:]) for s in said]


def forwarded_to(response: httpx.Response) -> str:
    """Where a forwarding page sends the browser: its refresh and its link must agree, and
    neither may be a redirect (browsers check form-action on every redirect hop)."""
    assert response.status_code == 200
    refresh = re.search(r'<meta http-equiv="refresh" content="0; url=([^"]+)">', response.text)
    link = re.search(r'<a class="btn primary" href="([^"]+)">Continue to ', response.text)
    assert refresh, "the page does not move on by itself"
    assert link, "the page has no link to continue by hand"
    assert html.unescape(refresh.group(1)) == html.unescape(link.group(1))
    return html.unescape(refresh.group(1))


def fake_slack_for(slack):
    """An async tenant-to-client factory returning one fake, as the real resolver's shape."""

    async def factory(tenant_id: str):
        return slack

    return factory


def request_id_in(html: str, action: str) -> str:
    form = re.search(rf'<form[^>]*action="{re.escape(action)}".*?</form>', html, re.DOTALL)
    assert form, f"no form posts to {action}"
    token = re.search(r'name="request_id" value="([^"]+)"', form.group(0))
    assert token, f"the form at {action} carries no one-time request token"
    return token.group(1)


async def csrf_token(client: httpx.AsyncClient, tenant: str = TENANT) -> str:
    return csrf_in((await client.get(f"/ui/{tenant}/agents")).text)


def form_headers(origin: str = CONSOLE_URL) -> dict[str, str]:
    return {"Origin": origin}


async def post(client: httpx.AsyncClient, path: str, token: str | None, **fields):
    """A form post from our own page."""
    data = dict(fields)
    if token is not None:
        data["csrf"] = token
    headers = {**form_headers(), "Content-Type": "application/x-www-form-urlencoded"}
    return await client.post(path, content=urlencode(data, doseq=True), headers=headers)
