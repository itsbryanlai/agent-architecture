"""The control-plane API: endpoints, error mapping, the fixed actor and the local-only entry point.

Everything is in memory: the three stores, a fake Notion and a stand-in identity.
"""

import json

import httpx
import pytest

from agentos.agent_store import InMemoryAgentStore
from agentos.audit import InMemoryAuditStore
from agentos.config import TenantsConfig, parse_agents_config
from agentos.control import ControlPlane
from agentos.control_api import (
    ACTOR_VARIABLE,
    MAX_AUDIT_LIMIT,
    LocalOperator,
    check_bind_host,
    check_database_for_bind,
    create_app,
    operator_from_environment,
)
from agentos.grant_checker import NotionGrantChecker
from agentos.members import InMemoryMemberStore
from tests.conftest import (
    DB_ID,
    GLOBEX,
    TENANT,
    default_schema,
    make_fake_notion,
    two_tenant_dicts,
)
from tests.helpers.agents import helper_block
from tests.helpers.console_harness import access_shown
from tests.helpers.control_api import BASE, JSON, StandIn

ROOT = "U_ROOT"  # an admin from the tenant file
ADMIN2 = "U_ADMIN2"
OWNER = "U_OWNER"  # a creator
OTHER = "U_OTHER"  # a creator who owns nothing
OUTSIDER = "U_OUTSIDER"  # no role
OTHER_TENANT = GLOBEX


def quiet_client(app) -> httpx.AsyncClient:
    """Like ``Harness.client`` but an unhandled error is the 500 a caller would see."""
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    return httpx.AsyncClient(transport=transport, base_url=BASE, headers=JSON)


class Harness:
    def __init__(self):
        self.agents = InMemoryAgentStore()
        self.members = InMemoryMemberStore()
        self.audit = InMemoryAuditStore()
        self.notion = make_fake_notion()
        self.identity = StandIn(ROOT)
        acme, globex = two_tenant_dicts()
        acme["admins"] = globex["admins"] = [ROOT]
        self.tenants = TenantsConfig.of(parse_agents_config(acme), parse_agents_config(globex))
        self.plane = ControlPlane(
            self.agents,
            self.members,
            self.audit,
            self.tenants,
            NotionGrantChecker(lambda tenant_id: self.notion),
        )
        self.app = create_app(self.plane, self.tenants, self.identity)

    def as_user(self, user: str) -> "Harness":
        self.identity.user = user
        return self

    def client(self) -> httpx.AsyncClient:
        transport = httpx.ASGITransport(app=self.app)
        return httpx.AsyncClient(transport=transport, base_url=BASE, headers=JSON)

    async def seed_members(self):
        await self.members.add_member(TENANT, ADMIN2, "admin", ROOT)
        await self.members.add_member(TENANT, OWNER, "creator", ROOT)
        await self.members.add_member(TENANT, OTHER, "creator", ROOT)


@pytest.fixture
async def h():
    harness = Harness()
    await harness.seed_members()
    return harness


def t(path: str, tenant: str = TENANT) -> str:
    return f"/tenants/{tenant}{path}"


async def submit(c, agent: str = "it-helper", version: int = 1, **options):
    """Submit as a person who read the version just now; a missing one has no hash to name."""
    read = (await c.get(t(f"/agents/{agent}/versions/{version}"))).json()
    return await c.post(
        t(f"/agents/{agent}/versions/{version}/submit"),
        json={"base_sha256": read.get("base_sha256", "none")},
        **options,
    )


async def published_number(h: Harness, agent: str) -> str:
    now = await h.agents.published(TENANT, agent)
    return "none" if now is None else str(now.version)


async def seen(h: Harness, agent: str = "it-helper", version: int = 1) -> dict:
    """The publish body of an admin who read the version just now: the hash it carries."""
    record = await h.agents.get_version(TENANT, agent, version)
    return {
        "definition_sha256": (record and record.definition_sha256) or "none",
        "acknowledge_widening": True,
        "reviewed_published": await published_number(h, agent),
        "reviewed_access": await access_shown(h.plane, version, agent),
    }


def kinds(h: Harness) -> list[str]:
    return [e.kind for e in h.audit.events if e.tenant_id == TENANT]


async def create_pending(h: Harness, user=OWNER):
    async with h.client() as c:
        h.as_user(user)
        made = await c.post(
            t("/agents"), json={"agent_id": "it-helper", "definition": helper_block()}
        )
        assert made.status_code == 201
        sub = await submit(c, "it-helper", 1)
        assert sub.status_code == 200
    return sub.json()


# --- health and identity ------------------------------------------------------------


async def test_healthz_needs_no_identity_or_tenant(h):
    async with h.client() as c:
        response = await c.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"ok": True}


async def test_me_reports_the_actor_and_the_role(h):
    async with h.client() as c:
        for user, role in [
            (ROOT, "admin"),
            (ADMIN2, "admin"),
            (OWNER, "creator"),
            (OUTSIDER, None),
        ]:
            h.as_user(user)
            response = await c.get(t("/me"))
            assert response.status_code == 200
            assert response.json() == {"user_id": user, "role": role}


async def test_an_unknown_tenant_is_404(h):
    async with h.client() as c:
        for method, path in [
            ("GET", "/me"),
            ("GET", "/agents"),
            ("GET", "/members"),
            ("GET", "/audit"),
        ]:
            response = await c.request(method, t(path, "nope"))
            assert response.status_code == 404, path


# --- agents -------------------------------------------------------------------------


@pytest.fixture
async def api(h):
    """A client of the API, signed in as the creator."""
    async with h.client() as c:
        h.as_user(OWNER)
        yield c


@pytest.fixture
async def draft(h, api):
    """Version 1 of ``it-helper``, created by the creator and still a draft."""
    made = await api.post(
        t("/agents"), json={"agent_id": "it-helper", "definition": helper_block()}
    )
    assert made.status_code == 201
    return made


@pytest.fixture
async def pending(draft, api):
    """Version 1 submitted for review."""
    assert (await submit(api)).status_code == 200


async def test_creating_an_agent_makes_a_draft_listed_with_its_creator(h, api, draft):
    """Fails if a created agent is not a draft version 1, or the list loses its creator."""
    assert draft.json()["status"] == "draft"
    assert draft.json()["version"] == 1
    listed = (await api.get(t("/agents"))).json()
    assert [(a["agent_id"], a["created_by"]) for a in listed] == [("it-helper", OWNER)]
    assert kinds(h) == ["agent_create"]


async def test_editing_a_draft_replaces_its_definition(h, api, draft):
    """Fails if an edit to a draft is not stored, or is not audited."""
    edited = helper_block() | {"actions": []}
    edited["name"] = "IT helper v2"
    read = (await api.get(t("/agents/it-helper/versions/1"))).json()

    put = await api.put(
        t("/agents/it-helper/versions/1"),
        json={"definition": edited, "base_sha256": read["base_sha256"]},
    )

    assert put.status_code == 200
    assert put.json()["definition"]["name"] == "IT helper v2"
    assert kinds(h)[-1] == "agent_edit"


@pytest.mark.parametrize(
    "base, status, reason",
    [({}, 422, "base_sha256"), ({"base_sha256": "0" * 64}, 409, OWNER)],
    ids=["no base", "stale base"],
)
async def test_an_edit_that_does_not_name_the_current_definition_is_refused(
    h, api, draft, base, status, reason
):
    """Fails if an edit is stored or audited without the hash of the definition it was made
    from, or with an old one, or the refusal does not say who changed the draft."""
    before = await h.agents.get_version(TENANT, "it-helper", 1)

    put = await api.put(
        t("/agents/it-helper/versions/1"),
        json={"definition": helper_block() | {"actions": [], "name": "Mine"}, **base},
    )

    assert put.status_code == status
    assert reason in str(put.json().get("problems") or put.json()["changed_by"])
    assert await h.agents.get_version(TENANT, "it-helper", 1) == before
    assert kinds(h) == ["agent_create"]


@pytest.mark.parametrize(
    "body, status",
    [({}, 422), ({"base_sha256": "0" * 64}, 409)],
    ids=["no base", "stale base"],
)
async def test_a_submit_that_does_not_name_the_current_definition_is_refused(
    h, api, draft, body, status
):
    """Fails if a draft can be submitted without the hash of the definition the submitter
    read, or with an old one."""
    sent = await api.post(t("/agents/it-helper/versions/1/submit"), json=body)

    assert sent.status_code == status
    assert (await h.agents.get_version(TENANT, "it-helper", 1)).status == "draft"
    assert kinds(h) == ["agent_create"]


async def test_a_submitted_version_can_be_withdrawn_back_to_a_draft(h, api, draft):
    """Fails if submit does not make a version pending, or withdraw does not return it to draft."""
    assert (await submit(api)).json()["status"] == "pending"
    withdrawn = await api.post(t("/agents/it-helper/versions/1/withdraw"))

    assert withdrawn.json()["status"] == "draft"
    assert kinds(h)[-2:] == ["agent_submit", "agent_withdraw"]


async def test_an_admin_rejecting_a_pending_version_returns_it_to_draft(h, api, pending):
    """Fails if a rejected version stays pending, or the rejection is not audited."""
    h.as_user(ADMIN2)

    rejected = await api.post(t("/agents/it-helper/versions/1/reject"))

    assert rejected.json()["status"] == "draft"
    assert kinds(h)[-1] == "agent_reject"


async def test_an_admin_publishing_a_pending_version_records_who_approved_it(h, api, pending):
    """Fails if publish does not mark the version published by the approving admin, or skips the audit."""
    h.as_user(ADMIN2)

    published = await api.post(
        t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
    )

    assert published.status_code == 200
    assert published.json()["status"] == "published"
    assert published.json()["approved_by"] == ADMIN2
    assert kinds(h)[-2:] == ["agent_publish", "widening_confirm"]


async def test_a_new_draft_takes_the_next_number_and_a_second_request_gets_it_back(h, api, pending):
    """Fails if a new draft reuses a number, a second request makes another or says it did,
    or the version list is not newest first."""
    h.as_user(ADMIN2)
    await api.post(t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1))
    h.as_user(OWNER)

    from_one = await api.post(t("/agents/it-helper/drafts"), json={"from_version": 1})
    latest = await api.post(t("/agents/it-helper/drafts"))

    assert (from_one.status_code, from_one.json()["version"]) == (201, 2)
    assert (latest.status_code, latest.json()["version"]) == (200, 2)
    versions = await api.get(t("/agents/it-helper/versions"))
    assert [v["version"] for v in versions.json()] == [2, 1]
    assert (await api.get(t("/agents/it-helper/versions/1"))).json()["status"] == "published"


async def test_a_new_draft_can_replace_the_open_one_it_names(h, api, pending):
    """Fails if naming the open version does not make a new draft, or naming a version that
    is no longer the open one does."""
    h.as_user(ADMIN2)
    await api.post(t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1))
    open_one = (await api.post(t("/agents/it-helper/drafts"))).json()
    replaces = {"version": open_one["version"], "base_sha256": open_one["base_sha256"]}
    body = {"from_version": 1, "replaces": replaces}

    sent = [await api.post(t("/agents/it-helper/drafts"), json=body) for _ in range(2)]

    assert [r.status_code for r in sent] == [201, 409]
    assert (sent[0].json()["version"], sent[1].json()["changed_by"]) == (3, ADMIN2)
    assert len(await h.agents.versions(TENANT, "it-helper")) == 3


# --- members ------------------------------------------------------------------------


async def test_members_through_the_api(h):
    async with h.client() as c:
        h.as_user(ROOT)
        added = await c.post(t("/members"), json={"user_id": "U_NEW", "role": "creator"})
        assert added.status_code == 201
        listed = await c.get(t("/members"))
        assert {m["user_id"]: m["role"] for m in listed.json()}["U_NEW"] == "creator"
        changed = await c.patch(t("/members/U_NEW"), json={"role": "admin"})
        assert changed.status_code == 200
        assert changed.json() == {"user_id": "U_NEW", "role": "admin"}
        removed = await c.delete(t("/members/U_NEW"))
        assert removed.status_code == 200
        listed = await c.get(t("/members"))
        assert "U_NEW" not in {m["user_id"] for m in listed.json()}
    assert kinds(h) == ["member_add", "member_role", "member_remove"]


# --- error mapping ------------------------------------------------------------------


async def test_a_refusal_by_role_is_403(h):
    async with h.client() as c:
        h.as_user(OUTSIDER)
        assert (await c.get(t("/agents"))).status_code == 403
        assert (await c.get(t("/me"))).status_code == 200
        h.as_user(OWNER)
        assert (await c.get(t("/members"))).status_code == 403
        assert (await c.get(t("/audit"))).status_code == 403
        assert (
            await c.post(t("/members"), json={"user_id": "U_X", "role": "admin"})
        ).status_code == 403
        await create_pending(h)
        assert (
            await c.post(
                t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
            )
        ).status_code == 403
        h.as_user(OTHER)
        assert (await c.post(t("/agents/it-helper/drafts"))).status_code == 403
        # The last admin cannot be demoted: the control plane's Forbidden, not a conflict.
        h.as_user(ROOT)
        await c.delete(t(f"/members/{ADMIN2}"))
        assert (await c.patch(t(f"/members/{ROOT}"), json={"role": "creator"})).status_code == 403


async def test_a_missing_thing_is_404(h):
    async with h.client() as c:
        h.as_user(ROOT)
        assert (await c.get(t("/agents/ghost/versions"))).status_code == 404
        assert (await c.get(t("/agents/ghost/versions/1"))).status_code == 404
        assert (await submit(c, "ghost", 1)).status_code == 404
        assert (await c.post(t("/agents/ghost/drafts"))).status_code == 404
        assert (await c.delete(t("/members/U_GHOST"))).status_code == 404
        assert (await c.patch(t("/members/U_GHOST"), json={"role": "admin"})).status_code == 404
        h.as_user(OWNER)
        assert (await c.post(t("/agents/ghost/drafts"))).status_code == 404
        await create_pending(h)
        assert (await c.get(t("/agents/it-helper/versions/9"))).status_code == 404
        assert (await submit(c, "it-helper", 9)).status_code == 404
        # Another tenant's agent is not visible here (ROOT is an admin of both tenants).
        h.as_user(ROOT)
        assert (await c.get(t("/agents/it-helper/versions", OTHER_TENANT))).status_code == 404


async def test_a_wrong_state_is_409(h):
    async with h.client() as c:
        h.as_user(OWNER)
        body = {"agent_id": "it-helper", "definition": helper_block()}
        assert (await c.post(t("/agents"), json=body)).status_code == 201
        assert (await c.post(t("/agents"), json=body)).status_code == 409
        h.as_user(ROOT)
        assert (
            await c.post(
                t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
            )
        ).status_code == 409
        assert (await c.post(t("/agents/it-helper/versions/1/withdraw"))).status_code == 409
        h.as_user(OWNER)
        await submit(c, "it-helper", 1)
        assert (await submit(c, "it-helper", 1)).status_code == 409
        now = (await c.get(t("/agents/it-helper/versions/1"))).json()
        edit = {
            "definition": helper_block() | {"actions": []},
            "base_sha256": now["base_sha256"],
        }
        assert (await c.put(t("/agents/it-helper/versions/1"), json=edit)).status_code == 409
        h.as_user(ROOT)
        assert (
            await c.post(t("/members"), json={"user_id": OWNER, "role": "admin"})
        ).status_code == 409
        assert (await c.patch(t(f"/members/{OWNER}"), json={"role": "creator"})).status_code == 409


async def test_a_stale_publish_is_409(h):
    await create_pending(h)
    async with h.client() as c:
        h.as_user(ROOT)
        # A second open version, as data from before one open draft per agent may hold.
        await h.agents.create_draft(TENANT, "it-helper", OWNER, from_version=1)
        await submit(c, "it-helper", 2)
        assert (
            await c.post(
                t("/agents/it-helper/versions/2/publish"), json=await seen(h, "it-helper", 2)
            )
        ).status_code == 200
        # Version 1 is still pending but older than the published version 2.
        stale = await c.post(
            t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
        )
        assert stale.status_code == 409


@pytest.mark.parametrize(
    "bad_id",
    ["a/b", "a:b", "it-hеlper", "It-helper", "it_helper", "a", "a" * 41, "1ab", "new"],
    ids=repr,
)
async def test_creating_an_agent_with_an_id_outside_the_pattern_is_refused_and_stores_nothing(
    h, bad_id
):
    """Fails if the API accepts an agent ID with a slash, a colon, a Cyrillic look-alike or any
    other character the pattern excludes, or the one the console's page for a new agent has."""
    async with h.client() as c:
        h.as_user(OWNER)
        response = await c.post(
            t("/agents"), json={"agent_id": bad_id, "definition": helper_block()}
        )
    assert response.status_code == 422
    assert "agent ID" in response.json()["error"]
    assert await h.agents.list_agents(TENANT) == []
    assert kinds(h) == []


async def test_a_creator_cannot_read_an_agent_another_creator_made_but_an_admin_can(h):
    """Fails if the API lists, shows or opens a version of an agent for a creator who did not
    make it, or answers differently from an agent that does not exist."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    async with h.client() as c:
        h.as_user(OTHER)
        assert (await c.get(t("/agents"))).json() == []
        hidden = [
            await c.get(t("/agents/it-helper/versions")),
            await c.get(t("/agents/it-helper/versions/1")),
        ]
        missing = [
            await c.get(t("/agents/nobody/versions")),
            await c.get(t("/agents/nobody/versions/1")),
        ]
        assert [r.status_code for r in hidden] == [r.status_code for r in missing] == [404, 404]
        for user in (OWNER, ROOT):
            h.as_user(user)
            assert [a["agent_id"] for a in (await c.get(t("/agents"))).json()] == ["it-helper"]
            assert (await c.get(t("/agents/it-helper/versions/1"))).status_code == 200


async def test_an_invalid_definition_or_request_is_422_without_echoing_the_input(h):
    async with h.client() as c:
        h.as_user(OWNER)
        bad = helper_block()
        bad["max_steps"] = "many"
        response = await c.post(t("/agents"), json={"agent_id": "it-helper", "definition": bad})
        assert response.status_code == 422
        assert "max_steps" in response.json()["error"]
        missing = await c.post(t("/agents"), json={"agent_id": "it-helper"})
        assert missing.status_code == 422
        junk = await c.post(t("/agents"), json={"agent_id": "junk-id", "definition": "SECRET-TEXT"})
        assert junk.status_code == 422
        assert "SECRET-TEXT" not in junk.text
        h.as_user(ROOT)
        assert (
            await c.post(t("/members"), json={"user_id": "U_X", "role": "owner"})
        ).status_code == 422
        assert (
            await c.post(t("/members"), json={"user_id": " ", "role": "admin"})
        ).status_code == 422
        assert (await c.patch(t(f"/members/{OWNER}"), json={"role": "root"})).status_code == 422
        assert (await c.get(t("/audit?limit=0"))).status_code == 422
        assert (await c.get(t("/audit?before=abc"))).status_code == 422
    assert kinds(h) == []


async def test_an_unexpected_error_is_a_plain_500_without_a_trace(h):
    class Broken(StandIn):
        async def actor(self, request):
            raise RuntimeError("secret detail at /some/path.py")

    app = create_app(h.plane, h.tenants, Broken(ROOT))
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url=BASE, headers=JSON) as c:
        response = await c.get(t("/me"))
    assert response.status_code == 500
    assert response.json() == {"error": "internal error"}


# --- the actor is the runtime's ----------------------------------------------------------


async def test_no_header_query_or_body_field_changes_the_actor(h):
    spoof_headers = {
        "X-Slack-User": ROOT,
        "X-Slack-User-Id": ROOT,
        "X-Forwarded-User": ROOT,
        "X-Actor": ROOT,
        "Authorization": f"Bearer {ROOT}",
        "X-Slack-Team": TENANT,
    }
    async with h.client() as c:
        h.as_user(OUTSIDER)
        me = await c.get(t(f"/me?actor={ROOT}&user_id={ROOT}&as={ROOT}"), headers=spoof_headers)
        assert me.json() == {"user_id": OUTSIDER, "role": None}
        denied = await c.get(t(f"/agents?actor={ROOT}"), headers=spoof_headers)
        assert denied.status_code == 403

        h.as_user(OWNER)
        await create_pending(h)
        # A lifecycle call with an admin's name in the body is still the owner's call.
        body = {"actor": ROOT, "user_id": ROOT, "approver": ROOT}
        publish = await c.post(
            t(f"/agents/it-helper/versions/1/publish?actor={ROOT}"),
            headers=spoof_headers,
            json=body | await seen(h),
        )
        assert publish.status_code == 403
        withdraw = await c.post(
            t("/agents/it-helper/versions/1/withdraw"), headers=spoof_headers, json=body
        )
        assert withdraw.status_code == 200

        # A body that names an actor on a route that reads a body is refused, not obeyed.
        refused = await c.post(
            t("/agents"),
            json={"agent_id": "other", "definition": helper_block(), "actor": ROOT},
        )
        assert refused.status_code == 422
        refused = await c.post(
            t("/members"), json={"user_id": "U_X", "role": "admin"}, headers=spoof_headers
        )
        assert refused.status_code == 403  # the owner's role decides, not the headers

    last = [e for e in h.audit.events if e.kind == "agent_withdraw"][-1]
    assert last.identity == f"user:{OWNER}"
    assert all(e.identity == f"user:{OWNER}" for e in h.audit.events)


async def test_the_local_operator_is_one_fixed_slack_user():
    """Fails if the operator acts as anyone but its one Slack user ID, or accepts a malformed ID."""
    operator = LocalOperator("U0123ABCDEF")
    assert await operator.actor(None) == "U0123ABCDEF"
    for bad in ["", "alice", "u0123", "U 123", "U0123\nX", "@U0123ABC"]:
        with pytest.raises(ValueError):
            LocalOperator(bad)


async def test_the_real_provider_ignores_the_request(h):
    app = create_app(h.plane, h.tenants, LocalOperator("UROOT123"))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url=BASE, headers=JSON) as c:
        response = await c.get(
            t("/me"), headers={"X-Slack-User": ROOT}, params={"actor": ROOT, "user_id": ROOT}
        )
    assert response.json() == {"user_id": "UROOT123", "role": None}


# --- the entry point ----------------------------------------------------------------


@pytest.mark.parametrize(
    "host, accepted",
    [(h, True) for h in ("127.0.0.1", "::1", "localhost")]
    + [
        (h, False)
        for h in (
            "0.0.0.0",
            "::",
            "",
            "192.168.1.20",
            "10.0.0.5",
            "example.com",
            "localhost.example.com",
            "127.0.0.2",
            "LOCALHOST",
        )
    ],
)
def test_only_loopback_hosts_are_accepted_for_binding(host, accepted):
    """Fails if the control API will bind a non-loopback host, or refuses a loopback one."""
    if accepted:
        check_bind_host(host)
        return
    with pytest.raises(SystemExit) as refused:
        check_bind_host(host)
    assert "refusing to listen" in str(refused.value)


def test_it_refuses_to_start_without_an_actor():
    for environ in [{}, {ACTOR_VARIABLE: ""}, {ACTOR_VARIABLE: "   "}]:
        with pytest.raises(SystemExit) as refused:
            operator_from_environment(environ)
        assert ACTOR_VARIABLE in str(refused.value)
    with pytest.raises(SystemExit):
        operator_from_environment({ACTOR_VARIABLE: "not-a-user"})
    assert operator_from_environment({ACTOR_VARIABLE: "U0123ABCDEF"})


# --- grants -------------------------------------------------------------------------


async def test_check_grants_reports_each_grant(h):
    await create_pending(h)
    async with h.client() as c:
        h.as_user(OWNER)
        clean = await c.post(t("/agents/it-helper/versions/1/check-grants"))
        assert clean.status_code == 200
        assert clean.json()["ok"] is True
        [report] = clean.json()["grants"]
        assert report["grant"] == "IT requests"
        assert report["database_id"] == DB_ID
        assert report["ok"] is True and report["reason"] is None

        schema = default_schema()
        schema["Agent request ID"] = {"id": "reqid1", "type": "people"}
        h.notion.set_schema(DB_ID, schema)
        h.as_user(ADMIN2)
        broken = await c.post(t("/agents/it-helper/versions/1/check-grants"))
        assert broken.status_code == 200
        assert broken.json()["ok"] is False
        assert "request_id" in broken.json()["grants"][0]["problems"][0]  # an admin sees the detail


async def test_check_grants_is_for_editors_and_admins(h):
    await create_pending(h)
    async with h.client() as c:
        for user, status in [(OWNER, 200), (ROOT, 200), (OTHER, 403), (OUTSIDER, 403)]:
            h.as_user(user)
            response = await c.post(t("/agents/it-helper/versions/1/check-grants"))
            assert response.status_code == status, user
        h.as_user(ROOT)
        assert (await c.post(t("/agents/it-helper/versions/9/check-grants"))).status_code == 404
        assert (await c.post(t("/agents/ghost/versions/1/check-grants"))).status_code == 404
    # The check only reads.
    assert kinds(h) == ["agent_create", "agent_submit"]


async def test_publish_is_refused_while_a_grant_has_a_problem(h):
    await create_pending(h)
    schema = default_schema()
    schema["Agent request ID"] = {"id": "reqid1", "type": "people"}
    h.notion.set_schema(DB_ID, schema)
    async with h.client() as c:
        h.as_user(ROOT)
        refused = await c.post(
            t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
        )
        assert refused.status_code == 409
        assert refused.json()["grants"][0]["problems"]
        still = await c.get(t("/agents/it-helper/versions/1"))
        assert still.json()["status"] == "pending"
        assert "agent_publish" not in kinds(h)

        h.notion.set_schema(DB_ID, default_schema())
        allowed = await c.post(
            t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
        )
        assert allowed.status_code == 200
        assert allowed.json()["status"] == "published"


async def test_publish_of_a_draft_is_a_state_conflict_before_any_notion_call(h):
    class Exploding:
        async def check(self, tenant_id, agent):
            raise AssertionError("Notion must not be read for a draft")

    plane = ControlPlane(h.agents, h.members, h.audit, h.tenants, Exploding())
    app = create_app(plane, h.tenants, StandIn(ROOT))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url=BASE, headers=JSON
    ) as c:
        await c.post(t("/agents"), json={"agent_id": "it-helper", "definition": helper_block()})
        assert (
            await c.post(
                t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
            )
        ).status_code == 409


async def test_notion_being_unreadable_is_502_and_nothing_is_published(h):
    await create_pending(h)

    class Down:
        async def retrieve_schema(self, database_id):
            raise TimeoutError("boom with a token inside")

    h.notion = Down()
    async with h.client() as c:
        h.as_user(ROOT)
        response = await c.post(
            t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
        )
        assert response.status_code == 502
        assert "token" not in response.text
        status = await c.get(t("/agents/it-helper/versions/1"))
        assert status.json()["status"] == "pending"


async def test_an_agent_without_database_grants_publishes_with_no_notion_call(h):
    definition = helper_block()
    definition["grants"] = {}

    class Exploding:
        async def retrieve_schema(self, database_id):
            raise AssertionError("no database is granted")

    h.notion = Exploding()
    async with h.client() as c:
        h.as_user(OWNER)
        await c.post(t("/agents"), json={"agent_id": "plain", "definition": definition})
        await submit(c, "plain", 1)
        h.as_user(ROOT)
        response = await c.post(
            t("/agents/plain/versions/1/publish"), json=await seen(h, "plain", 1)
        )
    assert response.status_code == 200


# --- retries record once ------------------------------------------------------------


async def test_a_retried_write_with_the_same_key_records_one_audit_event(h):
    async with h.client() as c:
        h.as_user(OWNER)
        key = {"Idempotency-Key": "req-1"}
        body = {"agent_id": "it-helper", "definition": helper_block()}
        first = await c.post(t("/agents"), json=body, headers=key)
        retry = await c.post(t("/agents"), json=body, headers=key)
        assert (first.status_code, retry.status_code) == (201, 409)
        assert kinds(h) == ["agent_create"]

        sent = await submit(c, "it-helper", 1, headers=key)
        again = await submit(c, "it-helper", 1, headers=key)
        assert (sent.status_code, again.status_code) == (200, 409)
        assert kinds(h) == ["agent_create", "agent_submit"]

        h.as_user(ROOT)
        added = await c.post(
            t("/members"), json={"user_id": "U_NEW", "role": "creator"}, headers=key
        )
        added_again = await c.post(
            t("/members"), json={"user_id": "U_NEW", "role": "creator"}, headers=key
        )
        assert (added.status_code, added_again.status_code) == (201, 409)
        assert kinds(h).count("member_add") == 1


async def test_a_key_does_not_hide_a_different_request(h):
    async with h.client() as c:
        h.as_user(ROOT)
        key = {"Idempotency-Key": "same-key"}
        for user in ["U_ONE", "U_TWO"]:
            await c.post(t("/members"), json={"user_id": user, "role": "creator"}, headers=key)
        assert kinds(h).count("member_add") == 2  # a different path or actor is a different request
        await c.delete(t("/members/U_ONE"), headers=key)
        await c.delete(t("/members/U_TWO"), headers=key)
        assert kinds(h).count("member_remove") == 2
        # The same key under another tenant is its own request too.
        await c.post(
            t("/members", OTHER_TENANT), json={"user_id": "U_ONE", "role": "creator"}, headers=key
        )
        assert [e.tenant_id for e in h.audit.events].count(OTHER_TENANT) == 1


async def test_without_a_key_each_write_is_its_own_event(h):
    async with h.client() as c:
        h.as_user(ROOT)
        await c.post(t("/members"), json={"user_id": "U_ONE", "role": "creator"})
        await c.delete(t("/members/U_ONE"))
        await c.post(t("/members"), json={"user_id": "U_ONE", "role": "creator"})
        await c.delete(t("/members/U_ONE"))
    assert kinds(h) == ["member_add", "member_remove", "member_add", "member_remove"]


# --- audit paging -------------------------------------------------------------------


async def add_members(h, count, tenant=TENANT):
    async with h.client() as c:
        h.as_user(ROOT)
        for i in range(count):
            response = await c.post(
                t("/members", tenant), json={"user_id": f"U_M{i:03d}", "role": "creator"}
            )
            assert response.status_code == 201


async def test_audit_is_paged_by_seq_newest_first(h):
    await add_members(h, 5)
    async with h.client() as c:
        h.as_user(ROOT)
        first = (await c.get(t("/audit?limit=2"))).json()
        assert [e["target"] for e in first["events"]] == ["U_M004", "U_M003"]
        assert first["next_before"] == first["events"][-1]["seq"]
        second = (await c.get(t(f"/audit?limit=2&before={first['next_before']}"))).json()
        assert [e["target"] for e in second["events"]] == ["U_M002", "U_M001"]
        last = (await c.get(t(f"/audit?limit=2&before={second['next_before']}"))).json()
        assert [e["target"] for e in last["events"]] == ["U_M000"]
        assert last["next_before"] is None

        # A new event between pages does not shift the next page.
        await c.post(t("/members"), json={"user_id": "U_LATE", "role": "creator"})
        again = (await c.get(t(f"/audit?limit=2&before={first['next_before']}"))).json()
        assert [e["target"] for e in again["events"]] == ["U_M002", "U_M001"]


async def test_audit_limit_is_capped(h):
    await add_members(h, 3)
    async with h.client() as c:
        h.as_user(ROOT)
        response = await c.get(t("/audit?limit=100000"))
        assert response.status_code == 200
        assert len(response.json()["events"]) == 3

    seen = {}

    class Spy(InMemoryAuditStore):
        async def list(self, tenant_id, limit=50, *page):
            seen["limit"] = limit
            return await super().list(tenant_id, limit, *page)

    spy = Spy()
    plane = ControlPlane(
        h.agents, h.members, spy, h.tenants, NotionGrantChecker(lambda t_: h.notion)
    )
    app = create_app(plane, h.tenants, StandIn(ROOT))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url=BASE, headers=JSON
    ) as c:
        await c.get(t("/audit?limit=100000"))
    assert seen["limit"] == MAX_AUDIT_LIMIT


async def test_audit_is_scoped_to_the_tenant_in_the_path(h):
    await add_members(h, 2)
    await add_members(h, 1, OTHER_TENANT)
    async with h.client() as c:
        h.as_user(ROOT)
        acme = (await c.get(t("/audit"))).json()["events"]
        globex = (await c.get(t("/audit", OTHER_TENANT))).json()["events"]
    assert {e["tenant_id"] for e in acme} == {TENANT}
    assert {e["tenant_id"] for e in globex} == {OTHER_TENANT}
    assert len(acme) == 2 and len(globex) == 1
    # A seq from one tenant's page never exposes the other tenant's events.
    async with h.client() as c:
        high = max(e["seq"] for e in globex + acme) + 1
        everything = (await c.get(t(f"/audit?before={high}"))).json()["events"]
    assert {e["tenant_id"] for e in everything} == {TENANT}


async def test_audit_events_hold_ids_and_hashes_only(h):
    await create_pending(h)
    async with h.client() as c:
        h.as_user(ROOT)
        events = (await c.get(t("/audit"))).json()["events"]
    assert {e["kind"] for e in events} == {"agent_create", "agent_submit"}
    text = str(events)
    assert helper_block()["system_prompt"] not in text


# --- a web page in the operator's browser -------------------------------------------


@pytest.mark.parametrize(
    "method, path, content_type, status",
    [
        ("POST", "/agents/it-helper/versions/1/publish", "text/plain", 415),
        ("POST", "/agents/it-helper/versions/1/publish", "application/x-www-form-urlencoded", 415),
        ("POST", "/agents/it-helper/versions/1/publish", "multipart/form-data", 415),
        ("POST", "/agents/it-helper/versions/1/publish", "", 415),
        ("PUT", "/members/U_X", "text/plain", 415),
        ("PATCH", "/members/U_X", "text/plain", 415),
        ("DELETE", "/members/U_X", "text/plain", 415),
        ("POST", "/agents/it-helper/versions/1/publish", "application/json; charset=utf-8", 200),
    ],
)
async def test_a_write_needs_a_json_content_type_and_a_refused_one_changes_nothing(
    h, method, path, content_type, status
):
    """Fails if a write with a non-JSON content type is accepted, or JSON with a charset is refused."""
    await create_pending(h)
    h.as_user(ROOT)
    before = len(h.audit.events)
    body = json.dumps(await seen(h)).encode() if status == 200 else b"{}"
    async with h.client() as c:
        response = await c.request(
            method, t(path), headers={"Content-Type": content_type}, content=body
        )
        assert response.status_code == status
        state = await c.get(t("/agents/it-helper/versions/1"))
    if status == 415:
        assert state.json()["status"] == "pending" and len(h.audit.events) == before
    else:
        assert state.json()["status"] == "published"


async def test_a_foreign_host_is_refused(h):
    async with h.client() as c:
        for host in [
            "evil.example:8100",
            "127.0.0.1:9999",
            "127.0.0.1",
            "localhost",
            "evil.example",
        ]:
            response = await c.get(t("/audit"), headers={"Host": host})
            assert response.status_code == 421, host
            assert host not in response.text
        for host in ["127.0.0.1:8100", "localhost:8100", "[::1]:8100"]:
            assert (await c.get(t("/audit"), headers={"Host": host})).status_code == 200, host


async def test_a_foreign_origin_or_cross_site_fetch_is_refused(h):
    async with h.client() as c:
        for origin in [
            "http://evil.example",
            "http://127.0.0.1:9999",
            "null",
            "https://127.0.0.1:8100",
        ]:
            response = await c.get(t("/audit"), headers={"Origin": origin})
            assert response.status_code == 403, origin
        for site in ["cross-site", "same-site"]:
            response = await c.get(t("/audit"), headers={"Sec-Fetch-Site": site})
            assert response.status_code == 403, site
        navigation = {"Sec-Fetch-Mode": "navigate", "Sec-Fetch-Dest": "document"}
        for site in ["cross-site", "same-site"]:
            for method in (c.get, c.head):
                response = await method(t("/audit"), headers={"Sec-Fetch-Site": site, **navigation})
                assert response.status_code == 403, site
        for site in ["same-origin", "none"]:
            assert (await c.get(t("/audit"), headers={"Sec-Fetch-Site": site})).status_code == 200
        ok = await c.get(t("/audit"), headers={"Origin": "http://localhost:8100"})
        assert ok.status_code == 200


async def test_healthz_is_exempt_from_the_browser_guard(h):
    async with h.client() as c:
        response = await c.get("/healthz", headers={"Host": "anything"})
    assert response.status_code == 200


async def test_the_allowed_port_is_a_parameter(h):
    app = create_app(h.plane, h.tenants, StandIn(ROOT), port=9001)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:9001", headers=JSON
    ) as c:
        assert (await c.get(t("/me"))).status_code == 200
        assert (await c.get(t("/me"), headers={"Host": "127.0.0.1:8100"})).status_code == 421


# --- page grants --------------------------------------------------------------------

PAGE_ID = "99999999-8888-7777-6666-555555555555"


def with_page_grant() -> dict:
    definition = helper_block()
    definition["grants"]["notion"]["pages"] = [{"id": PAGE_ID, "name": "IT wiki"}]
    return definition


async def pending_with_page(h):
    h.as_user(OWNER)
    async with h.client() as c:
        await c.post(t("/agents"), json={"agent_id": "it-helper", "definition": with_page_grant()})
        await submit(c, "it-helper", 1)
    h.as_user(ROOT)


class FailingPages:
    """A Notion whose page reads fail with the given error; databases read normally."""

    def __init__(self, inner, error):
        self._inner, self._error = inner, error

    async def retrieve_page(self, page_id):
        raise self._error

    def __getattr__(self, name):
        return getattr(self._inner, name)


class Status(Exception):
    def __init__(self, status):
        super().__init__("notion error")
        self.status = status


async def test_check_grants_lists_page_grants_after_the_databases(h):
    h.notion.add_free_page(PAGE_ID, "IT wiki")
    await pending_with_page(h)
    async with h.client() as c:
        response = await c.post(t("/agents/it-helper/versions/1/check-grants"))
    body = response.json()
    assert body["ok"] is True
    assert [(g["kind"], g["grant"]) for g in body["grants"]] == [
        ("database", "IT requests"),
        ("page", "IT wiki"),
    ]
    assert body["grants"][1]["database_id"] == PAGE_ID


async def test_a_clean_page_grant_publishes(h):
    h.notion.add_free_page(PAGE_ID, "IT wiki")
    await pending_with_page(h)
    async with h.client() as c:
        response = await c.post(
            t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
        )
    assert response.status_code == 200


async def test_a_trashed_page_grant_refuses_publish(h):
    h.notion.add_free_page(PAGE_ID, "IT wiki", in_trash=True)
    await pending_with_page(h)
    async with h.client() as c:
        response = await c.post(
            t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
        )
        assert response.status_code == 409
        [bad] = [g for g in response.json()["grants"] if g["problems"]]
        assert bad["kind"] == "page" and "trash" in bad["problems"][0]
        status = await c.get(t("/agents/it-helper/versions/1"))
    assert status.json()["status"] == "pending"
    assert "agent_publish" not in kinds(h)


@pytest.mark.parametrize("code", [403, 404, 400])
async def test_an_unreadable_page_refuses_publish(h, code):
    await pending_with_page(h)
    h.notion = FailingPages(h.notion, Status(code))
    async with h.client() as c:
        response = await c.post(
            t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
        )
        assert response.status_code == 409
        assert "cannot be read" in str(response.json()["grants"])
        status = await c.get(t("/agents/it-helper/versions/1"))
    assert status.json()["status"] == "pending"


@pytest.mark.parametrize("error", [Status(503), Status(429), Status(500), TimeoutError("slow")])
async def test_a_transient_page_failure_is_502_and_does_not_publish(h, error):
    await pending_with_page(h)
    h.notion = FailingPages(h.notion, error)
    async with h.client() as c:
        response = await c.post(
            t("/agents/it-helper/versions/1/publish"), json=await seen(h, "it-helper", 1)
        )
        assert response.status_code == 502
        check = await c.post(t("/agents/it-helper/versions/1/check-grants"))
        assert check.status_code == 502
        status = await c.get(t("/agents/it-helper/versions/1"))
    assert status.json()["status"] == "pending"
    assert "agent_publish" not in kinds(h)


# --- a bug is not a Notion outage ---------------------------------------------------


async def test_an_unexpected_error_is_a_plain_500_and_nothing_is_published(h):
    await create_pending(h)
    body = await seen(h)

    class Buggy:
        async def retrieve_schema(self, database_id):
            raise RuntimeError("secret detail inside")

    h.notion = Buggy()
    async with quiet_client(h.app) as c:
        h.as_user(ROOT)
        for path in ("publish", "check-grants"):
            response = await c.post(
                t(f"/agents/it-helper/versions/1/{path}"), json=body if path == "publish" else None
            )
            assert response.status_code == 500
            assert response.json() == {"error": "internal error"}
            assert "secret" not in response.text
        status = await c.get(t("/agents/it-helper/versions/1"))
    assert status.json()["status"] == "pending"
    assert "agent_publish" not in kinds(h)


async def test_a_bug_while_reading_a_page_is_a_500(h):
    await pending_with_page(h)
    body = await seen(h, "it-helper", 1)
    h.notion = FailingPages(h.notion, RuntimeError("secret detail inside"))
    async with quiet_client(h.app) as c:
        response = await c.post(t("/agents/it-helper/versions/1/publish"), json=body)
    assert response.status_code == 500 and "secret" not in response.text


@pytest.mark.parametrize(
    "url",
    [
        "postgresql://agentos_app:agentos_app@db:5432/agentos",
        "postgresql://agentos_app@db:5432/agentos",
        "postgresql://agentos_app:@db:5432/agentos",
        "host=db dbname=agentos user=agentos_app",
    ],
    ids=["default", "no-password", "empty-password", "conninfo-no-password"],
)
def test_a_public_bind_is_refused_with_a_development_database_password(url):
    """Fails if the console listens beyond loopback while the database password is a default."""
    with pytest.raises(SystemExit) as refused:
        check_database_for_bind("0.0.0.0", url)
    assert "AGENTOS_DATABASE_URL" in str(refused.value)


@pytest.mark.parametrize(
    ("host", "url"),
    [
        ("0.0.0.0", "postgresql://agentos_app:s3cret-value@db:5432/agentos"),
        ("127.0.0.1", "postgresql://agentos_app:agentos_app@localhost:55432/agentos"),
    ],
    ids=["public-with-own-password", "loopback-with-default"],
)
def test_the_database_check_passes_when_it_is_safe(host, url):
    """Fails if the check refuses a loopback bind or a deployment-specific password."""
    check_database_for_bind(host, url)
