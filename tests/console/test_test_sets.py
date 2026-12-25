"""Creator test sets through the console: roles, validation, runs, the submit view,
and the feedback page's "Make a test case". Everything is in memory."""

import copy
import html
import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from agentos import ids
from agentos.agent_store import AgentStoreError, InMemoryAgentStore
from agentos.audit import InMemoryAuditStore, canonical_sha256
from agentos.connectors.notion import normalize_id
from agentos.control import ControlPlane, Forbidden
from agentos.drive_connections import InMemoryDriveConnectionStore
from agentos.grant_checker import NotionGrantChecker
from agentos.grant_picks import GrantNotPicked, PickedObject
from agentos.members import InMemoryMemberStore
from agentos.models import NO_ANSWER, AuditEvent
from agentos.test_sets import (
    CITE,
    DID_NOT_REFUSE,
    ERROR,
    FAIL,
    FAILED,
    HAND_OFF,
    PASS,
    REFUSE,
    RUN_LIMIT,
    RUNNING,
    SOURCE_NOT_CITED,
    WRITE,
    CaseResult,
    InMemoryTestSetStore,
    TestRun,
    TestSetError,
    case_set_sha256,
    run_definition_sha256,
)
from agentos.usage import utcnow
from tests.conftest import DB_ID, ROOT_A, TENANT, make_fake_notion
from tests.helpers.agents import edit_now, helper_block, make_published
from tests.helpers.console_harness import (
    ADMIN2,
    CONSOLE_URL,
    OTHER,
    OWNER,
    ROOT,
    Clock,
    ConsoleHarness,
    csrf_in,
    part_in,
    post,
    using,
    words_in,
)
from tests.helpers.control_plane_tenants import tenants
from tests.helpers.drive import (
    DRIVE_DOC,
    DRIVE_FOLDER,
    DRIVE_SECTION,
    DRIVE_SHARED,
    DRIVE_SHEET,
    DRIVE_TEMPLATE,
    SHEET_TAB,
    TEMPLATE_FOLDER,
    add_roster_sheet,
    add_section_doc,
    add_template_tree,
    make_drive_google,
    section_grant_block,
    sheet_grant_block,
    template_grant_block,
)

UI = f"/ui/{TENANT}"
VERSION = f"{UI}/agents/it-helper/versions/1"
FEEDBACK = f"{UI}/agents/it-helper/feedback"
OUTSIDER = "U_OUTSIDER"
# A question that should have been answered, where the agent drafted a write instead.
DRAFTED_INSTEAD = CaseResult(
    "k2", FAIL, SOURCE_NOT_CITED, tool="create_doc_from_template", target="not-in-this-draft"
)


class Starter:
    """Records the runs the plane asks to start, and the page each is given; a fake for the Temporal starter."""

    def __init__(self):
        self.started: list[tuple[str, str]] = []
        self.pages: list[str] = []

    async def __call__(self, tenant_id: str, run_id: str, page_url: str) -> None:
        self.started.append((tenant_id, run_id))
        self.pages.append(page_url)


async def make_plane(starter=None, require_grant_picker=False, clock=utcnow):
    agents, members, audit = InMemoryAgentStore(), InMemoryMemberStore(), InMemoryAuditStore()
    await members.add_member(TENANT, ADMIN2, "admin", ROOT)
    await members.add_member(TENANT, OWNER, "creator", ROOT)
    await members.add_member(TENANT, OTHER, "creator", ROOT)
    sets = InMemoryTestSetStore(clock)
    plane = ControlPlane(
        agents,
        members,
        audit,
        tenants(ROOT),
        NotionGrantChecker(lambda tenant_id: make_fake_notion()),
        test_sets=sets,
        start_test_run=starter,
        require_grant_picker=require_grant_picker,
        clock=clock,
    )
    return plane, agents, sets, audit


def granting_block() -> dict:
    """it-helper with a page grant, a Drive file grant, a Drive sheet grant and a specialist,
    so every expectation has a valid target."""
    block = helper_block()
    block["grants"]["notion"]["pages"] = [{"id": ROOT_A, "name": "IT wiki"}]
    block["grants"]["drive"] = {
        "folders": [{"id": DRIVE_FOLDER, "name": "Team folder"}],
        "shared_drives": [{"id": DRIVE_SHARED, "name": "Team drive"}],
        "files": [{"id": DRIVE_DOC, "name": "Guide"}],
        "sheets": [sheet_grant_block()],
        "templates": [template_grant_block()],
        "sections": [section_grant_block()],
    }
    block["specialists"] = ["hr-helper"]
    return block


@pytest.mark.parametrize(
    ("actor", "allowed"),
    [(OWNER, True), (OTHER, False), (ADMIN2, True), (OUTSIDER, False)],
    ids=["the creator", "another creator", "an admin", "no role"],
)
async def test_only_the_agents_creator_and_admins_may_change_cases_or_run_them(actor, allowed):
    """Fails if another creator or a person with no role can add a case or start a run."""
    starter = Starter()
    plane, _, _, _ = await make_plane(starter)
    await plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    if allowed:
        await plane.add_test_case(TENANT, actor, "it-helper", 1, "q", REFUSE)
        run = await plane.run_tests(TENANT, actor, "it-helper", 1)
        assert starter.started == [(TENANT, run.run_id)]
    else:
        with pytest.raises(Forbidden):
            await plane.add_test_case(TENANT, actor, "it-helper", 1, "q", REFUSE)
        await plane.add_test_case(TENANT, OWNER, "it-helper", 1, "q", REFUSE)
        with pytest.raises(Forbidden):
            await plane.run_tests(TENANT, actor, "it-helper", 1)
        assert starter.started == []


@pytest.mark.parametrize(
    ("question", "expect", "target", "accepted"),
    [
        ("", REFUSE, "", False),
        ("   ", REFUSE, "", False),
        ("q" * 2001, REFUSE, "", False),
        ("q" * 2000, REFUSE, "", True),
        ("q", "bogus", "", False),
        ("q", "", "", True),
        ("q", REFUSE, "ignored", True),
        ("q", CITE, "", False),
        ("q", CITE, ROOT_A, True),
        ("q", CITE, DB_ID, False),
        ("q", CITE, DRIVE_DOC, True),
        ("q", CITE, DRIVE_TEMPLATE, False),
        ("q", CITE, DRIVE_SECTION, True),
        ("q", CITE, DRIVE_FOLDER, True),
        ("q", CITE, DRIVE_SHARED, True),
        ("q", CITE, "drive-folder-9999", False),
        ("q", WRITE, DB_ID, True),
        ("q", WRITE, ROOT_A, False),
        ("q", WRITE, DRIVE_DOC, True),
        ("q", WRITE, DRIVE_SHEET, True),
        ("q", WRITE, DRIVE_TEMPLATE, True),
        ("q", WRITE, DRIVE_SECTION, True),
        ("q", WRITE, "drive-file-9999", False),
        ("q", HAND_OFF, "hr-helper", True),
        ("q", HAND_OFF, "plain", False),
    ],
    ids=[
        "empty question",
        "blank question",
        "too long",
        "at the limit",
        "unknown kind",
        "unset expectation",
        "refuse ignores target",
        "cite without target",
        "cite granted page",
        "cite a database",
        "cite granted Drive file",
        "cite a Drive template",
        "cite granted Drive section",
        "cite granted Drive folder",
        "cite granted shared drive",
        "cite an ungranted Drive folder",
        "write granted database",
        "write a page",
        "write granted Drive file",
        "write granted Drive sheet",
        "write granted Drive template",
        "write granted Drive section",
        "write an ungranted Drive file",
        "hand-off listed specialist",
        "hand-off unlisted agent",
    ],
)
async def test_a_case_needs_a_question_and_a_target_the_draft_grants(
    question, expect, target, accepted
):
    """Fails if a case accepts a bad question or kind, or a target this draft does not grant or list."""
    plane, _, sets, _ = await make_plane()
    await plane.add_agent(TENANT, OWNER, "it-helper", granting_block())
    if accepted:
        case = await plane.add_test_case(TENANT, OWNER, "it-helper", 1, question, expect, target)
        stored = (await sets.cases(TENANT, "it-helper", 1))[0]
        assert stored.case_id == case.case_id
        if expect == CITE:
            drive_targets = (DRIVE_DOC, DRIVE_SECTION, DRIVE_FOLDER, DRIVE_SHARED)
            assert stored.target == (target if target in drive_targets else normalize_id(ROOT_A))
        if expect == REFUSE:
            assert stored.target == ""
        if expect == WRITE and target in (DRIVE_DOC, DRIVE_SHEET, DRIVE_TEMPLATE, DRIVE_SECTION):
            assert stored.target == target
    else:
        with pytest.raises(TestSetError):
            await plane.add_test_case(TENANT, OWNER, "it-helper", 1, question, expect, target)
        assert await sets.cases(TENANT, "it-helper", 1) == []


@pytest.mark.parametrize("state", ["no cases", "unset", "pending", "no starter", "ready"])
async def test_a_run_needs_a_draft_with_chosen_cases(state):
    """Fails if a run starts without cases, with an unset expectation, on a non-draft, or with no starter."""
    starter = None if state == "no starter" else Starter()
    plane, _, _, audit = await make_plane(starter)
    await plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    if state != "no cases":
        await plane.add_test_case(
            TENANT, OWNER, "it-helper", 1, "q", "" if state == "unset" else REFUSE
        )
    if state == "pending":
        await plane.submit_version(TENANT, OWNER, "it-helper", 1)
    if state == "ready":
        run = await plane.run_tests(TENANT, OWNER, "it-helper", 1)
        assert run.status == RUNNING
        assert starter.started == [(TENANT, run.run_id)]
        assert [e.kind for e in audit.events] == ["agent_create", "test_case", "test_run"]
    else:
        # A non-draft is the store's own refusal; the rest are the test-set rules'.
        refusal = AgentStoreError if state == "pending" else TestSetError
        with pytest.raises(refusal):
            await plane.run_tests(TENANT, OWNER, "it-helper", 1)
        assert (starter.started if starter is not None else []) == []


@pytest.mark.parametrize("picked", [False, True], ids=["not picked", "picked"])
async def test_a_run_needs_a_new_grant_picked_as_a_submit_does(picked):
    """Fails if a run reads with a grant new since the published version that the creator did not choose from their Notion."""
    starter = Starter()
    plane, _, _, _ = await make_plane(starter, require_grant_picker=True)
    await plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await plane.add_test_case(TENANT, OWNER, "it-helper", 1, "q", REFUSE)
    if picked:
        await plane.record_grant_picks(
            TENANT, OWNER, "it-helper", 1, [PickedObject(DB_ID, "database")]
        )
        run = await plane.run_tests(TENANT, OWNER, "it-helper", 1)
        assert starter.started == [(TENANT, run.run_id)]
    else:
        with pytest.raises(GrantNotPicked, match="run the tests again"):
            await plane.run_tests(TENANT, OWNER, "it-helper", 1)
        assert starter.started == []


@pytest.mark.parametrize(
    "retry", ["new click", "same request"], ids=["double click", "same request_id"]
)
async def test_one_run_of_a_version_at_a_time_and_a_retry_returns_the_same_run(retry):
    """Fails if a second start while a run is going makes another run, or a retry with the same request ID returns a different one."""
    starter = Starter()
    plane, _, sets, _ = await make_plane(starter)
    await plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await plane.add_test_case(TENANT, OWNER, "it-helper", 1, "q", REFUSE)
    first = await plane.run_tests(TENANT, OWNER, "it-helper", 1, request_id="req-1")
    if retry == "new click":
        with pytest.raises(TestSetError, match="A test run is already going on this version"):
            await plane.run_tests(TENANT, OWNER, "it-helper", 1)
    else:
        again = await plane.run_tests(TENANT, OWNER, "it-helper", 1, request_id="req-1")
        assert again.run_id == first.run_id
    # The second call is over (the settle point): one workflow start, one run row.
    assert starter.started == [(TENANT, first.run_id)]
    assert (await sets.latest_run(TENANT, "it-helper", 1)).run_id == first.run_id


@pytest.mark.parametrize(
    ("age", "stale"),
    [
        (RUN_LIMIT + timedelta(minutes=11), True),
        (timedelta(minutes=5), False),
    ],
    ids=["outlived the limit", "still within the limit"],
)
async def test_a_run_that_outlived_its_limit_is_closed_so_the_version_can_run_again(age, stale):
    """Fails if a running row older than the run limit still blocks a new run, or a fresh running row stops blocking one."""
    clock = Clock()
    starter = Starter()
    plane, _, sets, _ = await make_plane(starter, clock=clock)
    await plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await plane.add_test_case(TENANT, OWNER, "it-helper", 1, "q", REFUSE)
    first = await plane.run_tests(TENANT, OWNER, "it-helper", 1)
    clock.advance(seconds=age.total_seconds())
    if stale:
        second = await plane.run_tests(TENANT, OWNER, "it-helper", 1)
        assert second.run_id != first.run_id
        assert (await sets.get_run(TENANT, first.run_id)).status == FAILED
        assert starter.started == [(TENANT, first.run_id), (TENANT, second.run_id)]
    else:
        with pytest.raises(TestSetError, match="A test run is already going on this version"):
            await plane.run_tests(TENANT, OWNER, "it-helper", 1)
        assert starter.started == [(TENANT, first.run_id)]


async def test_a_new_draft_carries_the_source_versions_cases():
    """Fails if a new draft does not carry the cases of the version it was copied from."""
    plane, _, sets, _ = await make_plane()
    await plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await plane.add_test_case(TENANT, OWNER, "it-helper", 1, "q one", REFUSE)
    await plane.submit_version(TENANT, OWNER, "it-helper", 1)
    await plane.publish_version(TENANT, ROOT, "it-helper", 1)

    draft = await plane.new_draft(TENANT, OWNER, "it-helper")
    assert draft.version == 2
    assert [(c.question, c.expect) for c in await sets.cases(TENANT, "it-helper", 2)] == [
        ("q one", REFUSE)
    ]

    await plane.add_test_case(TENANT, OWNER, "it-helper", 2, "q two", REFUSE)
    await plane.submit_version(TENANT, OWNER, "it-helper", 2)
    await plane.publish_version(TENANT, ROOT, "it-helper", 2)
    older = await plane.new_draft(TENANT, OWNER, "it-helper", from_version=1)
    assert [c.question for c in await sets.cases(TENANT, "it-helper", older.version)] == ["q one"]


# --- the console pages ---------------------------------------------------------------


@pytest.fixture
async def h():
    harness = ConsoleHarness()
    await harness.seed_members()
    return harness


async def make_pending(h):
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)


async def seed_run(h, definition_sha256: str, second=None):
    run = TestRun(
        TENANT,
        ids.test_run_id(TENANT, "r1"),
        "it-helper",
        1,
        RUNNING,
        OWNER,
        definition_sha256,
        case_set_sha256(await h.test_sets.cases(TENANT, "it-helper", 1)),
    )
    await h.test_sets.start_run(TENANT, run)
    await h.test_sets.finish_run(
        TENANT,
        run.run_id,
        [CaseResult("k1", PASS), second or DRAFTED_INSTEAD],
        Decimal("0.05"),
    )


@pytest.mark.parametrize("state", ["none", "fresh", "stale", "cases"])
async def test_the_submit_view_shows_the_latest_run_and_warns_when_missing_or_stale(h, state):
    """Fails if the approving admin's pending view hides the latest run, or misses the no-run or stale warning."""
    await make_pending(h)
    record = await h.agents.get_version(TENANT, "it-helper", 1)
    if state != "none":
        await seed_run(h, run_definition_sha256(record.agent()))
    if state == "stale":
        await h.plane.withdraw_version(TENANT, OWNER, "it-helper", 1)
        block = helper_block() | {"actions": []}
        block["system_prompt"] = "Edited after the run."
        await edit_now(h.plane, OWNER, 1, block)
        await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    if state == "cases":
        # The definition is untouched; only the case set changes after the run.
        await h.plane.withdraw_version(TENANT, OWNER, "it-helper", 1)
        await h.plane.add_test_case(TENANT, OWNER, "it-helper", 1, "a new question", REFUSE)
        await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    c = await h.signed_in(ADMIN2)
    async with using(c):
        page = (await c.get(VERSION)).text
    if state == "none":
        assert "This version has no test run yet" in page
    else:
        assert "1 passed" in page and "1 failed" in page
        assert "The expected source was not cited." in page
        assert "What it did: Create Docs from a template (something else)." in page
        assert "not-in-this-draft" not in page
        assert ("The draft or its test cases changed after its last test run" in page) is (
            state in ("stale", "cases")
        )


@pytest.mark.parametrize(
    ("second", "edited", "said"),
    [
        (None, False, ["There is no test run yet."]),
        (CaseResult("k2", FAIL), False, ["Test questions: 1 failed."]),
        (CaseResult("k2", ERROR), False, ["Test questions: 1 did not finish."]),
        (CaseResult("k2", PASS), True, ["changed after its last test run"]),
        (CaseResult("k2", FAIL), True, ["1 failed.", "changed after its last test run"]),
        (CaseResult("k2", PASS), False, []),
    ],
    ids=["no run", "failed", "errored", "stale", "failed and stale", "all passed"],
)
async def test_the_publish_button_repeats_what_the_tests_left_open(h, second, edited, said):
    """Fails if an approver who jumps to the publish button is not told there that tests
    failed, did not finish, are older than the version or were never run, or is warned when
    all passed."""
    await make_pending(h)
    if second is not None:
        record = await h.agents.get_version(TENANT, "it-helper", 1)
        sha = "of an older draft" if edited else run_definition_sha256(record.agent())
        await seed_run(h, sha, second)
    c = await h.signed_in(ADMIN2)
    async with using(c):
        finish = part_in((await c.get(VERSION)).text, "finish")
    assert ("See the test questions" in finish) is bool(said)
    assert [words for words in said if words not in finish] == []


PAGE_KEY, LIST_KEY = normalize_id(ROOT_A), normalize_id(DB_ID)


def options_in(form: str) -> dict[str, dict[str, str]]:
    """What a form's select offers: group label -> value -> words. "" holds those in no group."""
    found: dict[str, dict[str, str]] = {"": {}}
    group = ""
    for label, end, value, words in re.findall(
        r'<optgroup label="([^"]*)">|(</optgroup>)|<option value="([^"]*)"[^>]*>(.*?)</option>',
        form,
    ):
        if label or end:
            group = label
        else:
            found.setdefault(group, {})[html.unescape(value)] = html.unescape(words)
    return found


def form_in(page: str, action: str) -> str:
    """One form of the page, by the end of its address, or "" when the page has none."""
    found = re.search(rf'<form[^>]* action="[^"]*{action}".*?</form>', page, re.DOTALL)
    return found.group(0) if found else ""


def chosen_in(form: str) -> list[str]:
    return re.findall(r"<option [^>]*selected[^>]*>(.*?)</option>", form)


def pages_twice_and_twins(block: dict) -> None:
    block["grants"]["notion"]["pages"].append({"id": PAGE_KEY, "name": "IT wiki"})
    block["grants"]["drive"] = {
        "folders": [
            {"id": "drive-guides-one", "name": "Guides"},
            {"id": "drive-guides-two", "name": "guides"},
        ]
    }


def only_reads(block: dict) -> None:
    block["actions"] = ["search_items"]


def older_without_a_list(block: dict) -> None:
    del block["actions"]
    block["grants"]["drive"] = {}


ANSWER = {
    f"cite:{PAGE_KEY}": "IT wiki",
    f"cite:{DRIVE_FOLDER}": "Team folder",
    f"cite:{DRIVE_DOC}": "Guide",
    f"cite:{DRIVE_SHARED}": "Team drive",
    f"cite:{DRIVE_SHEET}": "Roster",
    f"cite:{DRIVE_SECTION}": "VPN guide",
}
DRAFT_TO = {
    f"write:{LIST_KEY}": "IT requests",
    f"write:{DRIVE_DOC}": "Guide",
    f"write:{DRIVE_SHEET}": "Roster",
    f"write:{DRIVE_TEMPLATE}": "Offer template",
    f"write:{DRIVE_SECTION}": "VPN guide",
}
OVER_TO = {"hand_off:hr-helper": "HR helper", "hand_off:never-on": "never-on"}


@pytest.mark.parametrize(
    ("change", "groups"),
    [
        (None, {"Answer from": ANSWER, "Draft a change to": DRAFT_TO, "Hand over to": OVER_TO}),
        (
            pages_twice_and_twins,
            {
                "Answer from": {
                    f"cite:{PAGE_KEY}": "IT wiki",
                    "cite:drive-guides-one": "Guides (ID drive-guides-one)",
                    "cite:drive-guides-two": "guides (ID drive-guides-two)",
                },
                "Draft a change to": {f"write:{LIST_KEY}": "IT requests"},
                "Hand over to": OVER_TO,
            },
        ),
        (only_reads, {"Answer from": ANSWER, "Hand over to": OVER_TO}),
        (
            older_without_a_list,
            {
                "Answer from": {f"cite:{PAGE_KEY}": "IT wiki"},
                "Draft a change to": {f"write:{LIST_KEY}": "IT requests"},
                "Hand over to": OVER_TO,
            },
        ),
    ],
    ids=["every kind", "granted twice and same names", "no write action", "no actions list"],
)
async def test_a_question_offers_by_name_only_what_the_draft_can_do(h, change, groups):
    """Fails if the select leaves out, or offers, something the draft can or cannot do, or two
    choices read the same."""
    await make_published(h.agents, "hr-helper", helper_block() | {"name": "HR helper"})
    block = granting_block() | {
        "specialists": ["hr-helper", "never-on"],
        "actions": ["create_item"],
    }
    if change is not None:
        change(block)
    # Straight into the store: the console gives every definition a list of actions.
    await h.agents.create_agent(TENANT, "it-helper", block, OWNER)
    c = await h.signed_in(OWNER)
    async with using(c):
        page = (await c.get(VERSION)).text

    offered = options_in(form_in(page, "/test-cases"))
    assert offered == {"": {"": "Choose later", "refuse": "Refuse"}} | groups


@pytest.mark.parametrize(
    ("choice", "said"),
    [
        (f"cite:{DRIVE_DOC}", "It should answer from Guide."),
        (f"write:{LIST_KEY}", "It should draft a change to IT requests."),
    ],
    ids=["a Drive file", "a Notion list"],
)
async def test_a_chosen_target_is_kept_and_shown_by_its_name(h, choice, said):
    """Fails if choosing a target by name is not saved, or its question shows an ID."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", granting_block())
    c = await h.signed_in(OWNER)
    async with using(c):
        token = csrf_in((await c.get(VERSION)).text)
        added = await post(
            c, f"{VERSION}/test-cases", token, question="How do I get a laptop?", expect=choice
        )
        assert added.headers["location"] == f"{VERSION}?done=case-added#tests"
        tests = part_in((await c.get(added.headers["location"])).text, "tests")

    assert tests.startswith("Test questions Question added.")
    assert f"How do I get a laptop? {said}" in tests


async def without_the_page(h) -> None:
    """Take the Notion page out of the draft, as another tab would."""
    record = await h.agents.get_version(TENANT, "it-helper", 1)
    definition = copy.deepcopy(record.definition)
    definition["grants"]["notion"]["pages"] = []
    await edit_now(h.plane, OWNER, 1, definition)


@pytest.mark.parametrize("form", ["the form that adds one", "a question's own form"])
async def test_a_choice_that_vanished_is_refused_beside_its_form_until_another_is_made(h, form):
    """Fails if a refusal loses the question, is shown away from its form, names an ID, or
    leaves the select on a choice that saves something the person did not choose."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", granting_block())
    fields = {"question": "How do I reset my VPN?"}
    path = "/test-cases"
    if form == "a question's own form":
        case = await h.plane.add_test_case(TENANT, OWNER, "it-helper", 1, fields.pop("question"))
        path = f"/test-cases/{case.case_id}/expect"
    before = await h.test_sets.cases(TENANT, "it-helper", 1)
    await without_the_page(h)
    c = await h.signed_in(OWNER)
    async with using(c):
        token = csrf_in((await c.get(VERSION)).text)
        choice = f"cite:{PAGE_KEY}"
        for _ in range(2):
            refused = await post(c, VERSION + path, token, expect=choice, **fields)
            shown = form_in(refused.text, path)
            assert refused.status_code == 409
            assert re.findall(r'<p class="error"[^>]*>(.*?)</p>', refused.text) == [
                "This draft no longer has what you chose. Choose again what the agent should do."
            ]
            assert '<p class="error"' in shown
            assert re.search(r"<select[^>]* autofocus", shown)
            assert chosen_in(shown) == ["No longer in this draft"]
            assert all(f">{typed}</textarea>" in shown for typed in fields.values())
            assert PAGE_KEY not in refused.text
            choice = re.search(r'<option value="([^"]*)" selected>', shown).group(1)

    assert await h.test_sets.cases(TENANT, "it-helper", 1) == before


async def test_a_question_whose_target_is_gone_can_be_pointed_elsewhere(h):
    """Fails if a question about something the draft lost shows its ID, or can't be given
    another target."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", granting_block())
    case = await h.plane.add_test_case(TENANT, OWNER, "it-helper", 1, "How?", "cite", ROOT_A)
    await without_the_page(h)
    path = f"/test-cases/{case.case_id}/expect"
    c = await h.signed_in(OWNER)
    async with using(c):
        page = (await c.get(VERSION)).text
        assert "It should answer from something this draft no longer has." in page
        assert PAGE_KEY not in part_in(page, "tests")
        assert f"cite:{DRIVE_DOC}" in options_in(form_in(page, path))["Answer from"]
        saved = await post(c, VERSION + path, csrf_in(page), expect=f"cite:{DRIVE_DOC}")
        page = (await c.get(saved.headers["location"])).text

    assert "How? It should answer from Guide." in part_in(page, "tests")
    assert form_in(page, path) == ""


SCRIPT = {"X-Fragment": "yes"}


@pytest.fixture
async def going():
    """A console where a run of 25 questions is going, and that run."""
    h = ConsoleHarness(start_test_run=Starter())
    await h.seed_members()
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    for n in range(25):
        await h.plane.add_test_case(TENANT, OWNER, "it-helper", 1, f"question {n}", REFUSE)
    return h, await h.plane.run_tests(TENANT, OWNER, "it-helper", 1)


async def test_the_page_can_ask_for_the_result_of_every_question(going):
    """Fails if a question on another page of the list, or left out by a search, has no result
    to fill in, or the counts are not those of the run so far."""
    h, run = going
    cases = await h.test_sets.cases(TENANT, "it-helper", 1)
    failed = CaseResult(cases[24].case_id, FAIL, DID_NOT_REFUSE)
    passed = [CaseResult(c.case_id, PASS) for c in cases[1:24]]
    await h.test_sets.save_progress(TENANT, run.run_id, [*passed, failed])
    c = await h.signed_in(OWNER)
    async with using(c):
        news = (await c.get(f"{VERSION}/test-run?q=question+3", headers=SCRIPT)).text

    rows = re.findall(r'<div data-case="([^"]*)">(.*?)\n', news)
    assert {case_id: words_in(row) for case_id, row in rows} == {
        cases[0].case_id: "",
        **{r.case_id: "Passed" for r in passed},
        failed.case_id: "The agent did not refuse. Failed",
    }
    assert "Checked 24 of 25 · 23 passed · 1 failed" in words_in(news)
    assert 'data-running="yes"' in news


@pytest.mark.parametrize(
    ("change", "said", "running"),
    [
        (None, "Checked 0 of 25 ·", "yes"),
        ("another question", "Checked 0 ·", "yes"),
        ("past the limit", "This run did not finish.", "no"),
    ],
)
async def test_an_open_page_learns_how_far_the_run_is_and_when_to_stop(
    going, change, said, running
):
    """Fails if a run that died is asked about for ever, or questions added since are counted
    as part of it."""
    h, _ = going
    if change == "another question":
        await h.plane.add_test_case(TENANT, OWNER, "it-helper", 1, "one more", REFUSE)
    if change == "past the limit":
        h.clock.advance(seconds=(RUN_LIMIT + timedelta(minutes=11)).total_seconds())
    c = await h.signed_in(OWNER)
    async with using(c):
        news = (await c.get(f"{VERSION}/test-run", headers=SCRIPT)).text

    assert said in words_in(news)
    assert f'data-running="{running}"' in news


async def test_signing_in_again_leads_back_to_the_page_not_to_its_news(going):
    """Fails if the sign-in after an ended session lands on the address the script asks."""
    h, _ = going
    c = await h.signed_in(OWNER)
    async with using(c):
        c.cookies.clear()
        ended = await c.get(f"{VERSION}/test-run", headers=SCRIPT)
        way_back = html.unescape(re.search(r'<a href="(/login[^"]*)"', ended.text)[1])
        back = await h.sign_in_as(c, OWNER, begin=way_back)

    assert ended.status_code == 401
    assert back.headers["location"] == VERSION


async def test_a_second_run_tests_is_refused_beside_the_button():
    """Fails if the refusal stands away from the button, the button still offers a run, or the
    run that is going was not given the address of its page."""
    starter = Starter()
    h = ConsoleHarness(start_test_run=starter)
    await h.seed_members()
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await h.plane.add_test_case(TENANT, OWNER, "it-helper", 1, "q", REFUSE)
    c = await h.signed_in(OWNER)
    async with using(c):
        token = csrf_in((await c.get(VERSION)).text)
        await post(c, f"{VERSION}/test-run", token)
        refused = await post(c, f"{VERSION}/test-run", token)

    assert refused.status_code == 409
    assert re.findall(r'<p class="error"[^>]*>(.*?)</p>', refused.text) == [
        "A test run is already going on this version"
    ]
    assert "A test run is already going on this version Run tests" in part_in(refused.text, "tests")
    assert re.search(r"<button[^>]* disabled>Run tests", refused.text)
    assert starter.pages == [f"{CONSOLE_URL}{VERSION}#tests"]


def edit_prompt(definition: dict) -> None:
    definition["system_prompt"] = "Edited after the run."


def edit_model_steps(definition: dict) -> None:
    definition["max_steps"] += 1


def repoint_template(definition: dict) -> None:
    definition["grants"]["drive"]["templates"][0]["folder_id"] = DRIVE_FOLDER


def drop_section(definition: dict) -> None:
    definition["grants"]["drive"]["sections"] = []


@pytest.mark.parametrize(
    ("edit", "stale"),
    [
        (None, False),
        (edit_prompt, True),
        (edit_model_steps, True),
        (repoint_template, True),
        (drop_section, True),
    ],
    ids=["submit only", "prompt", "max steps", "grant pointed elsewhere", "grant removed"],
)
async def test_a_run_is_stale_after_an_edit_and_not_after_a_submit_alone(edit, stale):
    """Fails if what submit reads from Google into the draft marks its test run stale, or a real edit does not."""
    google = make_drive_google()
    add_roster_sheet(google)
    add_template_tree(google)
    add_section_doc(google)
    h = ConsoleHarness(
        drive=InMemoryDriveConnectionStore(), google=google, start_test_run=Starter()
    )
    await h.seed_members()
    await h.plane.connect_drive(TENANT, ROOT)
    block = helper_block()
    template = template_grant_block()
    del template["blanks"], template["drive_id"]
    block["grants"]["drive"] = {
        "sheets": [{"id": DRIVE_SHEET, "name": "Roster", "tab": SHEET_TAB}],
        "templates": [template],
        "sections": [section_grant_block()],
    }
    assert template["folder_id"] == TEMPLATE_FOLDER
    await h.plane.add_agent(TENANT, OWNER, "it-helper", block)
    await h.plane.add_test_case(TENANT, OWNER, "it-helper", 1, "q", REFUSE)
    await h.plane.run_tests(TENANT, OWNER, "it-helper", 1)
    if edit is not None:
        definition = copy.deepcopy((await h.agents.get_version(TENANT, "it-helper", 1)).definition)
        edit(definition)
        await edit_now(h.plane, OWNER, 1, definition)
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    review = await h.plane.test_run_review(TENANT, ADMIN2, "it-helper", 1)
    assert review.stale is stale


@pytest.mark.parametrize(
    ("draft", "tie", "role", "accepted"),
    [
        ("existing", "it-helper", "user", True),
        ("created", "it-helper", "user", True),
        ("created", "hr-helper", "user", False),
        ("created", "it-helper", "assistant", False),
        ("pending", "it-helper", "user", False),
        ("leftover", "it-helper", "user", True),
    ],
    ids=[
        "existing draft",
        "draft created",
        "another agent's conversation",
        "an assistant message",
        "a change waiting for approval",
        "a draft older than the published version",
    ],
)
async def test_make_a_test_case_takes_only_this_agents_stored_question(
    h, draft, tie, role, accepted
):
    """Fails if the feedback button adds a question that is not this agent's stored user message, or adds one
    to a version waiting for approval, or does not add one that is."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", helper_block())
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1)
    if draft in ("existing", "pending"):
        await h.plane.new_draft(TENANT, OWNER, "it-helper")
    if draft == "leftover":
        for _ in range(2):
            await h.agents.create_draft(TENANT, "it-helper", OWNER)
        await h.plane.submit_version(TENANT, OWNER, "it-helper", 3)
        await h.plane.publish_version(TENANT, ROOT, "it-helper", 3)
    target = 4 if draft == "leftover" else 2
    if draft == "pending":
        await h.plane.submit_version(TENANT, OWNER, "it-helper", 2)
    question = "how do I reset my password"
    await h.history.append(TENANT, "c1", "c1:msg", role, [{"type": "text", "text": question}])
    h.audit.events.append(
        AuditEvent(
            tenant_id=TENANT,
            event_key=f"{TENANT}:seed:1",
            kind="answer",
            agent_id=tie,
            agent_version=1,
            requester_user_id="U_ASKER",
            identity=f"agent:{tie}",
            conversation_id="c1",
            output_sha256=canonical_sha256(NO_ANSWER),
            at=datetime.now(UTC),
            seq=1,
        )
    )
    before = len(await h.plane.versions(TENANT, OWNER, "it-helper"))
    c = await h.signed_in(OWNER)
    async with using(c):
        page = (await c.get(FEEDBACK)).text
        if accepted:
            assert "Make a test case" in page
        response = await post(
            c,
            f"{UI}/agents/it-helper/test-cases",
            csrf_in(page),
            conversation_id="c1",
            question_seq="1",
        )
    after = len(await h.plane.versions(TENANT, OWNER, "it-helper"))
    if accepted:
        assert response.status_code == 303
        assert response.headers["location"].endswith(f"/versions/{target}?done=case-unset#tests")
        cases = await h.plane.test_cases(TENANT, OWNER, "it-helper", target)
        assert [(x.question, x.expect) for x in cases] == [(question, "")]
        assert (after == before + 1) is (draft != "existing")
    else:
        assert response.status_code == 409
        assert after == before  # no draft was made for a refused question
        assert await h.test_sets.cases(TENANT, "it-helper", 2) == []
