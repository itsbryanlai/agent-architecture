"""A draft that may list what a decision affects, on its page: who opens it, and a run whose
results the test writes in place of the worker."""

from agentos import ids
from agentos.decision_checks import CHECKED, DONE, CaseOutcome, DecisionRun, text_sha256
from agentos.finding import Change, Decision
from agentos.rollout_store import FINDING, Progress, Rollout, RolloutPage
from tests.conftest import ROOT_B, TENANT
from tests.helpers.agents import helper_block
from tests.helpers.console_harness import OWNER, ConsoleHarness, csrf_in, post, using
from tests.helpers.partners import turned_on

AGENT = "it-helper"
TOOL = "find_affected_places"
VERSION = f"/ui/{TENANT}/agents/{AGENT}/versions/2"
MOVED = "The launch moves from 7 March to 14 March"
PLAN, NOTES, OLD_PLAN = (n * 32 for n in "123")
LINK = "https://www.notion.so/Plan-{}"
TITLE = "Old <b>plan</b>"


class Starter:
    """The start of a check in Temporal."""

    def __init__(self, fails: bool = False):
        self.fails, self.started = fails, []

    async def __call__(self, tenant_id: str, run_id: str, page_url: str) -> None:
        if self.fails:
            raise ConnectionError("made up: no Temporal")
        self.started.append(run_id)


class DecisionPage:
    def __init__(self, h: ConsoleHarness, starter: Starter):
        self.h, self.starter = h, starter
        self.unknown_before: tuple[str, ...] = ()  # what a run understood but can't look for

    async def set_actions(self, *actions: str) -> None:
        draft = await self.h.agents.get_version(TENANT, AGENT, 2)
        block = draft.definition | {"actions": list(actions)}
        await self.h.agents.replace_draft(TENANT, AGENT, 2, block)

    async def reads_unapproved(self, yes: bool = True) -> None:
        draft = await self.h.agents.get_version(TENANT, AGENT, 2)
        pages = helper_block()["grants"]["notion"].get("pages", [])
        more = [{"id": ROOT_B, "name": "HR wiki"}] if yes else []
        grants = draft.definition["grants"]
        notion = grants["notion"] | {"pages": [*pages, *more]}
        block = draft.definition | {"grants": grants | {"notion": notion}}
        await self.h.agents.replace_draft(TENANT, AGENT, 2, block)

    async def add(self, *pages: str, decision: str = MOVED) -> str:
        links = "\n".join(LINK.format(p) for p in pages or (PLAN,))
        await self.h.plane.save_decision(TENANT, OWNER, AGENT, 2, decision, links)
        return (await self.h.decision_checks.cases(TENANT, AGENT, 2))[-1].case_id

    async def begin(self, actor: str = OWNER) -> DecisionRun:
        return await self.h.plane.check_decisions(TENANT, actor, AGENT, 2)

    async def listed(self, run: DecisionRun, case_id: str, *pages: str, **missed: str) -> None:
        """Write the result of a decision: what was listed, and why PLAN was missed."""
        key = "notion:{}".format
        await self.h.decision_checks.save_result(
            TENANT,
            run.run_id,
            case_id,
            CaseOutcome(
                text_sha256(MOVED),
                CHECKED,
                listed=tuple(key(p) for p in pages),
                missed={key(PLAN): missed["plan"]} if missed else {},
            ),
        )
        rollout_id = ids.decision_check_rollout_id(TENANT, run.run_id, case_id)
        now = self.h.clock()
        change = Change("Launch", "7 March", "14 March")
        rollout = Rollout(
            TENANT,
            rollout_id,
            AGENT,
            now,
            now,
            state=FINDING,
            decision=Decision("It moves.", (change,), self.unknown_before),
        )
        await self.h.rollouts.open(rollout)
        found = [RolloutPage("notion", p, title=TITLE, url=LINK.format(p)) for p in pages]
        await self.h.rollouts.advance(rollout, Progress(), found)
        await self.h.rollouts.stop(TENANT, rollout_id)

    async def end(self, run: DecisionRun, status: str = DONE) -> None:
        await self.h.decision_checks.close_run(TENANT, run.run_id, status)

    async def read(self, user: str, path: str = "", **headers: str) -> str:
        async with using(await self.h.signed_in(user)) as c:
            return (await c.get(VERSION + path, headers=headers)).text

    async def send(self, user: str, path: str, **fields: str):
        """Post a form of the page. Returns the answer, and the page that it leads to."""
        async with using(await self.h.signed_in(user)) as c:
            token = csrf_in((await c.get(f"/ui/{TENANT}/agents")).text)
            answer = await post(c, VERSION + path, token, **fields)
            to = answer.headers.get("location")
            return answer, (await c.get(to)).text if to else answer.text


async def a_decision_page(on: bool = True, fails: bool = False) -> DecisionPage:
    starter = Starter(fails)
    h = ConsoleHarness(decisions_on=on, start_decision_check=starter)
    await h.seed_members()
    await turned_on(h, AGENT, helper_block() | {"actions": ["search_items", TOOL]}, OWNER)
    await h.agents.create_draft(TENANT, AGENT, OWNER)
    return DecisionPage(h, starter)
