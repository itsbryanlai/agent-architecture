"""A change an agent proposes by itself, in the shared harness: the work it comes from, its
approver, and its task."""

import json
from dataclasses import replace

from agentos import ids
from agentos.config import TASK_QUEUE, Settings
from agentos.models import LLMResponse, TaskSpec, ToolCall
from agentos.slack_client import SlackUser
from agentos.tasks import TaskRecord
from agentos.triggers import parse_triggers
from agentos.workflows.trigger_run import TriggerRunWorkflow
from tests.conftest import DB_ID, TEAM, TENANT
from tests.helpers.agents import republish
from tests.helpers.tasks import spec
from tests.helpers.trigger_runs import AGENT, OWNER, TRIGGER, calls, stored

DANA, ERIN = "U_DANA", "U_ERIN"
RUN = ids.trigger_run_key(ids.trigger_workflow_id(TENANT, AGENT, TRIGGER), "1")
ITEM = {"title": "New monitor", "details": "Mine flickers.", "database_id": DB_ID}


async def named(h, approver: str, **definition) -> None:
    """Publish the agent with its work and ``approver`` for every change ("" for nobody)."""

    def change(now: dict) -> None:
        now["triggers"] = [stored(post_to="C_GENERAL")]
        now["approval"] = {"approvers": {"*": approver}} if approver else {}
        now.update(definition)

    await republish(h.agent_store, AGENT, change)


async def works_by_itself(h, approver: str = DANA, **definition) -> None:
    h.acts.settings = replace(h.acts.settings or Settings(), triggers="1")
    h.slack.users |= {
        user: SlackUser(user, TEAM, display_name=name)
        for user, name in ((OWNER, "Ana"), (DANA, "Dana"), (ERIN, "Erin"))
    }
    await named(h, approver, **definition)


async def proposed(h, number: int = 0, payload: dict = ITEM, **over) -> tuple[TaskSpec, str]:
    """A stored change of a run that posted in the harness's thread, and its task's ID."""
    task_id = ids.proposed_task_id(TENANT, TRIGGER, RUN, 0, number)
    await h.acts.content.put_draft(TENANT, task_id, 1, payload)
    version = (await h.agent_store.published(TENANT, AGENT)).version
    base = spec()
    ctx = replace(base.ctx, requester_user_id="", trigger_id=TRIGGER, agent_version=version)
    change = replace(
        base,
        ctx=ctx,
        payload={},
        approval_nonce="",
        draft_ref=task_id,
        revision=1,
        tool="create_item",
        connector="notion",
        set_up_by=OWNER,
        run_key=RUN,
    )
    return replace(change, **over), task_id


def cards(h) -> list[dict]:
    """Each approver's card so far: whose, its nonce, and everything it shows."""
    found = []
    for post in h.slack.posts():
        for block in post["blocks"] or []:
            if block["type"] == "actions":
                value = json.loads(block["elements"][0]["value"])
                shown = json.dumps(post["blocks"], ensure_ascii=False)
                card = {"to": post["channel"], "ts": post["ts"], **value}
                found.append(card | {"shown": shown})
    return found


async def start_run(h, number: int = 1):
    """One run of the work, at the hour the test server has now."""
    now = await h.wf_env.server.get_current_time()
    h.acts.clock = lambda: now
    (trigger,) = parse_triggers([stored(post_to="C_GENERAL")])
    return await h.client.start_workflow(
        TriggerRunWorkflow.run,
        args=[TENANT, AGENT, TRIGGER, trigger.schedule.sha256],
        id=f"{ids.trigger_workflow_id(TENANT, AGENT, TRIGGER)}-{number}",
        task_queue=TASK_QUEUE,
    )


def creates(*titles: str, **given) -> LLMResponse:
    """The model asks for one item for each title, all at once."""
    made = calls("create_item")
    made.tool_calls = [
        ToolCall(f"t{n}", "create_item", {"title": title, "details": "Mine flickers.", **given})
        for n, title in enumerate(titles)
    ]
    return made


async def rows(h) -> list[TaskRecord]:
    """The changes the work proposed, that still wait."""
    return await h.acts.waiting_changes(TENANT, TRIGGER)
