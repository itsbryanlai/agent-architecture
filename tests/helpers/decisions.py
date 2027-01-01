"""People who decide something in a Slack thread and tag an agent that lists what it affects."""

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import timedelta

from temporalio.client import WorkflowExecutionStatus
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos.activities import AgentActivities
from agentos.config import TASK_QUEUE
from agentos.decision_thread import UNDERSTAND_PROMPT
from agentos.finding import (
    BACKGROUND_PROMPT,
    CHECK_PROMPT,
    FOLLOW_PROMPT,
    JUDGE_PROMPT,
    RELIES_PROMPT,
    RELIES_STEPS_PROMPT,
)
from agentos.models import ConversationRef, InboundMessage, LLMResponse, ToolCall
from agentos.rollout_activities import FindRef
from agentos.rollout_store import Rollout
from agentos.slack_client import SlackUser, ThreadMessage
from agentos.workflows.conversation import ConversationWorkflow
from tests.conftest import ALICE, BOB, TEAM, TENANT, eventually
from tests.helpers.finding import A_CALL, AGENT, Finder, a_careful_reader, a_finder
from tests.helpers.temporal import TemporalScope

CHANNEL, THREAD = "C_GENERAL", "1700000000.000100"
TAG = "1700000300.000100"
CLEAR = {
    "settled": True,
    "decision": "The launch moves from 7 March to 14 March.",
    "changes": [
        {
            "what": "the launch",
            "old": "7 March",
            "new": "14 March",
            "old_date": "2027-03-07",
            "spellings": [],
            "messages": [1],
        }
    ],
}
NOT_CLEAR = {
    "settled": True,
    "decision": "",
    "changes": [{"what": "the launch", "old": "", "new": "14 March"}],
}


def message(text: str, n: int = 1, user: str = BOB, **more) -> ThreadMessage:
    return ThreadMessage(f"17000001{n:02d}.000100", user, text, **more)


def reply_to(call: dict, understood: dict) -> LLMResponse:
    """A model that starts the list for every tag, and reads ``understood`` in every thread."""
    relies = (RELIES_PROMPT, RELIES_STEPS_PROMPT)
    other = (BACKGROUND_PROMPT, FOLLOW_PROMPT, CHECK_PROMPT)
    if call["system"] in (JUDGE_PROMPT, *relies, *other):
        return a_careful_reader(call)
    if call["system"] == UNDERSTAND_PROMPT:
        return LLMResponse(json.dumps(understood), [], "end_turn", usage=A_CALL)
    last = call["messages"][-1]["content"]
    if any(block["type"] == "tool_result" for block in last):
        return LLMResponse("I'm looking. The list comes here.", [], "end_turn", usage=A_CALL)
    asked = [ToolCall("t1", "find_affected_places", {})]
    return LLMResponse(None, asked, "tool_use", usage=A_CALL)


async def result_after(handle, sleep, after: timedelta | None = None):
    """The result of a workflow that waits. The server skips its time again and again, since a
    timer may begin only after a skip has ended."""
    while after is not None:
        if (await handle.describe()).status != WorkflowExecutionStatus.RUNNING:
            break
        await sleep(after)
    return await handle.result()


@dataclass
class Talk:
    """A Slack thread with the agent in it, and what a test reads back from it."""

    world: Finder
    temporal: TemporalScope
    understood: dict = field(default_factory=lambda: CLEAR)

    def __post_init__(self) -> None:
        self.world.llm.answers = lambda call: reply_to(call, self.understood)

    @property
    def slack(self):
        return self.world.slack

    @property
    def acts(self) -> AgentActivities:
        return self.world.acts

    def say(self, *messages: ThreadMessage, thread: str = THREAD) -> None:
        for one in messages:
            self.slack.say_in_thread(CHANNEL, thread, one)

    async def tag(
        self,
        text: str = "What does this affect?",
        user: str = ALICE,
        event: str = "Ev1",
        thread: str = THREAD,
        ts: str = TAG,
        channel: str = CHANNEL,
        kind: str = "channel",
    ) -> None:
        """Somebody tags the agent, as the gateway takes it in."""
        row = {
            "kind": "message",
            "agent_id": AGENT,
            "user_id": user,
            "text": text,
            "channel": channel,
            "thread_ts": thread,
            "ts": ts,
            "channel_kind": kind,
        }
        await self.acts.content.put_inbound(TENANT, event, row)
        await self.world.client.start_workflow(
            ConversationWorkflow.run,
            ConversationRef(TENANT, AGENT, channel, thread),
            id=ids.conversation_id(TENANT, channel, thread),
            task_queue=TASK_QUEUE,
            start_signal="message",
            start_signal_args=[
                InboundMessage(event, user, "", channel, thread, kind, text_stored=True)
            ],
        )

    async def run_of(self, event: str = "Ev1") -> Rollout:
        """The run a tag started."""

        def found():
            runs = self.world.store.runs.values()
            return next((run for run in runs if run.event_key == event), None)

        return await eventually(found)

    async def waiting(self, event: str = "Ev1") -> Rollout:
        """The run of a tag, once its question is in the thread."""
        run = await self.run_of(event)
        await eventually(lambda: self.question(run.rollout_id))
        return await self.world.store.get(TENANT, run.rollout_id)

    async def ended(self, event: str = "Ev1", after: timedelta | None = None) -> str:
        """How the run of a tag ended. ``after``: what it waits for on the server's clock."""
        run = await self.run_of(event)
        handle = self.world.client.get_workflow_handle(run.rollout_id)
        return await result_after(handle, self.temporal.sleep, after)

    async def ask_again(self, run: Rollout) -> None:
        """A second attempt at posting the question."""
        steps = self.world.steps
        await ActivityEnvironment().run(steps.ask_decision, FindRef(TENANT, run.rollout_id))

    def question(self, rollout_id: str) -> dict | None:
        """The post with the button of this run."""
        for post in self.slack.posts():
            for block in post["blocks"] or []:
                if block["type"] == "actions" and rollout_id in block["elements"][0]["value"]:
                    return post
        return None

    async def answer(
        self, run: Rollout, unique: str = "form", by: str = ALICE, **fields: str
    ) -> None:
        """The form as the gateway passes it on, from ``by``."""
        fields = {"what": "the launch", "old": "7 March", "new": "14 March"} | fields
        row = {"kind": "decision", "rollout_id": run.rollout_id, "fields": fields}
        answer_id = ids.decision_event_id(unique, "0")
        row["user_id"] = by
        await self.acts.content.put_inbound(TENANT, answer_id, row, delivered=True)
        handle = self.world.client.get_workflow_handle(run.rollout_id)
        await handle.signal("decision_given", answer_id)

    def answers(self) -> list[str]:
        """What the turns' own answers say, with their buttons."""
        return [
            visible(call)
            for name, call in self.slack.calls
            if name == "update_message" and call.get("blocks")
        ]

    def said(self) -> list[str]:
        """What stands in the thread by itself now, besides the turns' own answers."""
        now: dict[str, str] = {}
        turns = set()
        for name, call in self.slack.calls:
            if name == "post_message" and call["text"] == "Thinking…":
                turns.add(call["ts"])
            if name in ("post_message", "update_message") and call["ts"] not in turns:
                now[call["ts"]] = visible(call)
        return list(now.values())


def visible(post: dict) -> str:
    """What a person reads of a message in Slack."""
    texts = [b["text"]["text"] for b in post["blocks"] or [] if b["type"] == "section"]
    buttons = [
        f"[{e['text']['text']}]"
        for b in post["blocks"] or []
        if b["type"] == "actions"
        for e in b["elements"]
    ]
    return "\n".join([*texts, *buttons]) or post["text"]


def guest(user_id: str, **more) -> SlackUser:
    return SlackUser(user_id, TEAM, is_restricted=True, display_name=user_id.title(), **more)


@asynccontextmanager
async def a_talk(temporal, **more) -> AsyncIterator[Talk]:
    async with a_finder(temporal, in_slack=True, **more) as world:
        world.slack.users = {
            ALICE: SlackUser(ALICE, TEAM, display_name="Alice"),
            BOB: SlackUser(BOB, TEAM, display_name="Bob"),
        }
        await world.index()
        yield Talk(world, temporal)
