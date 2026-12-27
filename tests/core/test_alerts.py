"""Alerts to the people who run the deployment: what is raised, and what is said about it."""

from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest
from temporalio.api.taskqueue.v1 import PollerInfo
from temporalio.api.workflowservice.v1 import DescribeTaskQueueResponse
from temporalio.service import RPCError, RPCStatusCode

from agentos import ids
from agentos.alert_checks import (
    GatewayChecks,
    look_at_connectors,
    look_at_nightly_runs,
    look_at_spend,
)
from agentos.alerts import (
    CONNECTOR_FAULT,
    MESSAGES_WAITING,
    NIGHTLY_RUN_MISSING,
    QUEUE_WAITING,
    SPEND_NEAR_LIMIT,
    TEMPORAL_UNREACHABLE,
    WORKER_NOT_LISTENING,
    Alerts,
)
from agentos.budgets import InMemoryBudgetStore
from agentos.config import SETUP_TASK_QUEUE, TASK_QUEUE
from agentos.connector_health import (
    BROKEN,
    DEPLOYMENT_SETUP,
    HEALTHY,
    SIGN_IN_LOST,
    ConnectorHealth,
    InMemoryConnectorHealthStore,
)
from agentos.content_store import InMemoryContentStore
from agentos.tenants import TenantRegistry
from agentos.usage import EMBEDDING, InMemoryUsageStore, UsageEvent, utcnow
from tests.helpers.alerts import FAULT, HOME, OTHER_FAULT, START, AlertWorld

CHANNEL = HOME.channel
WEEKLY = ids.trigger_schedule_id("acme", "it-helper", "tr-0000000a", "a" * 64)


# --- what is said ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("said", "is_open", "age", "post", "row"),
    [
        ("nothing", True, {}, "channel", ("drive", True, "open")),
        ("open", True, {"hours": 48}, None, ("drive", True, "open")),
        ("open", False, {"minutes": 9}, None, ("drive", False, "open")),
        ("open", False, {"minutes": 10}, "thread", ("drive", False, "over")),
        ("over", True, {"hours": 23}, "thread", ("drive", True, "open")),
        ("over", True, {"hours": 24}, "channel", ("drive", True, "open")),
        ("nothing", False, {}, None, None),
        ("over", False, {"hours": 23}, None, ("drive", False, "over")),
        ("over", False, {"hours": 24}, None, None),
    ],
)
async def test_the_poster_brings_what_was_said_in_line_with_what_is_so(
    said, is_open, age, post, row
):
    """Fails if a fault is said twice, "over" comes early or outside the thread, a fault that comes back within a day starts a new message, or a finished row stays."""
    w = AlertWorld()
    await w.open()
    if said != "nothing":
        await w.poster.run_once()
    if said == "over" or not is_open:
        await w.close()
    if said == "over":
        w.clock.go(minutes=10)
        await w.poster.run_once()
        w.clock.go(minutes=-10)
    w.clock.go(**age)
    if said == "over" and is_open:
        await w.open()
    before = len(w.slack.messages)
    first_ts = w.slack.messages[0]["ts"] if before else None

    await w.poster.run_once()

    expected = {None: [], "channel": [(CHANNEL, None)], "thread": [(CHANNEL, first_ts)]}[post]
    assert w.posts()[before:] == expected
    assert await w.rows() == ([] if row is None else [row])


@pytest.mark.parametrize(
    ("over_meanwhile", "said"), [(False, ["open"]), (True, ["open", "over"])], ids=["open", "over"]
)
async def test_a_post_whose_answer_was_lost_is_not_repeated(over_meanwhile, said):
    """Fails if a post cut off before it was recorded is posted again, or if a fault that ended meanwhile never gets its "over"."""
    w = AlertWorld()
    await w.open()
    w.slack.fail_after_post()
    await w.poster.run_once()
    if over_meanwhile:
        await w.close()
    w.clock.go(minutes=10)

    await w.poster.run_once()

    first = w.slack.messages[0]["ts"]
    assert w.posts() == [(CHANNEL, None), (CHANNEL, first)][: len(said)]
    assert await w.rows() == [("drive", not over_meanwhile, said[-1])]


async def test_an_over_that_never_left_is_not_taken_for_the_one_before_it():
    """Fails if the second "over" of a thread, refused by Slack, is recorded as said because the first one is found."""
    w = AlertWorld()
    for refused in (False, True):
        await w.open()
        await w.poster.run_once()
        await w.close()
        w.clock.go(minutes=10)
        if refused:
            w.slack.fail_next_post(TimeoutError())
        await w.poster.run_once()
    assert len(w.posts()) == 3  # the alert, "over", "back again"

    w.clock.go(minutes=2)
    await w.poster.run_once()

    assert w.posts()[3:] == [(CHANNEL, w.slack.messages[0]["ts"])]


@pytest.mark.parametrize("usable", [True, False], ids=["usable", "not invited"])
async def test_a_channel_that_cannot_be_used_is_an_error_in_the_log(usable, caplog):
    """Fails if a channel the app is not in is found out only at the first fault, or its failed posts are silent."""
    w = AlertWorld()
    if not usable:
        w.slack.channels.clear()
        w.slack.fail_next_post(RuntimeError("refused"), times=None)
    await w.open()

    await w.poster.check_channel()
    at_start = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    await w.poster.run_once()
    errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]

    assert (len(at_start), len(errors)) == ((0, 0) if usable else (1, 2))
    assert all(f"tenant_id={HOME.tenant_id}" in line for line in errors)


async def test_an_incomplete_look_closes_nothing():
    """Fails if a fault is taken for over because a look could not see everything."""
    w = AlertWorld()
    await w.open(FAULT, OTHER_FAULT)

    await w.alerts.report(CONNECTOR_FAULT, [FAULT], complete=False)
    assert await w.rows() == [("drive", True, "nothing"), ("notion", True, "nothing")]

    await w.alerts.report(CONNECTOR_FAULT, [FAULT])
    assert await w.rows() == [("drive", True, "nothing"), ("notion", False, "nothing")]


async def test_a_new_process_keeps_open_what_its_first_look_sees_again():
    """Fails if a restart closes a fault that is still there, because one look is too few to raise it."""
    w = AlertWorld()
    await w.open()

    await Alerts(w.store, HOME, w.clock).report(CONNECTOR_FAULT, [FAULT])

    assert await w.rows() == [("drive", True, "nothing")]


async def test_without_a_channel_a_fault_is_only_logged(caplog):
    """Fails if a fault is stored while no channel is set, or is not in the log."""
    w = AlertWorld()
    unset = Alerts(w.store, None, w.clock)
    for _ in range(2):
        await unset.report(CONNECTOR_FAULT, [FAULT])
    logged = [r.getMessage() for r in caplog.records if "kind=connector_fault" in r.getMessage()]

    await w.open(OTHER_FAULT)

    assert len(logged) == 1
    assert await w.rows() == [("notion", True, "nothing")]


# --- what the gateway looks at -----------------------------------------------------------


class QueuesAnswer:
    """A Temporal client that describes its queues: all listened to and empty, unless told."""

    namespace = "default"

    def __init__(self, unheard=(), waiting_minutes=None, silent=()):
        self.workflow_service = self
        self.unheard = unheard
        self.waiting_minutes = waiting_minutes or {}
        self.silent = silent

    async def describe_task_queue(self, request):
        queue = request.task_queue.name
        if queue in self.silent or "all" in self.silent:
            raise RPCError("no answer", RPCStatusCode.UNAVAILABLE, b"")
        answer = DescribeTaskQueueResponse()
        if queue not in self.unheard:
            answer.pollers.append(PollerInfo(identity="worker"))
        waited = timedelta(minutes=self.waiting_minutes.get(queue, 0))
        answer.stats.approximate_backlog_age.FromTimedelta(waited)
        return answer


@pytest.mark.parametrize(
    ("temporal", "messages_age", "paused", "looks", "raised"),
    [
        ({}, 0, False, 6, []),
        ({"silent": ["all"]}, 0, False, 2, []),
        ({"silent": ["all"]}, 11, False, 3, [(TEMPORAL_UNREACHABLE, "temporal")]),
        ({"unheard": [TASK_QUEUE]}, 0, False, 5, []),
        ({"unheard": [TASK_QUEUE]}, 0, False, 6, [(WORKER_NOT_LISTENING, TASK_QUEUE)]),
        ({"unheard": [TASK_QUEUE]}, 0, True, 6, []),
        ({"waiting_minutes": {SETUP_TASK_QUEUE: 11}}, 0, False, 1, []),
        (
            {"waiting_minutes": {SETUP_TASK_QUEUE: 11}},
            0,
            False,
            2,
            [(QUEUE_WAITING, SETUP_TASK_QUEUE)],
        ),
        ({"waiting_minutes": {SETUP_TASK_QUEUE: 9}}, 0, False, 2, []),
        ({}, 11, False, 2, [(MESSAGES_WAITING, "messages")]),
        ({}, 9, False, 2, []),
        ({}, 11, True, 2, []),
    ],
)
async def test_the_gateway_raises_what_its_looks_find(
    temporal, messages_age, paused, looks, raised
):
    """Fails if a silent Temporal, a queue nobody listens to, or work or messages that wait are missed, or raised too soon or while delivery is paused."""
    w = AlertWorld()
    w.clock.now = utcnow() + timedelta(minutes=messages_age)
    content = InMemoryContentStore()
    await content.put_inbound("acme", "Ev1", {})
    await content.put_inbound("acme", "Ev0", {}, delivered=True)

    async def snapshot():
        return SimpleNamespace(tenants={"acme": None})

    checks = GatewayChecks(
        w.alerts,
        QueuesAnswer(**temporal),
        SimpleNamespace(snapshot=snapshot),
        content,
        paused=paused,
        clock=w.clock,
    )
    for _ in range(looks):
        await checks.look()

    assert [(r.kind, r.key) for r in await w.store.list(HOME.tenant_id)] == raised


# --- what the worker looks at --------------------------------------------------------------


class Unreadable:
    """A store that answers for every tenant but one."""

    def __init__(self, inner, tenant_id: str):
        self._inner = inner
        self._tenant_id = tenant_id

    async def list(self, tenant_id: str):
        if tenant_id == self._tenant_id:
            raise ConnectionError("no answer")
        return await self._inner.list(tenant_id)


@pytest.mark.parametrize(
    ("now", "unreadable", "still_open"),
    [
        ((BROKEN, DEPLOYMENT_SETUP), None, True),
        ((BROKEN, SIGN_IN_LOST), None, False),
        ((HEALTHY, None), None, False),
        ((HEALTHY, None), "globex", True),
    ],
    ids=["ours", "the customer's", "healthy", "one tenant unreadable"],
)
async def test_a_connector_is_our_fault_only_while_our_setup_breaks_it(now, unreadable, still_open):
    """Fails if a customer's lost sign-in is raised to us, our own fault is not, or a tenant that can't be read ends the alert."""
    w = AlertWorld()
    registry = TenantRegistry({"acme": None, "globex": None})
    health = InMemoryConnectorHealthStore()
    await health.record(ConnectorHealth("acme", "drive", BROKEN, DEPLOYMENT_SETUP, START, START))
    for _ in range(2):
        await look_at_connectors(w.alerts, registry, health)
    assert await w.rows() == [("drive", True, "nothing")]

    await health.record(ConnectorHealth("acme", "drive", *now, START, START))
    await look_at_connectors(w.alerts, registry, Unreadable(health, unreadable))

    assert await w.rows() == [("drive", still_open, "nothing")]


def hours(n: float):
    return START + timedelta(hours=n)


class Schedules:
    """A Temporal client with one daily schedule and the runs that failed."""

    def __init__(
        self,
        next_in,
        started=None,
        paused=False,
        written=-240,
        failed=False,
        id="acme:retention-schedule",
    ):
        runs = [] if started is None else [self._run(started)]
        self.listed = SimpleNamespace(
            id=id,
            schedule=SimpleNamespace(state=SimpleNamespace(paused=paused)),
            info=SimpleNamespace(recent_actions=runs, next_action_times=[hours(next_in)]),
        )
        self.written = written
        self.failed = ["run"] if failed else []

    @staticmethod
    def _run(started):
        return SimpleNamespace(started_at=hours(started), action=SimpleNamespace(workflow_id="run"))

    async def list_schedules(self):
        return self._each([self.listed])

    def list_workflows(self, query):
        return self._each([SimpleNamespace(id=run) for run in self.failed])

    @staticmethod
    async def _each(items):
        for item in items:
            yield item

    def get_schedule_handle(self, schedule_id):
        return self

    async def describe(self):
        return SimpleNamespace(
            info=SimpleNamespace(created_at=hours(-240), last_updated_at=hours(self.written))
        )


@pytest.mark.parametrize(
    ("schedule", "raised"),
    [
        ({"next_in": 21, "started": -3}, False),
        ({"next_in": 21, "started": -27}, True),
        ({"next_in": 21}, True),
        ({"next_in": 22.5, "started": -25.5}, False),
        ({"next_in": 21.5, "started": -3.4}, False),
        ({"next_in": -3, "started": -27}, True),
        ({"next_in": 21, "started": -27, "paused": True}, False),
        ({"next_in": 21, "started": -27, "written": -2}, False),
        ({"next_in": 21, "started": -3, "failed": True}, True),
        ({"next_in": 21, "started": -27, "id": WEEKLY}, False),
    ],
    ids=[
        "ran",
        "did not run",
        "never ran",
        "due for under 2 hours",
        "starts at another minute each day",
        "due and still not started",
        "paused",
        "just written",
        "failed",
        "work an agent does by itself on some days",
    ],
)
async def test_a_nightly_run_that_did_not_start_or_failed_is_raised(schedule, raised):
    """Fails if a missing or failed nightly run is not raised, or one is raised that ran, is not late yet, is paused or was only just scheduled."""
    w = AlertWorld()
    for _ in range(2):
        await look_at_nightly_runs(w.alerts, Schedules(**schedule), START)
    found = [(r.kind, r.key) for r in await w.store.list(HOME.tenant_id)]
    assert found == ([(NIGHTLY_RUN_MISSING, "acme:retention-schedule")] if raised else [])


@pytest.mark.parametrize(
    ("next_look", "still_open"),
    [({"started": -27, "written": -2}, True), ({"started": -3}, False)],
    ids=["written again", "ran"],
)
async def test_a_missing_nightly_run_is_over_only_when_the_schedule_ran(next_look, still_open):
    """Fails if a worker's restart, which writes every schedule again, ends the alert of a run that never started."""
    w = AlertWorld()
    for _ in range(2):
        await look_at_nightly_runs(w.alerts, Schedules(next_in=21, started=-27), START)

    await look_at_nightly_runs(w.alerts, Schedules(next_in=21, **next_look), START)

    assert await w.rows() == [("acme:retention-schedule", still_open, "nothing")]


@pytest.mark.parametrize(
    ("budget", "cap", "cost", "state"),
    [
        (None, None, "500", None),
        ("100", None, "79", None),
        ("100", None, "80", "near"),
        (None, "100", "80", "near"),
        ("500", "100", "100", "stopped"),
        (None, "100", None, "unknown"),
    ],
)
async def test_an_organisation_near_or_at_its_limit_is_raised(budget, cap, cost, state):
    """Fails if an organisation at 80% of its limit or of our cap, or stopped by either, is not raised, or one with no limit is."""
    w = AlertWorld()
    budgets, usage = InMemoryBudgetStore(), InMemoryUsageStore()
    if budget is not None:
        await budgets.set_budget("acme", None, Decimal(budget), "U_ADMIN")
    if cap is not None:
        budgets.caps["acme"] = Decimal(cap)
    spent = None if cost is None else Decimal(cost)
    await usage.record(UsageEvent("acme", "k", EMBEDDING, None, None, "m", cost=spent, at=START))
    for _ in range(2):
        await look_at_spend(w.alerts, TenantRegistry({"acme": None}), budgets, usage, START)
    found = [(r.kind, r.key, r.ids["state"]) for r in await w.store.list(HOME.tenant_id)]
    assert found == ([] if state is None else [(SPEND_NEAR_LIMIT, "acme", state)])
