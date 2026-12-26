"""Usage and cost: provider mapping, pricing, recording, aggregation and the usage page.

Fakes only: provider-shaped response objects, in-memory stores, a fake Slack sign-in.
"""

import csv
import dataclasses
import io
import logging
import re
from dataclasses import replace
from datetime import UTC, date, datetime
from types import SimpleNamespace

import pytest
import yaml
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos import usage as usage_module
from agentos.activities import AgentActivities
from agentos.agent_store import InMemoryAgentStore, seeded_agent_store
from agentos.audit import InMemoryAuditStore
from agentos.config import (
    ConfigError,
    Settings,
    TenantsConfig,
    agent_definition,
    load_settings,
    parse_agent,
    parse_agents_config,
)
from agentos.connectors.notion import FakeNotionAPI
from agentos.control import ControlPlane, Forbidden
from agentos.grant_checker import NotionGrantChecker
from agentos.knowledge.embedder import Embeddings, FakeEmbedder, OpenAICompatibleEmbedder
from agentos.knowledge.indexing import IndexActivities
from agentos.knowledge.store import InMemoryKnowledgeStore
from agentos.llm import ScriptedLLMClient, from_openai_response, to_llm_response
from agentos.members import InMemoryMemberStore
from agentos.models import LLMResponse, TurnContext, Usage
from agentos.slack_client import FakeSlack
from agentos.stores import (
    InMemoryHistoryStore,
    InMemoryIdempotencyStore,
    InMemoryTaskLinkStore,
    InMemoryToolOutputStore,
)
from agentos.tenants import TenantRegistry, runtime_for
from agentos.usage import (
    InMemoryUsageStore,
    PriceEntry,
    Prices,
    UsageEvent,
    UsageRecorder,
    build_report,
    load_prices,
    month_bounds,
)
from tests.conftest import ALICE, ROOT_A, TENANT, a_tree, agents_dict, make_fake_notion, text_block
from tests.helpers.agents import helper_block
from tests.helpers.budgets import NOV
from tests.helpers.console_harness import OTHER, OWNER, ROOT, ConsoleHarness, using
from tests.helpers.usage import SCOPE, D, _page_agents, block, price


class Clock:
    def __init__(self, now=NOV):
        self.now = now

    def __call__(self):
        return self.now


# --- provider usage ------------------------------------------------------------------


def anthropic_message(usage="default", model="claude-test"):
    if usage == "default":
        usage = SimpleNamespace(
            input_tokens=10,
            output_tokens=5,
            cache_read_input_tokens=3,
            cache_creation_input_tokens=2,
        )
    return SimpleNamespace(content=[], stop_reason="end_turn", model=model, usage=usage)


def test_the_anthropic_client_maps_the_four_token_counts_and_the_reported_model():
    resp = to_llm_response(anthropic_message())

    assert resp.usage == Usage(
        input_tokens=10,
        output_tokens=5,
        cache_read_tokens=3,
        cache_write_tokens=2,
        model="claude-test",
    )


def test_anthropic_cache_counts_the_provider_leaves_out_are_zero():
    usage = SimpleNamespace(
        input_tokens=7,
        output_tokens=1,
        cache_read_input_tokens=None,
        cache_creation_input_tokens=None,
    )

    assert to_llm_response(anthropic_message(usage)).usage == Usage(7, 1, 0, 0, "claude-test")


def test_a_response_with_no_usage_object_counts_zero_tokens():
    bare = SimpleNamespace(content=[], stop_reason="end_turn")

    assert to_llm_response(bare).usage == Usage(0, 0, 0, 0, None)


def openai_response(usage, model="qwen-test"):
    message = SimpleNamespace(role="assistant", content="ok", tool_calls=None)
    choice = SimpleNamespace(message=message, finish_reason="stop")
    return SimpleNamespace(choices=[choice], usage=usage, model=model)


def test_the_openai_client_splits_cached_prompt_tokens_out_of_the_input():
    usage = SimpleNamespace(
        prompt_tokens=100,
        completion_tokens=20,
        prompt_tokens_details=SimpleNamespace(cached_tokens=40),
    )

    resp = from_openai_response(openai_response(usage))

    assert resp.usage == Usage(60, 20, 40, 0, "qwen-test")


def test_the_openai_client_without_cache_details_counts_all_prompt_tokens_as_input():
    usage = SimpleNamespace(prompt_tokens=100, completion_tokens=20, prompt_tokens_details=None)

    assert from_openai_response(openai_response(usage)).usage == Usage(100, 20, 0, 0, "qwen-test")
    assert from_openai_response(openai_response(None)).usage == Usage(0, 0, 0, 0, "qwen-test")


async def test_the_embedder_sums_the_prompt_tokens_of_every_batch():
    calls = []

    async def create(**kwargs):
        calls.append(kwargs)
        data = [SimpleNamespace(index=i, embedding=[0.0, 1.0]) for i in range(len(kwargs["input"]))]
        return SimpleNamespace(data=data, usage=SimpleNamespace(prompt_tokens=11))

    client = SimpleNamespace(embeddings=SimpleNamespace(create=create))
    embedder = OpenAICompatibleEmbedder("k", "http://x.invalid", "bge", 2, client=client)

    vectors = await embedder.embed([f"t{i}" for i in range(23)])

    assert len(calls) == 3 and len(vectors) == 23
    assert isinstance(vectors, Embeddings) and vectors.billed == 33


async def test_embedding_tokens_are_unknown_when_the_endpoint_does_not_report_them():
    async def create(**kwargs):
        data = [SimpleNamespace(index=i, embedding=[0.0, 1.0]) for i in range(len(kwargs["input"]))]
        return SimpleNamespace(data=data)

    client = SimpleNamespace(embeddings=SimpleNamespace(create=create))
    embedder = OpenAICompatibleEmbedder("k", "http://x.invalid", "bge", 2, client=client)

    assert (await embedder.embed(["a"])).billed is None


# --- prices -----------------------------------------------------------------------------


def test_the_price_in_effect_on_the_day_decides_the_cost():
    prices = Prices(
        [
            price("m", date(2026, 1, 1), i="3", o="15"),
            price("m", date(2026, 10, 1), i="2", o="10"),
        ]
    )
    use = Usage(input_tokens=1_000_000, output_tokens=2_000_000, model="m")

    before = datetime(2025, 12, 31, 23, 59, tzinfo=UTC)
    first = datetime(2026, 9, 30, 23, 59, tzinfo=UTC)
    second = datetime(2026, 10, 1, 0, 0, tzinfo=UTC)
    assert prices.cost("m", before, use) is None
    assert prices.cost("m", first, use) == D("33")
    assert prices.cost("m", second, use) == D("22")


def test_all_four_token_kinds_are_priced_per_million():
    prices = Prices([price("m", i="3", o="15", cr="0.3", cw="3.75")])
    use = Usage(1_000, 1_000, 1_000, 1_000)

    assert prices.cost("m", NOV, use) == D("0.02205")


def test_a_model_with_no_price_costs_null_not_zero():
    prices = Prices([price("m")])

    assert prices.cost("other", NOV, Usage(5, 5)) is None
    assert Prices([]).cost("m", NOV, Usage(5, 5)) is None


def write_prices(tmp_path, entries):
    path = tmp_path / "prices.yaml"
    path.write_text(yaml.safe_dump({"prices": entries}))
    return path


def entry(**over):
    base = {
        "model": "m",
        "effective_from": date(2026, 1, 1),
        "input": 3,
        "output": 15,
        "cache_read": 0.3,
        "cache_write": 3.75,
    }
    base.update(over)
    return base


def test_prices_load_from_the_file_and_several_entries_per_model_are_allowed(tmp_path):
    path = write_prices(
        tmp_path, [entry(), entry(effective_from=date(2026, 6, 1), input=2), entry(model="n")]
    )

    prices = load_prices(path)

    assert prices.cost("m", NOV, Usage(input_tokens=1_000_000)) == D("2")
    assert prices.cost("n", NOV, Usage(input_tokens=1_000_000)) == D("3")


@pytest.mark.parametrize(
    "bad",
    [
        entry(model=""),
        entry(input=-1),
        entry(input="cheap"),
        entry(effective_from="soon"),
        {k: v for k, v in entry().items() if k != "cache_write"},
        {**entry(), "colour": "red"},
    ],
    ids=["no-model", "negative", "not-a-number", "bad-date", "missing-field", "unknown-field"],
)
def test_a_bad_price_entry_is_a_config_error_that_names_the_entry(tmp_path, bad):
    with pytest.raises(ConfigError, match="prices"):
        load_prices(write_prices(tmp_path, [bad]))


def test_two_entries_for_one_model_and_day_are_refused(tmp_path):
    with pytest.raises(ConfigError, match="more than once"):
        load_prices(write_prices(tmp_path, [entry(), entry(input=9)]))


def test_a_missing_prices_file_is_a_config_error(tmp_path):
    with pytest.raises(ConfigError, match="prices"):
        load_prices(tmp_path / "nope.yaml")


def test_the_prices_loader_reads_aliases_and_refuses_one_claimed_twice(tmp_path):
    """Fails if aliases are not read from the file, or an alias two models claim is accepted."""
    prices = load_prices(write_prices(tmp_path, [entry(aliases=["m-latest"])]))
    assert prices.entry_for("m-latest", NOV).model == "m"
    both = [entry(aliases=["x"]), entry(model="n", aliases=["x"])]
    with pytest.raises(ConfigError, match="belongs to both"):
        load_prices(write_prices(tmp_path, both))
    with pytest.raises(ConfigError, match="also listed as a model"):
        load_prices(write_prices(tmp_path, [entry(), entry(model="n", aliases=["m"])]))


@pytest.mark.parametrize(
    ("reported", "listed"),
    [
        ("qwen3.7-plus", "qwen3.7-plus"),
        ("qwen-plus-latest", "qwen3.7-plus"),
        ("qwen3.7-plus-2026-11-01", "qwen3.7-plus"),
        ("gemini-2-2026-11-01", None),
        ("qwen3.7plus", None),
        ("qwen3.7-turbo", "qwen3.7"),
        ("qwen3.7", "qwen3.7"),
    ],
    ids=["exact", "alias", "dated suffix", "no match", "no dash", "shorter prefix", "exact short"],
)
def test_a_reported_model_name_matches_exact_then_alias_then_longest_prefix(reported, listed):
    """Fails if matching prefers the wrong entry or prices a name that merely starts alike."""
    prices = Prices(
        [
            PriceEntry("qwen3.7", date(2026, 1, 1), D(1), D(1), D(1), D(1)),
            PriceEntry(
                "qwen3.7-plus",
                date(2026, 1, 1),
                D(2),
                D(2),
                D(2),
                D(2),
                aliases=("qwen-plus-latest",),
            ),
        ]
    )

    entry_ = prices.entry_for(reported, NOV)

    assert (entry_.model if entry_ else None) == listed


def test_the_longest_prefix_wins_over_a_shorter_one():
    """Fails if a dated name of a longer model is priced with the shorter model's entry."""
    prices = Prices([price("a", i="1"), price("a-b", i="2")])

    assert prices.entry_for("a-b-2026", NOV).model == "a-b"


def test_the_prices_path_is_a_setting_with_an_env_override(monkeypatch):
    """Fails if AGENTOS_PRICES does not set the prices path."""
    monkeypatch.setenv("AGENTOS_PRICES", "/etc/agentos/prices.yaml")
    assert load_settings().prices_path == "/etc/agentos/prices.yaml"


# --- keys -------------------------------------------------------------------------------


def test_usage_keys_start_with_the_tenant_and_name_the_activity_attempt():
    call = ids.usage_call_key("acme", "acme:conv:C1:1.1", "run-1", "5", 1)
    embed = ids.usage_embedding_key("acme", "acme:index:s", "run-1", "5", 1, "notion:page:x", "p1")

    assert call == "acme:usage:acme:conv:C1:1.1:run-1:5:1"
    assert embed.startswith("acme:usage:") and "notion:page:x" in embed and embed.endswith("p1")
    assert ids.usage_call_key("acme", "acme:conv:C1:1.1", "run-1", "6", 1) != call
    assert ids.usage_call_key("acme", "acme:conv:C1:1.1", "run-1", "5", 2) != call
    assert (
        ids.usage_embedding_key("acme", "acme:index:s", "run-1", "5", 2, "notion:page:x", "p1")
        != embed
    )
    assert ids.usage_call_key("globex", "w", "r", "1", 1) != ids.usage_call_key(
        "acme", "w", "r", "1", 1
    )


# --- recording from call_llm ------------------------------------------------------------


def make_activities(agents, llm, recorder, embedder=None):
    return AgentActivities(
        settings=Settings(model="configured-model"),
        registry=TenantRegistry(
            {agents.tenant_id: runtime_for(agents, FakeSlack(), FakeNotionAPI())}
        ),
        history=InMemoryHistoryStore(),
        idem=InMemoryIdempotencyStore(),
        links=InMemoryTaskLinkStore(),
        llm=llm,
        tool_outputs=InMemoryToolOutputStore(),
        audit=InMemoryAuditStore(),
        agents=seeded_agent_store(agents),
        usage=recorder,
    )


def turn_ctx() -> TurnContext:
    return TurnContext(
        tenant_id=TENANT,
        agent_id="it-helper",
        agent_version=1,
        requester_user_id=ALICE,
        channel="C1",
        thread_ts="1.1",
        channel_kind="channel",
    )


def answer(usage=None) -> LLMResponse:
    return LLMResponse(
        text="done",
        tool_calls=[],
        stop_reason="end_turn",
        usage=usage or Usage(1000, 500, 200, 100, "m"),
    )


def recorder_with(store=None, entries=None, clock=None):
    store = InMemoryUsageStore() if store is None else store
    prices = Prices([price("m")] if entries is None else entries)
    return store, UsageRecorder(store, prices, clock or Clock())


async def test_call_llm_records_one_row_with_agent_version_model_tokens_and_cost(agents):
    store, recorder = recorder_with()
    acts = make_activities(agents, ScriptedLLMClient([answer()]), recorder)

    resp = await ActivityEnvironment().run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")

    assert resp.text == "done"
    [row] = store.events
    assert (row.tenant_id, row.kind, row.agent_id, row.agent_version) == (
        TENANT,
        "llm",
        "it-helper",
        1,
    )
    assert (row.model, row.conversation_id, row.at) == ("m", "acme:conv:C1:1.1", NOV)
    assert (row.input_tokens, row.output_tokens) == (1000, 500)
    assert (row.cache_read_tokens, row.cache_write_tokens) == (200, 100)
    assert row.cost == D("0.003") + D("0.0075") + D("0.00006") + D("0.000375")
    assert row.usage_key.startswith(f"{TENANT}:")


async def test_the_same_attempt_recorded_twice_counts_once(agents):
    store, recorder = recorder_with()
    llm = ScriptedLLMClient([answer(), answer()])
    acts = make_activities(agents, llm, recorder)
    env = ActivityEnvironment()

    await env.run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")
    await env.run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")

    assert len(llm.calls) == 2
    assert len(store.events) == 1


async def test_each_attempt_that_got_an_answer_is_its_own_row(agents):
    store, recorder = recorder_with()
    llm = ScriptedLLMClient([answer(), answer()])
    acts = make_activities(agents, llm, recorder)
    first, retry = ActivityEnvironment(), ActivityEnvironment()
    retry.info = replace(retry.info, attempt=first.info.attempt + 1)

    await first.run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")
    await retry.run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")

    assert len(llm.calls) == 2
    assert len(store.events) == 2
    assert len({e.usage_key for e in store.events}) == 2


async def test_two_calls_of_one_conversation_are_two_rows(agents):
    store, recorder = recorder_with()
    acts = make_activities(agents, ScriptedLLMClient([answer(), answer()]), recorder)
    first, second = ActivityEnvironment(), ActivityEnvironment()
    second.info = replace(second.info, activity_id="other-activity")

    await first.run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")
    await second.run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")

    assert len(store.events) == 2


async def test_the_citation_retry_is_a_model_call_with_its_own_usage_row(agents):
    """Fails if the extra model call for a missing citation is not recorded, or shares the first call's row."""
    store, recorder = recorder_with()
    acts = make_activities(agents, ScriptedLLMClient([answer(), answer()]), recorder)
    first, retry = ActivityEnvironment(), ActivityEnvironment()
    # A distinct activity id: the usage key is built from it, so two rows need two ids.
    retry.info = replace(retry.info, activity_id="citation-retry")
    conv = "acme:conv:C1:1.1"

    await first.run(acts.call_model, turn_ctx(), conv, "ev:s1")
    await retry.run(acts.retry_model_for_citations, turn_ctx(), conv, "ev:s1", "ev:s1:cite")

    assert len(store.events) == 2


async def test_a_call_to_a_model_with_no_price_records_tokens_and_null_cost(agents):
    store, recorder = recorder_with(entries=[])
    acts = make_activities(agents, ScriptedLLMClient([answer()]), recorder)

    await ActivityEnvironment().run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")

    [row] = store.events
    assert row.cost is None and row.input_tokens == 1000


async def test_a_response_without_a_model_name_is_recorded_under_the_configured_model(agents):
    store, recorder = recorder_with()
    resp = answer(Usage(5, 5))
    acts = make_activities(agents, ScriptedLLMClient([resp]), recorder)

    await ActivityEnvironment().run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")

    assert store.events[0].model == "configured-model"


class BrokenStore(InMemoryUsageStore):
    async def record(self, event):
        raise RuntimeError("usage database is down: SECRET-TEXT")


async def no_wait(_seconds):
    return None


class FlakyStore(InMemoryUsageStore):
    def __init__(self, failures):
        super().__init__()
        self.failures = failures
        self.tries = 0

    async def record(self, event):
        self.tries += 1
        if self.tries <= self.failures:
            raise RuntimeError("usage database is down: SECRET-TEXT")
        await super().record(event)


async def test_an_insert_that_fails_twice_then_succeeds_stores_one_row(agents, caplog):
    """Fails if a database blip drops a paid call's usage or stores it twice."""
    store = FlakyStore(failures=2)
    recorder = UsageRecorder(store, Prices([price("m")]), Clock(), sleep=no_wait)
    acts = make_activities(agents, ScriptedLLMClient([answer()]), recorder)

    with caplog.at_level(logging.WARNING):
        await ActivityEnvironment().run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")

    assert store.tries == 3 and len(store.events) == 1
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


async def test_an_insert_that_always_fails_logs_an_error_and_marks_spend_unknown(agents, caplog):
    """Fails if a dropped row is silent, logs content, or leaves the budget blind to the call."""
    from agentos.budgets import BudgetGuard, InMemoryBudgetStore

    store = FlakyStore(failures=99)
    budgets = InMemoryBudgetStore()
    guard = BudgetGuard(budgets, store, Clock())
    await budgets.set_budget(TENANT, "it-helper", D("1000"), ROOT)
    recorder = UsageRecorder(store, Prices([price("m")]), Clock(), guard, no_wait)
    acts = make_activities(agents, ScriptedLLMClient([answer()]), recorder)

    with caplog.at_level(logging.WARNING):
        resp = await ActivityEnvironment().run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")

    assert resp.text == "done" and store.events == []
    [line] = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    for needle in (TENANT, "it-helper", "model=m", "input_tokens=1000", "RuntimeError"):
        assert needle in line
    assert "SECRET-TEXT" not in line and "done" not in line
    assert await guard.stopped_by(TENANT, "it-helper") == "unpriced"


async def test_a_failed_provider_call_records_nothing(agents):
    store, recorder = recorder_with()
    acts = make_activities(agents, ScriptedLLMClient([RuntimeError("down")]), recorder)

    with pytest.raises(RuntimeError):
        await ActivityEnvironment().run(acts.call_llm, turn_ctx(), "acme:conv:C1:1.1")

    assert store.events == []


# --- embedding usage ----------------------------------------------------------------------


def index_activities(recorder, embedder):
    cfg = parse_agents_config(_page_agents())
    notion = make_fake_notion()
    notion.add_page_tree(ROOT_A, a_tree())
    registry = TenantRegistry({TENANT: runtime_for(cfg, FakeSlack(), notion)})
    return IndexActivities(
        registry, InMemoryKnowledgeStore(), embedder, seeded_agent_store(cfg), usage=recorder
    )


async def test_indexing_records_embedding_tokens_against_the_tenant_with_no_agent():
    store, recorder = recorder_with(entries=[price("fake-embed", i="0.1", o="0", cr="0", cw="0")])
    embedder = FakeEmbedder()
    embedder.usage_per_text = 7
    acts = index_activities(recorder, embedder)

    result = await ActivityEnvironment().run(acts.sync_page, TENANT, SCOPE, ROOT_A)

    [row] = store.events
    assert (row.tenant_id, row.kind, row.agent_id, row.agent_version) == (
        TENANT,
        "embedding",
        None,
        None,
    )
    assert row.model == "fake-embed" and row.conversation_id is None
    assert row.input_tokens == 7 * result.chunks and row.output_tokens in (0, None)
    assert row.cost == D(7 * result.chunks) * D("0.1") / D(1_000_000)
    assert row.usage_key.startswith(f"{TENANT}:")


async def test_a_page_that_fails_part_way_records_what_its_finished_batches_cost():
    """Fails if embeddings the endpoint billed before a later batch failed are not counted, or
    the failure is hidden."""
    calls = 0

    async def create(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 3:
            raise ConnectionError("made up")
        data = [SimpleNamespace(index=i, embedding=[0.0, 1.0]) for i in range(len(kwargs["input"]))]
        return SimpleNamespace(data=data, usage=SimpleNamespace(prompt_tokens=11))

    client = SimpleNamespace(embeddings=SimpleNamespace(create=create))
    store, recorder = recorder_with()
    acts = index_activities(
        recorder, OpenAICompatibleEmbedder("k", "http://x.invalid", "bge", 2, client=client)
    )
    acts.registry.get(TENANT).notion_api.set_blocks(
        ROOT_A, [text_block("paragraph", f"{n} " + "word " * 230) for n in range(30)]
    )

    with pytest.raises(ConnectionError):
        await ActivityEnvironment().run(acts.sync_page, TENANT, SCOPE, ROOT_A)

    assert [(e.kind, e.model, e.input_tokens) for e in store.events] == [("embedding", "bge", 22)]
    assert acts.store.pages == {}


async def test_an_unchanged_page_embeds_nothing_and_records_nothing():
    store, recorder = recorder_with()
    acts = index_activities(recorder, FakeEmbedder())
    env = ActivityEnvironment()
    await env.run(acts.sync_page, TENANT, SCOPE, ROOT_A)
    rows = len(store.events)

    again = ActivityEnvironment()
    again.info = replace(again.info, activity_id="second-run")
    await again.run(acts.sync_page, TENANT, SCOPE, ROOT_A)

    assert rows == 1 and len(store.events) == 1


async def test_an_embedding_recorded_twice_by_the_same_attempt_counts_once():
    store, recorder = recorder_with()
    acts = index_activities(recorder, FakeEmbedder())
    env = ActivityEnvironment()

    await env.run(acts.sync_page, TENANT, SCOPE, ROOT_A)
    acts.store.pages.clear()
    acts.store.chunks.clear()
    await env.run(acts.sync_page, TENANT, SCOPE, ROOT_A)

    assert len(store.events) == 1


async def test_an_embedding_redone_by_a_later_attempt_is_its_own_row():
    store, recorder = recorder_with()
    acts = index_activities(recorder, FakeEmbedder())
    first, retry = ActivityEnvironment(), ActivityEnvironment()
    retry.info = replace(retry.info, attempt=first.info.attempt + 1)

    await first.run(acts.sync_page, TENANT, SCOPE, ROOT_A)
    acts.store.pages.clear()
    acts.store.chunks.clear()
    await retry.run(acts.sync_page, TENANT, SCOPE, ROOT_A)

    assert len(store.events) == 2


async def test_an_endpoint_that_reports_no_tokens_records_null_tokens_and_null_cost():
    store, recorder = recorder_with()
    embedder = FakeEmbedder()
    embedder.usage_per_text = None
    acts = index_activities(recorder, embedder)

    await ActivityEnvironment().run(acts.sync_page, TENANT, SCOPE, ROOT_A)

    [row] = store.events
    assert row.input_tokens is None and row.cost is None


# --- aggregation ------------------------------------------------------------------------


def event(
    key, agent="a1", version=1, model="m", at=NOV, cost="1", kind="llm", tokens=(10, 5, 0, 0)
):
    return UsageEvent(
        tenant_id=TENANT,
        usage_key=key,
        kind=kind,
        agent_id=None if kind == "embedding" else agent,
        agent_version=None if kind == "embedding" else version,
        model=model,
        input_tokens=tokens[0],
        output_tokens=tokens[1],
        cache_read_tokens=tokens[2],
        cache_write_tokens=tokens[3],
        cost=None if cost is None else D(cost),
        conversation_id=None,
        at=at,
    )


async def report_for(events, teams, month="2026-11", visible=None):
    store = InMemoryUsageStore()
    for e in events:
        await store.record(e)
    start, end, label = month_bounds(month, NOV)
    groups = await store.totals(TENANT, start, end)
    if visible is not None:
        groups = [g for g in groups if g.agent_id in visible]
    return build_report(label, groups, teams)


async def test_usage_is_grouped_by_agent_team_and_model_with_costs_summed():
    events = [
        event("1", "a1", model="m", cost="1"),
        event("2", "a1", model="m", cost="2"),
        event("3", "a2", model="n", cost="4"),
        event("4", "a3", model="m", cost="8"),
    ]
    teams = {("a1", 1): "IT", ("a2", 1): "IT", ("a3", 1): None}

    report = await report_for(events, teams)

    by_agent = {line.name: line for line in report.by_agent}
    assert by_agent["a1"].totals.calls == 2 and by_agent["a1"].totals.cost == D("3")
    assert by_agent["a1"].team == "IT" and by_agent["a3"].team is None
    by_team = {line.name: line.totals for line in report.by_team}
    assert by_team["IT"].cost == D("7") and by_team[None].cost == D("8")
    by_model = {line.name: line.totals for line in report.by_model}
    assert by_model["m"].cost == D("11") and by_model["n"].cost == D("4")
    assert report.total.cost == D("15") and report.total.calls == 4
    assert report.total.input_tokens == 40 and report.total.output_tokens == 20


async def test_a_team_follows_the_version_that_made_the_call():
    events = [event("1", "a1", version=1, cost="1"), event("2", "a1", version=2, cost="2")]
    teams = {("a1", 1): "IT", ("a1", 2): "HR"}

    report = await report_for(events, teams)

    assert {line.name: line.totals.cost for line in report.by_team} == {"IT": D("1"), "HR": D("2")}
    [agent] = report.by_agent
    assert agent.totals.cost == D("3")


async def test_an_unpriced_call_counts_tokens_but_shows_as_unpriced_not_zero_cost():
    events = [event("1", cost="1"), event("2", cost=None)]

    report = await report_for(events, {("a1", 1): None})

    assert report.total.cost == D("1") and report.total.unpriced_calls == 1
    assert report.total.input_tokens == 20
    [model] = report.by_model
    assert model.totals.unpriced_calls == 1


@pytest.mark.parametrize(
    "month, start, end",
    [
        ("2026-10", datetime(2026, 10, 1, tzinfo=UTC), datetime(2026, 11, 1, tzinfo=UTC)),
        ("2026-11", datetime(2026, 11, 1, tzinfo=UTC), datetime(2026, 12, 1, tzinfo=UTC)),
        ("2026-12", datetime(2026, 12, 1, tzinfo=UTC), datetime(2027, 1, 1, tzinfo=UTC)),
    ],
)
def test_months_are_utc_calendar_months(month, start, end):
    """Fails if a month does not run from the first of the month 00:00 UTC to the first of the next."""
    assert month_bounds(month, NOV) == (start, end, month)


async def test_embedding_usage_is_its_own_line_and_not_in_the_agent_tables():
    events = [event("1", cost="1"), event("e", kind="embedding", model="bge", cost="0.5")]

    report = await report_for(events, {("a1", 1): None})

    assert report.embedding.calls == 1 and report.embedding.cost == D("0.5")
    assert [line.name for line in report.by_agent] == ["a1"]
    assert [line.name for line in report.by_model] == ["m"]
    assert report.total.cost == D("1.5")


async def test_an_embedding_row_with_null_tokens_sums_as_zero_and_is_unpriced():
    row = event("e", kind="embedding", model="bge", cost=None, tokens=(0, 0, 0, 0))
    row = replace(row, input_tokens=None, output_tokens=None)

    report = await report_for([row], {})

    assert report.embedding.input_tokens == 0 and report.embedding.unpriced_calls == 1


def test_the_month_is_yyyy_mm_and_defaults_to_the_current_utc_month():
    assert month_bounds(None, NOV)[2] == "2026-11"
    start, end, label = month_bounds("2026-12", NOV)
    assert (start, end, label) == (
        datetime(2026, 12, 1, tzinfo=UTC),
        datetime(2027, 1, 1, tzinfo=UTC),
        "2026-12",
    )
    for bad in ("2026-13", "2026-1", "nov", "2026-11-01", "0000-01", "99999-01", ""):
        with pytest.raises(ConfigError, match="month"):
            month_bounds(bad, NOV)


# --- the control plane ----------------------------------------------------------------------


@dataclasses.dataclass
class Plane:
    plane: ControlPlane
    usage: InMemoryUsageStore
    agents: InMemoryAgentStore


async def make_plane() -> Plane:
    agents, members, usage = InMemoryAgentStore(), InMemoryMemberStore(), InMemoryUsageStore()
    await members.add_member(TENANT, OWNER, "creator", ROOT)
    await members.add_member(TENANT, OTHER, "creator", ROOT)
    raw = agents_dict()
    raw["admins"] = [ROOT]
    plane = ControlPlane(
        agents,
        members,
        InMemoryAuditStore(),
        TenantsConfig.of(parse_agents_config(raw)),
        NotionGrantChecker(lambda tenant_id: make_fake_notion()),
        usage=usage,
        clock=Clock(),
    )
    return Plane(plane, usage, agents)


async def seeded_plane() -> Plane:
    p = await make_plane()
    await p.plane.add_agent(TENANT, OWNER, "mine", block("IT"))
    await p.plane.add_agent(TENANT, OTHER, "theirs", block("HR"))
    await p.plane.add_agent(TENANT, OTHER, "teamless", block())
    for n, agent in enumerate(["mine", "theirs", "teamless"]):
        await p.usage.record(event(f"k{n}", agent, cost=str(2**n)))
    await p.usage.record(event("emb", kind="embedding", model="bge", cost="0.5"))
    return p


async def test_an_admin_sees_every_agent_and_the_embedding_line():
    p = await seeded_plane()

    report = await p.plane.usage_report(TENANT, ROOT, "2026-11")

    assert {line.name for line in report.by_agent} == {"mine", "theirs", "teamless"}
    assert {line.name for line in report.by_team} == {"IT", "HR", None}
    assert report.embedding is not None and report.total.cost == D("7.5")


async def test_a_creator_sees_only_the_agents_they_created_and_no_embedding_line():
    p = await seeded_plane()

    report = await p.plane.usage_report(TENANT, OWNER, "2026-11")

    assert [line.name for line in report.by_agent] == ["mine"]
    assert [line.name for line in report.by_team] == ["IT"]
    assert [line.name for line in report.by_model] == ["m"]
    assert report.embedding is None and report.total.cost == D("1")


async def test_someone_with_no_role_may_not_read_usage():
    p = await seeded_plane()

    with pytest.raises(Forbidden):
        await p.plane.usage_report(TENANT, "U_OUTSIDER", "2026-11")


async def test_the_month_defaults_to_the_clock_s_month():
    p = await seeded_plane()

    assert (await p.plane.usage_report(TENANT, ROOT)).month == "2026-11"


async def test_the_report_has_no_requester_and_no_per_person_field():
    """Fails if a usage row or the report gains a requester or per-person field."""
    p = await seeded_plane()
    report = await p.plane.usage_report(TENANT, ROOT, "2026-11")

    names = {
        f.name
        for cls in (UsageEvent, usage_module.Totals, usage_module.Line, type(report))
        for f in dataclasses.fields(cls)
    }
    assert not {n for n in names if "user" in n or "requester" in n or "person" in n}
    assert "U_" not in str(report.as_dict())


# --- the JSON API --------------------------------------------------------------------------


@pytest.fixture
async def h():
    harness = ConsoleHarness()
    await harness.seed_members()
    harness.usage.events.clear()
    await harness.plane.add_agent(TENANT, OWNER, "mine", block("IT") | {"name": "mine"})
    await harness.plane.add_agent(TENANT, OTHER, "theirs", block("=HR") | {"name": "theirs"})
    for n, agent in enumerate(["mine", "theirs"]):
        await harness.usage.record(event(f"k{n}", agent, cost=str(2**n)))
    await harness.usage.record(event("emb", kind="embedding", model="bge", cost="0.5"))
    await harness.usage.record(event("np", "mine", model="unknown", cost=None))
    return harness


JSON_HEADERS = {"Content-Type": "application/json"}


async def api_get(h, user, path):
    async with using(await h.signed_in(user)) as client:
        return await client.get(path)


async def get_after_losing_the_role(h, path):
    async with using(await h.signed_in(OTHER)) as client:
        await h.members.remove_member(TENANT, OTHER)
        return await client.get(path)


async def test_the_api_returns_the_same_aggregates_as_the_page_for_an_admin(h):
    """Fails if the JSON API and the usage page show different call counts or total cost for an admin."""
    response = await api_get(h, ROOT, f"/tenants/{TENANT}/usage?month=2026-11")

    assert response.status_code == 200
    body = response.json()
    assert body["month"] == "2026-11"
    assert {line["agent_id"] for line in body["by_agent"]} == {"mine", "theirs"}
    assert body["embedding"]["calls"] == 1
    assert body["total"]["unpriced_calls"] == 1
    assert body["total"]["cost_usd"] == "3.5"
    teams = {line["team"]: line for line in body["by_team"]}
    assert set(teams) == {"IT", "=HR"}
    page = await api_get(h, ROOT, f"{UI}/usage?month=2026-11")
    total_row = re.search(r"<tr><td>2026-11</td>(.*?)</tr>", page.text, re.DOTALL).group(1)
    cells = re.findall(r"<td>(.*?)</td>", total_row, re.DOTALL)
    assert cells[1] == str(body["total"]["calls"])
    assert body["total"]["cost_usd"] in cells[0].replace("$", "")


async def test_the_api_narrows_a_creator_to_their_agents(h):
    response = await api_get(h, OWNER, f"/tenants/{TENANT}/usage?month=2026-11")

    body = response.json()
    assert [line["agent_id"] for line in body["by_agent"]] == ["mine"]
    assert body["embedding"] is None


async def test_the_api_refuses_a_user_without_a_role_and_a_bad_month(h):
    no_role = await get_after_losing_the_role(h, f"/tenants/{TENANT}/usage")
    assert no_role.status_code == 403
    bad = await api_get(h, ROOT, f"/tenants/{TENANT}/usage?month=2026-13")
    assert bad.status_code == 422 and "month" in bad.json()["error"]


async def test_the_api_ignores_a_requester_filter_and_has_no_person_in_the_output(h):
    plain = await api_get(h, ROOT, f"/tenants/{TENANT}/usage?month=2026-11")
    filtered = await api_get(h, ROOT, f"/tenants/{TENANT}/usage?month=2026-11&user=U_ALICE")

    assert filtered.json() == plain.json()
    assert "U_ALICE" not in plain.text and "requester" not in plain.text


# --- the page and the CSV -------------------------------------------------------------------

UI = f"/ui/{TENANT}"


async def test_the_usage_page_shows_totals_tables_and_the_unpriced_note(h):
    """Fails if the usage page shows wrong per-agent call counts or drops the unpriced-call note."""
    response = await api_get(h, ROOT, f"{UI}/usage?month=2026-11")

    assert response.status_code == 200
    rows = re.findall(r"<tr><td>(.*?)</td>(.*?)</tr>", response.text, re.DOTALL)
    by_name = {name: re.findall(r"<td>(.*?)</td>", rest, re.DOTALL) for name, rest in rows}
    assert by_name["mine (IT)"][1] == "2"  # two calls: one priced, one with no price
    assert by_name["theirs (=HR)"][1] == "1"
    assert "1 call with no price" in " ".join(response.text.split())
    assert "No team" not in response.text
    assert '<option value="2026-11" selected>' in response.text
    assert f"{UI}/usage.csv?month=2026-11" in response.text


async def test_the_page_for_a_creator_leaves_out_other_agents_and_embeddings(h):
    response = await api_get(h, OWNER, f"{UI}/usage?month=2026-11")

    assert response.status_code == 200
    assert "mine" in response.text and "theirs" not in response.text
    assert "Embeddings" not in response.text


async def test_a_user_with_no_role_gets_no_usage_page(h):
    response = await get_after_losing_the_role(h, f"{UI}/usage")

    assert response.status_code == 403


async def test_usage_is_linked_from_an_admins_settings_and_a_creators_menu(h):
    """Fails if an admin or a creator has no link that leads to Usage."""
    for user, page in ((ROOT, "settings"), (OWNER, "agents")):
        response = await api_get(h, user, f"{UI}/{page}")
        assert f'href="{UI}/usage"' in response.text


async def test_the_page_with_a_bad_month_says_so(h):
    response = await api_get(h, ROOT, f"{UI}/usage?month=nonsense")

    assert response.status_code == 422 and "month" in response.text


async def test_the_csv_is_the_aggregates_not_the_raw_rows(h):
    response = await api_get(h, ROOT, f"{UI}/usage.csv?month=2026-11")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/csv")
    assert "attachment" in response.headers["content-disposition"]
    assert "usage-2026-11.csv" in response.headers["content-disposition"]
    rows = list(csv.reader(io.StringIO(response.text)))
    sections = {row[0] for row in rows if row}
    assert {"agent", "team", "model", "embedding", "total"} <= sections
    assert "k0" not in response.text and "usage_key" not in response.text
    assert len([r for r in rows if r and r[0] == "agent"]) == 2


async def test_the_csv_neutralises_a_team_name_a_spreadsheet_would_run(h):
    response = await api_get(h, ROOT, f"{UI}/usage.csv?month=2026-11")

    cells = [c for row in csv.reader(io.StringIO(response.text)) for c in row]
    assert "'=HR" in cells and "=HR" not in cells


async def test_the_csv_for_a_creator_has_only_their_agents(h):
    response = await api_get(h, OWNER, f"{UI}/usage.csv?month=2026-11")

    assert "mine" in response.text and "theirs" not in response.text
    assert "embedding" not in {row[0] for row in csv.reader(io.StringIO(response.text)) if row}


async def test_the_csv_download_by_browser_navigation_still_gets_the_security_headers(h):
    navigation = {
        "Sec-Fetch-Site": "cross-site",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Dest": "document",
    }
    async with using(await h.signed_in(ROOT)) as client:
        response = await client.get(f"{UI}/usage.csv?month=2026-11", headers=navigation)
        framed = await client.get(
            f"{UI}/usage.csv?month=2026-11", headers={**navigation, "Sec-Fetch-Dest": "iframe"}
        )

    assert response.status_code == 200
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers["x-content-type-options"] == "nosniff"
    assert "default-src 'self'" in response.headers["content-security-policy"]
    assert response.headers["cache-control"] == "no-store"
    assert framed.status_code == 403
    assert framed.headers["x-frame-options"] == "DENY"


# --- team on the agent definition ----------------------------------------------------------


def parse(**over):
    raw = helper_block()
    raw.update(over)
    return parse_agent("it-helper", raw, 1)


@pytest.mark.parametrize("raw, team", [("  IT  ", "IT"), (None, "")], ids=["a label", "no team"])
def test_a_team_label_is_kept_trimmed_and_round_trips_through_the_definition(raw, team):
    """Fails if a team label is not trimmed, an absent team is not empty, or either is lost in the definition."""
    agent = parse(team=raw)

    assert agent.team == team
    assert agent_definition(agent).get("team", "") == team
    assert ("team" in agent_definition(agent)) == bool(team)
    assert parse_agent("it-helper", agent_definition(agent), agent.version) == agent


@pytest.mark.parametrize(
    "bad", [["IT"], 7, "", "   ", "x" * 65, "IT\nHR", "IT\x00"], ids=lambda v: repr(v)[:12]
)
def test_a_bad_team_label_is_a_config_error(bad):
    with pytest.raises(ConfigError, match="team"):
        parse(team=bad)


# --- reprice ------------------------------------------------------------------------------


from agentos.usage_reprice import reprice
from agentos.worker import startup_price_failure


async def unpriced_store():
    store = InMemoryUsageStore()
    await store.record(event("u1", "a1", model="m-2026-11", cost=None, tokens=(1_000_000, 0, 0, 0)))
    await store.record(event("u2", "a1", model="other", cost=None))
    await store.record(event("p1", "a1", model="m", cost="1"))
    return store


async def test_reprice_prices_the_row_totals_include_it_and_the_stop_clears():
    """Fails if an adjustment is not counted in totals, or does not lift the unknown-spend stop."""
    from agentos.budgets import BudgetGuard, InMemoryBudgetStore

    store, audit = await unpriced_store(), InMemoryAuditStore()
    budgets = InMemoryBudgetStore()
    await budgets.set_budget(TENANT, None, D("100"), ROOT)
    start, end, _ = month_bounds("2026-11", NOV)
    assert (await store.totals(TENANT, start, end))[0].unpriced_calls >= 1

    result = await reprice(
        store,
        audit,
        Prices([price("m", i="3")]),
        TENANT,
        "2026-11",
        write=True,
        identity="operator:x",
        now=NOV,
    )

    assert result.stored == 1 and result.unpriceable == {"other": 1}
    groups = await store.totals(TENANT, start, end)
    assert sum(g.cost for g in groups) == D("4")
    assert sum(g.unpriced_calls for g in groups) == 1
    [ev] = audit.events
    assert (ev.kind, ev.agent_id, ev.tenant_id) == ("usage_repriced", None, TENANT)
    assert ev.target == "2026-11 rows=1" and ev.requester_user_id == "operator:x"
    again = await reprice(
        store,
        audit,
        Prices([price("m", i="3")]),
        TENANT,
        "2026-11",
        write=True,
        identity="o",
        now=NOV,
    )
    assert again.adjustments == [] and len(audit.events) == 1
    guard = BudgetGuard(budgets, store, Clock())
    assert await guard.stopped_by(TENANT, "a1") == "unpriced"  # "other" is still unpriced
    assert len(store.adjustments) == 1


async def test_reprice_is_a_dry_run_unless_told_to_write():
    """Fails if the default run writes an adjustment or an audit event."""
    store, audit = await unpriced_store(), InMemoryAuditStore()

    result = await reprice(
        store, audit, Prices([price("m")]), TENANT, "2026-11", write=False, identity="o", now=NOV
    )

    assert len(result.adjustments) == 1 and result.stored == 0
    assert store.adjustments == {} and audit.events == []


async def test_reprice_leaves_other_tenants_and_months_alone():
    """Fails if a reprice of one tenant and month prices rows of another."""
    store, audit = await unpriced_store(), InMemoryAuditStore()

    other_month = await reprice(
        store, audit, Prices([price("m")]), TENANT, "2026-10", write=True, identity="o", now=NOV
    )
    other_tenant = await reprice(
        store, audit, Prices([price("m")]), "globex", "2026-11", write=True, identity="o", now=NOV
    )

    assert other_month.adjustments == [] == other_tenant.adjustments
    assert store.adjustments == {}


async def test_a_retried_reprice_records_one_event_and_a_new_invocation_records_again():
    """Fails if a reprice retried with the same request ID records a second event, or a new ID does not record again."""
    store, audit = await unpriced_store(), InMemoryAuditStore()
    prices = Prices([price("m", i="3")])

    async def run(request_id):
        return await reprice(
            store,
            audit,
            prices,
            TENANT,
            "2026-11",
            write=True,
            identity="o",
            now=NOV,
            request_id=request_id,
        )

    first = await run("inv-1")
    await store.record(event("u3", "a1", model="m", cost=None, tokens=(1_000_000, 0, 0, 0)))
    retry = await run("inv-1")
    await store.record(event("u4", "a1", model="m", cost=None, tokens=(1_000_000, 0, 0, 0)))
    fresh = await run("inv-2")

    assert (first.stored, retry.stored, fresh.stored) == (1, 1, 1)
    assert [e.kind for e in audit.events] == ["usage_repriced", "usage_repriced"]


def test_the_reprice_command_names_the_variable_it_needs(monkeypatch, capsys):
    """Fails if the command runs without an owner URL, or prints anything but the variable name."""
    from agentos.usage_reprice import main

    monkeypatch.delenv("MY_OWNER_URL", raising=False)

    code = main(["reprice", "--tenant", "acme", "--month", "2026-11", "--url-var", "MY_OWNER_URL"])

    assert code == 2 and "MY_OWNER_URL is not set" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("models", "named"),
    [(["m"], None), (["m", "missing"], "missing"), (["m-2026-01-01"], None), (["nope"], "nope")],
    ids=["priced", "embedder missing", "dated name", "chat missing"],
)
def test_the_worker_refuses_to_start_without_a_price_for_a_model(models, named):
    """Fails if the worker starts with a configured model that has no price, or names the wrong one."""
    failure = startup_price_failure(Prices([price("m")]), "config/prices.yaml", models, NOV)

    if named is None:
        assert failure is None
    else:
        assert f"'{named}'" in failure and "config/prices.yaml" in failure


async def test_an_embedding_with_no_reported_count_is_free_only_at_a_zero_price():
    """Fails if an unreported count under a zero price is unpriced, or under a real price is free."""
    free, paid = InMemoryUsageStore(), InMemoryUsageStore()
    for store, p in ((free, price("e", i="0", o="0", cr="0", cw="0")), (paid, price("e", i="1"))):
        await UsageRecorder(store, Prices([p]), Clock()).embedding(
            tenant_id=TENANT, key="k", model="e", billed=None
        )

    assert free.events[0].cost == D(0) and paid.events[0].cost is None
