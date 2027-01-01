"""The steps that find what a decision makes wrong, in Notion and Google Drive.
``workflows.finding`` calls them in turn.

Rules kept here:

* Every step starts with ``_begin``: the run is still open, the agent is live and still set up for
  this, and neither a switch nor its health stops it. What it reads, it reads by the grants the
  agent has at that moment.
* Each match is checked at its source, under a grant, before its text is read, and nothing of a
  match is lost without a count: a document ends as judged, not opened with a reason, past the
  limit, or without the old value as it is now.
* A step stops after ``STEP_SECONDS``. What it did is stored piece by piece, and what is left to
  do is read from the store, so the next step, or a retry, goes on from there.
* No model call is paid twice for one answer: it is stored under its place in the search and read
  first. The cap on what a decision may cost is checked before each, and counts a cost that is not
  known as reached.
* Everything is read; nothing outside our own database is changed, and nobody is mentioned.
* Temporal history and log lines carry IDs, codes and counts. An error leaves here as the name of
  its type: its message may quote a document.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from decimal import Decimal

from temporalio import activity
from temporalio.exceptions import ApplicationError

from agentos import ids
from agentos import rollout_store as rows
from agentos.activities import AgentActivities
from agentos.audit import agent_identity, canonical_sha256
from agentos.config import AgentVersion, embed_max_distance
from agentos.connector_health import classify
from agentos.connectors.base import DEPLOYMENT_SETUP, SIGN_IN_LOST, UnknownItem
from agentos.connectors.drive import DriveReader
from agentos.connectors.google_iam import EXPORTABLE, MIME_SHEET
from agentos.connectors.notion import NotionAPI, NotionConnector, bulk_priority, normalize_id
from agentos.connectors.registry import error_classes
from agentos.content_store import StoredStep
from agentos.finding import (
    BACKGROUND_PROMPT,
    CHECK_PROMPT,
    FAILED,
    FOLLOW_PROMPT,
    JUDGE_PROMPT,
    NOT_REACHED,
    OFF,
    READ,
    RELIES_PROMPT,
    RELIES_STEPS_PROMPT,
    UNKNOWN,
    Coverage,
    Decision,
    Judged,
    ListChecked,
    Pair,
    Passage,
    Place,
    SourceChecked,
    Verdict,
    Window,
    background_data,
    check_data,
    cut_long,
    follow_data,
    is_exact,
    judge_data,
    mark_near,
    matched_passages,
    matches,
    passages_of_blocks,
    passages_of_sections,
    place,
    read_answers,
    read_background,
    read_check,
    read_lines,
    split,
    storable,
    windows,
    with_background,
)
from agentos.finding import NOT_READ as NOT_READ_YET
from agentos.finding_match import OldValue
from agentos.heartbeats import heartbeats
from agentos.knowledge import reads as knowledge_reads
from agentos.knowledge.drive_search import DriveChecker, connector_of
from agentos.knowledge.embedder import BATCH_SIZE, embed_billed
from agentos.knowledge.notion_text import (
    PageUnavailable,
    fetch_page,
    page_title,
    read_page,
    row_properties,
    unread_fields,
)
from agentos.knowledge.reads import KnowledgeReadStore
from agentos.knowledge.search import PageChecker, readable_roots
from agentos.knowledge.store import ChunkHit, ScannedPage
from agentos.llm import UnreadableReply
from agentos.models import ROLLOUT_KIND, AuditEvent
from agentos.rollout_store import (
    ACTION_OFF,
    BUDGET,
    CAP,
    DRAFT_CHANGED,
    KIND,
    MOVED,
    NO_ANSWER,
    NO_BUDGET,
    NOT_GRANTED,
    NOT_LIVE,
    REFUSED,
    SOURCE_OFF,
    UNREADABLE,
    ListRead,
    Progress,
    Rollout,
    RolloutClosed,
    RolloutPage,
    RolloutStore,
    SourceScanned,
)
from agentos.switches import DRIVE, NOTION, read_state
from agentos.tenants import TenantDisabled
from agentos.tool_catalog import may_use
from agentos.workflows import MAX_TOKENS_STOP

log = logging.getLogger("agentos.rollouts")

CAP_USD = Decimal("0.20")
STEP_SECONDS = 60.0
SCAN_PAGES = 200
LIST_ROWS = 2000
ITEMS_READ = 200
PAGES_OPENED = 60
MEANING_PIECES = 60
MEANING_PAGES = 60
# Documents read for what the others say of the thing decided.
BACKGROUND_PAGES = 20
ITEM_CHARS = 2000  # of an item, what a search by meaning looks at
# A source or a model that does not answer is tried this often before its document is given up.
TRIES = 3

# Why a run ends without a result, as the type of the error a step fails with, besides those
# in ``rollout_store``.
CLOSED = "RolloutClosed"
NO_ACCESS = "NoAccess"  # the person who asked may not use the agent there any more
PAUSED = "Paused"  # the agent, in that channel
ENDINGS = (
    CLOSED,
    NOT_LIVE,
    ACTION_OFF,
    NO_ACCESS,
    PAUSED,
    NO_BUDGET,
    DRAFT_CHANGED,
    "AgentOff",
    "AgentUnavailable",
    "TenantDisabled",
)

_TIME = "time"  # why one step stops asking the model

# Nothing was asked of the source for these, so they take no place among the pages opened.
_NOT_TRIED = (NOT_GRANTED, SOURCE_OFF, REFUSED)

# The documents that were opened and are not only items whose text was looked through.
_OPENED = (rows.JUDGED, rows.TO_JUDGE, rows.NO_MATCH)
AUDIT_TOOL = "find_places"

_CUT = "cut"  # a document judged only in part

_READ_STATES = {
    knowledge_reads.DONE: READ,
    knowledge_reads.READING: NOT_READ_YET,
    knowledge_reads.FAILED: FAILED,
}


@dataclass
class FindRef:
    """What a search is for. ``draft_version`` names the version that is tried, for a test, and
    ``test_run_id`` the test it belongs to; without a version the live one works."""

    tenant_id: str
    rollout_id: str
    draft_version: int | None = None
    test_run_id: str = ""


@dataclass
class FindStep:
    """How a step ended: ``left`` when there is more of the same to do, ``stop`` when no model may
    be asked any more."""

    left: bool = False
    stop: str = ""


@dataclass
class FindCounts:
    """What a search came to, as places."""

    change: int = 0
    unsure: int = 0
    not_judged: int = 0


@dataclass(frozen=True)
class _Now:
    """The run and the agent as they are at the start of a step."""

    ref: FindRef
    run: Rollout
    agent: AgentVersion
    roots: dict[str, str]  # scope to granted root, for every source that may be read
    lists: frozenset[str]  # the Notion lists that may be read
    until: float

    @property
    def tenant_id(self) -> str:
        return self.ref.tenant_id

    @property
    def decision(self) -> Decision:
        assert self.run.decision is not None
        return self.run.decision

    def may_read(self, page: RolloutPage) -> bool:
        return page.list_id in self.lists or any(scope in self.roots for scope in page.scopes)


class _Stop(Exception):
    """No further model call now; the code says why."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


class _NotOpened(Exception):
    """A document that is not read, with the reason code."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _attempt() -> int:
    return activity.info().attempt


def _is_lasting(err: Exception) -> bool:
    """Whether asking again gives the same answer."""
    for errors in error_classes():
        entry = errors.entry_for(err)
        if entry is not None:
            return not entry.retryable
    status = getattr(err, "status_code", None)
    return isinstance(status, int) and 400 <= status < 500 and status not in (408, 429)


def _again(err: Exception) -> ApplicationError:
    """The failure that has Temporal try a step again, after the wait the source named."""
    for errors in error_classes():
        delayed = errors.retry_failure(err)
        if delayed is not None:
            return ApplicationError(
                "no answer now", type=type(err).__name__, next_retry_delay=delayed.next_retry_delay
            )
    return ApplicationError("no answer now", type=type(err).__name__)


@asynccontextmanager
async def _step(ref: FindRef) -> AsyncIterator[None]:
    """Heartbeats while a step runs, and no error of its own that says more than its type."""
    try:
        async with heartbeats():
            yield
    except ApplicationError:
        raise
    except (RolloutClosed, TenantDisabled) as err:
        raise ApplicationError(
            "the run has ended", type=type(err).__name__, non_retryable=True
        ) from None
    except Exception as err:  # noqa: BLE001 - its message may quote a document
        log.warning(
            "finding step failed tenant_id=%s rollout_id=%s error_type=%s",
            ref.tenant_id,
            ref.rollout_id,
            type(err).__name__,
        )
        raise ApplicationError(
            "the step failed", type=type(err).__name__, non_retryable=_is_lasting(err)
        ) from None


class _Sources:
    """Notion and Drive as the agent may read them in one step. Look-ups are kept for the step."""

    def __init__(self, activities: RolloutActivities, now: _Now):
        self._turn = activities.turn
        self._now = now
        self._refused: set[str] = set()
        self._notion: tuple[NotionConnector, NotionAPI, PageChecker] | None = None
        self._drive: tuple[DriveReader, DriveChecker] | None = None

    async def notion(self) -> tuple[NotionConnector, NotionAPI, PageChecker]:
        """Raises ``_NotOpened`` while Notion may not be read."""
        if NOTION in self._refused:
            raise _NotOpened(REFUSED)
        if self._notion is None:
            now = self._now
            connector = await self._turn.reader(now.tenant_id, now.agent, NOTION)
            api = self._turn.registry.get(now.tenant_id).notion_api
            if connector is None or api is None:
                raise _NotOpened(SOURCE_OFF)
            assert isinstance(connector, NotionConnector)
            self._notion = connector, api, PageChecker(api)
        return self._notion

    async def drive(self) -> tuple[DriveReader, DriveChecker]:
        if DRIVE in self._refused:
            raise _NotOpened(REFUSED)
        if self._drive is None:
            now = self._now
            allowed = await self._turn.reader(now.tenant_id, now.agent, DRIVE)
            reader = await self._turn.drive_reader(now.tenant_id)
            if allowed is None or reader is None:
                raise _NotOpened(SOURCE_OFF)
            self._drive = reader, DriveChecker(reader)
        return self._drive

    @asynccontextmanager
    async def asking(self, connector: str) -> AsyncIterator[None]:
        """Turn an error of the source into the reason a document is not opened, or, while
        another try may help, into a failure of the step."""
        try:
            yield
        except (_NotOpened, ApplicationError):
            raise
        except (UnknownItem, PageUnavailable):
            raise _NotOpened(MOVED) from None
        except Exception as err:  # noqa: BLE001 - sorted here, and none is passed on as it is
            lasting = _is_lasting(err)
            now = self._now
            log.warning(
                "source not read tenant_id=%s rollout_id=%s connector=%s error_type=%s",
                now.tenant_id,
                now.ref.rollout_id,
                connector,
                type(err).__name__,
            )
            if classify(connector, err) in (SIGN_IN_LOST, DEPLOYMENT_SETUP):
                self._refused.add(connector)
                await self._turn.note_read_error(now.tenant_id, connector, err)
                raise _NotOpened(REFUSED) from None
            if lasting:
                raise _NotOpened(UNREADABLE) from None
            if _attempt() < TRIES:
                raise _again(err) from None
            raise _NotOpened(NO_ANSWER) from None

    async def open(self, page: RolloutPage) -> RolloutPage:
        """The document as it is now, in passages. Raises ``_NotOpened``."""
        scopes = [scope for scope in page.scopes if scope in self._now.roots]
        if page.connector == DRIVE:
            return await self._open_file(page, scopes)
        return await self._open_page(page, scopes)

    async def _open_file(self, page: RolloutPage, scopes: list[str]) -> RolloutPage:
        reader, checker = await self.drive()
        if not scopes:
            raise _NotOpened(NOT_GRANTED)
        async with self.asking(DRIVE):
            for scope in scopes:
                hit = ChunkHit(scope, page.page_id, 0, "", page.title, page.url, 0.0)
                if await checker.confirm(hit, self._now.roots[scope]):
                    break
            else:
                raise _NotOpened(MOVED)
            file = await reader.get_file(page.page_id)
            if file.mime_type not in EXPORTABLE:
                raise _NotOpened(KIND)
            sections = await reader.export_file(file.id, file.mime_type)
        people = {"owner": file.owners[:1], "last_editor": [file.last_editor]}
        keeper = [
            [role, person.email]
            for role, found in people.items()
            for person in found
            if person is not None and person.email and not person.is_us
        ]
        return replace(
            page,
            title=storable(file.name) or page.title,
            passages=tuple(passages_of_sections(file.name, sections, file.mime_type == MIME_SHEET)),
            keeper={"emails": keeper},
        )

    async def _open_page(self, page: RolloutPage, scopes: list[str]) -> RolloutPage:
        connector, api, checker = await self.notion()
        lists = {normalize_id(grant.id) for grant in connector.grants}
        if not scopes and page.list_id not in lists:
            raise _NotOpened(NOT_GRANTED)
        async with self.asking(NOTION):
            for scope in scopes:
                if await self._is_under(checker, page, scope):
                    raw = await fetch_page(api, page.page_id)
                    break
            else:
                if page.list_id not in lists:
                    raise _NotOpened(MOVED)
                raw = await connector.granted_page(page.page_id)
            content = await read_page(api, page.page_id, raw)
        parent = normalize_id((raw.get("parent") or {}).get("database_id") or "")
        people = {"last_editor": "last_edited_by", "creator": "created_by"}
        editors = [[role, (raw.get(name) or {}).get("id")] for role, name in people.items()]
        return replace(
            page,
            title=storable(content.title) or page.title,
            url=content.url or page.url,
            edited=content.last_edited_time,
            too_deep=content.too_deep,
            passages=tuple(passages_of_blocks(content.title, content.blocks)),
            keeper={"item": parent in lists, "users": [e for e in editors if e[1]]},
        )

    async def _is_under(self, checker: PageChecker, page: RolloutPage, scope: str) -> bool:
        """Whether the page still sits under the scope's root: where it was when it was stored,
        or, moved since, anywhere under it."""
        root = self._now.roots[scope]
        state = await self._turn.knowledge.page_state(self._now.tenant_id, scope, page.page_id)
        if state is not None:
            hit = ChunkHit(
                scope,
                page.page_id,
                0,
                "",
                page.title,
                page.url,
                0.0,
                state.sync.parent_ref,
                state.sync.ancestors,
            )
            if await checker.confirm(hit, root):
                return True
        if normalize_id(page.page_id) == normalize_id(root):
            return False
        return await checker.ancestry(page.page_id, root) is not None


class RolloutActivities:
    """The steps of a search. ``turn`` lends the stores, clients and the gate of a turn."""

    def __init__(
        self,
        turn: AgentActivities,
        store: RolloutStore,
        reads: KnowledgeReadStore,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self.turn = turn
        self._store = store
        self._reads = reads
        self._monotonic = monotonic

    def all(self) -> list:
        return [
            self.scan_stored_text,
            self.read_lists,
            self.open_documents,
            self.judge_documents,
            self.read_items,
            self.find_by_meaning,
            self.finish_finding,
            self.record_reading,
            self.find_people,
        ]

    async def _begin(
        self,
        ref: FindRef,
        states: tuple[str, ...] = (rows.FINDING,),
        until: float | None = None,
    ) -> _Now:
        """The run and its agent now. Fails for good, with one of ``ENDINGS``, when the run may
        not go on. ``until`` is given by a step under way that looks again."""
        turn, tenant_id = self.turn, ref.tenant_id
        turn.registry.get(tenant_id)
        run = await self._store.step(tenant_id, ref.rollout_id, turn.clock(), states)
        if ref.draft_version is None:
            agent = await turn.agents.published(tenant_id, run.agent_id)
        else:
            record = await turn.agents.get_version(tenant_id, run.agent_id, ref.draft_version)
            agent = None if record is None else record.agent()
        if agent is None:
            raise ApplicationError("the agent is not live", type=NOT_LIVE, non_retryable=True)
        await self._gate(run)
        tagged_or_tried = run.channel or ref.draft_version is not None
        if tagged_or_tried and not await self._has_action(tenant_id, agent):
            raise ApplicationError("the action is off", type=ACTION_OFF, non_retryable=True)
        if run.agent_version != agent.version:
            await self._store.note_version(run, agent.version)
        state = await read_state(turn.switches, tenant_id)
        lists = [] if state.connector_off(NOTION) else agent.grants.notion_databases
        return _Now(
            ref,
            run,
            agent,
            readable_roots(agent, state),
            frozenset(normalize_id(grant.id) for grant in lists),
            self._monotonic() + STEP_SECONDS if until is None else until,
        )

    async def _has_action(self, tenant_id: str, agent: AgentVersion) -> bool:
        tools = await self.turn.catalog.tools(tenant_id, agent)
        return any(
            spec.kind == ROLLOUT_KIND and may_use(tools, agent, name)
            for name, spec in tools.items()
        )

    async def _gate(self, run: Rollout) -> None:
        refusal = await self.turn.agent_refusal(run.tenant_id, run.agent_id)
        if refusal is not None:
            raise ApplicationError(
                "the agent may not work now", type=type(refusal).__name__, non_retryable=True
            )

    def _time_is_up(self, now: _Now) -> bool:
        return self._monotonic() >= now.until

    async def _advance(
        self, now: _Now, progress: Progress, found: Iterable[RolloutPage] = ()
    ) -> _Now:
        """The step after ``progress`` was stored, or, when another attempt stored its own
        first, after that one."""
        run = now.run
        if await self._store.advance(run, progress, list(found)):
            return replace(
                now, run=replace(run, progress=progress, progress_no=run.progress_no + 1)
            )
        fresh = await self._store.step(run.tenant_id, run.rollout_id, self.turn.clock())
        return replace(now, run=fresh)

    # --- finding ---------------------------------------------------------------------------

    @activity.defn(name="scan_stored_text")
    async def scan_stored_text(self, ref: FindRef) -> FindStep:
        """Look for the old values in all stored text the agent may read."""
        async with _step(ref):
            now = await self._begin(ref)
            knowledge, values = self.turn.knowledge, now.decision.old_values()
            while not now.run.progress.scanned:
                if self._time_is_up(now):
                    return FindStep(left=True)
                progress = now.run.progress
                batch: list[ScannedPage] = []
                if knowledge is not None:
                    batch = await knowledge.scan_text(
                        now.tenant_id, list(now.roots), progress.after, SCAN_PAGES
                    )
                sources = dict(progress.sources)
                if not batch:
                    documents = None
                    if knowledge is not None:
                        for scope in now.roots:
                            sources.setdefault(scope, SourceScanned())
                        documents = await knowledge.count_documents(now.tenant_id, list(now.roots))
                    done = replace(progress, scanned=True, sources=sources, documents=documents)
                    now = await self._advance(now, done)
                    continue
                for scope, met in _tally(batch).items():
                    sources[scope] = sources.get(scope, SourceScanned()).plus(met)
                found = await asyncio.to_thread(_matching, batch, values)
                after = (batch[-1].scope, batch[-1].page_id)
                now = await self._advance(
                    now, replace(progress, after=after, sources=sources), found
                )
            return FindStep()

    @activity.defn(name="read_lists")
    async def read_lists(self, ref: FindRef) -> FindStep:
        """Look for the old values in every field of the granted Notion lists as they are now,
        and note which items' text to look through later."""
        async with _step(ref):
            now = await self._begin(ref)
            sources, values = _Sources(self, now), now.decision.old_values()
            for grant in now.agent.grants.notion_databases:
                list_id = normalize_id(grant.id)
                while list_id not in now.run.progress.lists:
                    if self._time_is_up(now):
                        return FindStep(left=True)
                    found: list[RolloutPage] = []
                    try:
                        _, api, _ = await sources.notion()
                        async with sources.asking(NOTION):
                            pages = await api.query_database(grant.id, None, LIST_ROWS + 1)
                    except _NotOpened as err:
                        state = OFF if err.reason == SOURCE_OFF else FAILED
                        read = ListRead(state, err.reason)
                    else:
                        read, found = await self._list(now, list_id, pages, values)
                    progress = now.run.progress
                    lists = {**progress.lists, list_id: read}
                    now = await self._advance(now, replace(progress, lists=lists), found)
            return FindStep()

    async def _list(
        self, now: _Now, list_id: str, raw: list[dict], values: Mapping[int, OldValue]
    ) -> tuple[ListRead, list[RolloutPage]]:
        items = [
            RolloutPage(
                NOTION,
                normalize_id(page["id"]),
                list_id=list_id,
                title=storable(page_title(page)),
                url=page.get("url") or "",
                edited=page.get("last_edited_time") or "",
            )
            for page in raw[:LIST_ROWS]
        ]
        texts = [
            [item.title, *(block.text for block in row_properties(page))]
            for item, page in zip(items, raw)
        ]
        hits = await asyncio.to_thread(lambda: [_best(values, parts) for parts in texts])
        found, others = [], []
        for item, via in zip(items, hits):
            if via:
                rank = rows.RANK_EXACT if via == rows.VIA_EXACT else rows.RANK_WEAK
                found.append(replace(item, rank=rank, via=(via, rows.VIA_LIST)))
            else:
                others.append(item)
        stored: set[str] = set()
        scopes = [scope for scope in now.roots if connector_of(scope) == NOTION]
        if self.turn.knowledge is not None:
            asked = [item.page_id for item in others]
            stored = set(await self.turn.knowledge.page_meta(now.tenant_id, scopes, asked))
        unread = sorted(
            (item for item in others if item.page_id not in stored),
            key=lambda item: (item.edited, item.page_id),
            reverse=True,
        )
        waiting = [replace(item, state=rows.TO_SEARCH) for item in unread[:ITEMS_READ]]
        read = ListRead(
            READ,
            rows=len(items),
            more=len(raw) > LIST_ROWS,
            stored=len(stored),
            beyond=len(unread) - len(waiting),
            unread_fields=tuple(sorted({storable(f) for page in raw for f in unread_fields(page)})),
        )
        return read, [*found, *waiting]

    @activity.defn(name="read_items")
    async def read_items(self, ref: FindRef) -> FindStep:
        """Look for the old values in the text of the items latest edited."""
        async with _step(ref):
            now = await self._begin(ref)
            with bulk_priority():
                return await self._read_items(now)

    async def _read_items(self, now: _Now) -> FindStep:
        store, rollout_id = self._store, now.ref.rollout_id
        sources, values = _Sources(self, now), now.decision.old_values()
        looked_at = (rows.SEARCHED, rows.NOT_SEARCHED)
        counts = await store.counts(now.tenant_id, rollout_id)
        done = sum(c.count for c in counts if c.by_item or c.state in looked_at)
        waiting = await store.pages(
            now.tenant_id, rollout_id, rows.TO_SEARCH, max(ITEMS_READ - done, 0)
        )
        for page in waiting:
            if self._time_is_up(now):
                return FindStep(left=True)
            try:
                opened = await sources.open(page)
            except _NotOpened as err:
                after = replace(page, state=rows.NOT_SEARCHED, reason=err.reason)
            else:
                after = await self._searched(page, opened, values)
            await store.settle(now.run, after, rows.TO_SEARCH)
        return FindStep()

    async def _searched(
        self, page: RolloutPage, opened: RolloutPage, values: Mapping[int, OldValue]
    ) -> RolloutPage:
        texts = [passage.text for passage in opened.passages]
        via = await asyncio.to_thread(_best, values, texts)
        page = replace(page, too_deep=opened.too_deep, edited=opened.edited)
        if not via:
            # Its words are kept until the run ends, for the search by meaning.
            words = "\n".join(text for text in texts if text)[:ITEM_CHARS]
            pieces = (words,) if words else ()
            return replace(page, state=rows.SEARCHED, rank=rows.RANK_MEANING, pieces=pieces)
        rank = rows.RANK_EXACT if via == rows.VIA_EXACT else rows.RANK_WEAK
        return replace(page, state=rows.TO_OPEN, rank=rank, via=(via, rows.VIA_ITEM))

    @activity.defn(name="find_by_meaning")
    async def find_by_meaning(self, ref: FindRef) -> FindStep:
        """Look for documents near the decision in meaning, which may say the same in other
        words."""
        async with _step(ref):
            now = await self._begin(ref)
            turn, progress = self.turn, now.run.progress
            if progress.by_meaning or turn.knowledge is None or turn.embedder is None:
                return FindStep()
            if not now.roots and not now.lists:
                return FindStep()
            try:
                step = await self._call(now, "follow", follow_data(now.decision), FOLLOW_PROMPT)
                lines = read_lines(step.reply_text or "")
            except _Stop as err:
                return FindStep(left=True) if err.code == _TIME else FindStep(stop=err.code)
            except _NotOpened:
                lines = []
            changes, model = now.decision.changes, turn.embedder.model
            sentence = "\n".join([now.decision.sentence, *(change.old for change in changes)])
            try:
                now = await self._may_embed(now)
                asked = await self._embed(now, "meaning", [sentence, *lines])
                near = await self._near_items(now, asked)
                now = await self._begin(ref, until=now.until)
            except _Stop as err:
                return FindStep(stop=err.code)
            hits: list[ChunkHit] = []
            for vector in asked:
                hits += await turn.knowledge.search(
                    now.tenant_id, list(now.roots), vector, limit=MEANING_PIECES, embed_model=model
                )
            near += [(hit.distance, _of_hit(hit)) for hit in hits]
            furthest = embed_max_distance(model, turn.settings.embed_max_distance)
            if furthest is not None:
                near = [(distance, page) for distance, page in near if distance <= furthest]
            await self._advance(now, replace(now.run.progress, by_meaning=True), _near(near))
            return FindStep()

    async def _near_items(
        self, now: _Now, asked: list[list[float]]
    ) -> list[tuple[float, RolloutPage]]:
        """The items of lists that hold no old value and may still be read, each with how far
        its text is from what is looked for."""
        store = self._store
        waiting = await store.pages(now.tenant_id, now.ref.rollout_id, rows.SEARCHED, ITEMS_READ)
        items = [page for page in waiting if page.pieces]
        # One request each: a refused one costs nothing, and its items are asked for one by one.
        groups = [items[n : n + BATCH_SIZE] for n in range(0, len(items), BATCH_SIZE)]
        near: list[tuple[float, RolloutPage]] = []
        while groups:
            group = groups.pop(0)
            now = await self._may_embed(now)
            group = [page for page in group if now.may_read(page)]
            if not group:
                continue
            part = f"item:{group[0].page_id}:{len(group)}"
            try:
                vectors = await self._embed(now, part, [page.pieces[0] for page in group])
            except Exception as err:
                if not _is_lasting(err):
                    raise
                if len(group) > 1:
                    groups = [[page] for page in group] + groups
                    continue
                refused = replace(group[0], state=rows.NOT_SEARCHED, reason=FAILED, pieces=())
                await store.settle(now.run, refused, rows.SEARCHED)
                continue
            near += zip(await asyncio.to_thread(_distances, asked, vectors), map(_of_item, group))
        return near

    async def _may_embed(self, now: _Now) -> _Now:
        """The run as it is before something is embedded: what may be read and what may be paid
        can have changed since the last time."""
        now = await self._begin(now.ref, until=now.until)
        stop = await self._may_not_pay(now)
        if stop:
            raise _Stop(stop)
        return now

    async def _embed(self, now: _Now, part: str, texts: list[str]) -> list[list[float]]:
        turn = self.turn

        async def record(billed: int | None) -> None:
            if turn.usage is not None:
                recorded = await turn.usage.embedding(
                    tenant_id=now.tenant_id,
                    key=self._usage_key(now, part),
                    model=turn.embedder.model,
                    billed=billed,
                    conversation_id=now.ref.rollout_id,
                )
                if not recorded.stored:
                    await self._store.mark_spend_unknown(now.run)

        return await embed_billed(turn.embedder, record, texts)

    # --- opening and judging ---------------------------------------------------------------

    @activity.defn(name="open_documents")
    async def open_documents(self, ref: FindRef, rank: int) -> FindStep:
        """Read the documents found, of ``rank`` or better, again at their source."""
        async with _step(ref):
            now = await self._begin(ref)
            sources, values = _Sources(self, now), now.decision.old_values()
            counts = await self._store.counts(now.tenant_id, ref.rollout_id)
            tried = (rows.TO_JUDGE, rows.JUDGED, rows.NO_MATCH, rows.UNOPENED)
            opened = sum(c.count for c in counts if c.state in tried and c.reason not in _NOT_TRIED)
            while True:
                if opened >= PAGES_OPENED:
                    await self._store.past_limit(now.run, rank)
                    return FindStep()
                waiting = await self._store.pages(
                    now.tenant_id, ref.rollout_id, rows.TO_OPEN, PAGES_OPENED - opened, rank
                )
                if not waiting:
                    return FindStep()
                for page in waiting:
                    if self._time_is_up(now):
                        return FindStep(left=True)
                    try:
                        after = await self._opened(await sources.open(page), values)
                    except _NotOpened as err:
                        after = replace(
                            page, state=rows.UNOPENED, reason=err.reason, pieces=(), keeper=None
                        )
                    await self._store.settle(now.run, after, rows.TO_OPEN)
                    opened += after.reason not in _NOT_TRIED

    async def _opened(self, page: RolloutPage, values: Mapping[int, OldValue]) -> RolloutPage:
        def cut() -> tuple[list[Passage], bool]:
            passages = cut_long(mark_near(page.passages, page.pieces), values)
            return passages, bool(matched_passages(passages, values))

        passages, has_match = await asyncio.to_thread(cut)
        if not has_match and page.rank != rows.RANK_MEANING:
            return replace(page, state=rows.NO_MATCH, passages=(), pieces=(), keeper=None)
        return replace(page, state=rows.TO_JUDGE, passages=tuple(passages), pieces=())

    @activity.defn(name="judge_documents")
    async def judge_documents(self, ref: FindRef) -> FindStep:
        """Ask the model about every document that is opened."""
        async with _step(ref):
            now = await self._begin(ref)
            background: str | None = None
            while True:
                waiting = await self._store.pages(now.tenant_id, ref.rollout_id, rows.TO_JUDGE, 1)
                if not waiting:
                    return FindStep()
                try:
                    if background is None:
                        background = await self._background(now)
                    stop = await self._judge(now, waiting[0], background)
                except _Stop as err:
                    stop = err.code
                if stop:
                    return FindStep(left=True) if stop == _TIME else FindStep(stop=stop)

    async def _background(self, now: _Now) -> str:
        """What the team's documents say of the thing decided, for the one who judges a single
        document: asked once a run, before the first is judged. Without it the search goes on."""
        step = await self.turn.content.get_step(now.tenant_id, now.ref.rollout_id, "background")
        try:
            if step is None:
                now, documents = await self._around(now)
                data = await asyncio.to_thread(background_data, now.decision, documents)
                if not data:
                    return ""
                # Asked though the step's time may be up: put off, all would be read again.
                asking = replace(now, until=math.inf)
                step = await self._call(asking, "background", data, BACKGROUND_PROMPT)
        except (_Stop, _NotOpened):
            return ""
        return read_background(step.reply_text or "")

    async def _around(self, now: _Now) -> tuple[_Now, list[tuple[str, list[Passage]]]]:
        """By document, the passages with the old value and those nearest to the decision. What
        was opened for it is noted for the audit log before any of it is used."""
        waiting = {
            page.key: page
            for page in await self._store.pages(
                now.tenant_id, now.ref.rollout_id, rows.TO_JUDGE, PAGES_OPENED
            )
        }
        near = await self._near_the_decision(now, waiting)
        opened = [f"{p.connector}:{p.page_id}" for p, _ in near if p.key not in waiting]
        # Another attempt may have noted its own: both were read.
        while not set(opened) <= set(now.run.progress.around):
            noted = tuple(dict.fromkeys([*now.run.progress.around, *opened]))
            now = await self._advance(now, replace(now.run.progress, around=noted))
        # Opening took a while, and the right to read a document may be gone.
        now = await self._begin(now.ref, until=now.until)
        values = now.decision.old_values()

        def gather() -> list[tuple[str, list[Passage]]]:
            found, told = [], set()
            for page in filter(now.may_read, waiting.values()):
                matched = matched_passages(page.passages, values)
                told |= {(page.key, position) for position in matched}
                found.append((page.title, [p for p in page.passages if p.position in matched]))
            for page, passages in near:
                if now.may_read(page):
                    rest = [p for p in passages if (page.key, p.position) not in told]
                    found.append((page.title, rest))
            return found

        return now, await asyncio.to_thread(gather)

    async def _near_the_decision(
        self, now: _Now, waiting: dict[rows.PageKey, RolloutPage]
    ) -> list[tuple[RolloutPage, list[Passage]]]:
        """The passages nearest to the decision in meaning. A document that waits to be judged
        was opened already, each other one is read as it is now."""
        turn = self.turn
        if turn.knowledge is None or turn.embedder is None or not now.roots:
            return []
        decision = now.decision
        texts = [decision.sentence, *(f"{c.what} {c.old}" for c in decision.changes)]
        now = await self._may_embed(now)
        hits: list[ChunkHit] = []
        for vector in await self._embed(now, "around", texts):
            hits += await turn.knowledge.search(
                now.tenant_id,
                list(now.roots),
                vector,
                limit=BACKGROUND_PAGES,
                embed_model=turn.embedder.model,
            )
        sources, found = _Sources(self, now), []
        for page in _near((hit.distance, _of_hit(hit)) for hit in hits)[:BACKGROUND_PAGES]:
            if self._monotonic() >= now.until - STEP_SECONDS / 2:
                break  # the rest of the step is for the question itself
            known = waiting.get(page.key)
            if known is None:
                try:
                    known = await sources.open(page)
                except _NotOpened:
                    continue
            near = [p for p in mark_near(known.passages, page.pieces) if p.near]
            found.append((known, near))
        return found

    async def _judge(self, now: _Now, page: RolloutPage, background: str) -> str:
        """Judge one document and store its places. Returns why the model may not be asked any
        more, if so: what it had said by then is kept, and the rest is not judged. When only the
        step's time is up nothing is stored: the answers are, and the next step reads them."""
        values = now.decision.old_values()
        matched = await asyncio.to_thread(matched_passages, page.passages, values)
        judged: dict[Pair, Judged] = {}
        stop = cut = ""
        try:
            for number, window in enumerate(windows(page.passages, matched)):
                await self._ask_twice(now, page, window, str(number), judged, background)
                await self._check(now, page, window, str(number), judged, background)
        except _Stop as err:
            if err.code == _TIME:
                return _TIME
            stop, cut = err.code, _CUT
        except _NotOpened:
            cut = _CUT
        pairs = {(position, number) for position, hits in matched.items() for number in hits}
        for pair in pairs - set(judged):
            judged[pair] = Judged(Verdict.NOT_JUDGED)
        after = replace(page, state=rows.JUDGED, reason=cut, passages=())
        places = _places(page, now.decision, judged, matched)
        await self._store.settle(now.run, after, rows.TO_JUDGE, places)
        return stop

    async def _ask_twice(
        self,
        now: _Now,
        page: RolloutPage,
        window: Window,
        key: str,
        judged: dict[Pair, Judged],
        background: str,
    ) -> None:
        """Ask about one window. Where no old value points to a passage the model overlooks some,
        and not the same ones each way: it is asked in two ways, and what either names counts."""
        ways = {key: JUDGE_PROMPT}
        if not window.asked:
            ways = {key: RELIES_PROMPT, f"{key}again": RELIES_STEPS_PROMPT}
        answers: list[dict[Pair, Judged]] = [{} for _ in ways]
        asks = (
            self._ask(now, page, window, k, prompt, said, background)
            for (k, prompt), said in zip(ways.items(), answers)
        )
        ended = await asyncio.gather(*asks, return_exceptions=True)
        for said in answers:
            for pair, answer in said.items():
                judged.setdefault(pair, answer)
        for err in ended:
            if err is not None:
                raise err

    async def _check(
        self,
        now: _Now,
        page: RolloutPage,
        window: Window,
        key: str,
        judged: dict[Pair, Judged],
        background: str,
    ) -> None:
        """Ask whether what is about to be listed is about the thing that was decided. The model
        may think here: few documents get this far, and a wrong word costs people most."""
        claims = sorted(
            (pair, said)
            for pair, said in judged.items()
            if pair[0] in window.shown and said.verdict in (Verdict.CHANGE, Verdict.UNSURE)
        )
        if not claims:
            return
        passages = {p.position: p for p in page.passages}
        data = check_data(now.decision, page.title, passages, window.shown, claims)
        prompt, data = with_background(CHECK_PROMPT, data, background)
        part = f"check:{page.connector}:{page.page_id}:{key}"
        try:
            step = await self._call(now, part, data, prompt, page=page, think=True)
        except _Stop as err:
            if err.code == _TIME:
                raise
            return  # nothing more may be paid: the document is judged, and what was said stays
        for pair in read_check(step.reply_text or "", claims):
            judged[pair] = Judged(Verdict.LEAVE)

    async def _ask(
        self,
        now: _Now,
        page: RolloutPage,
        window: Window,
        key: str,
        prompt: str,
        judged: dict[Pair, Judged],
        background: str,
        last: bool = False,
    ) -> None:
        """Ask about one window, and once more for what was not answered or misquoted. A reply
        that was cut off is asked for in two halves."""
        passages = {p.position: p for p in page.passages}
        data = judge_data(now.decision, page.title, passages, window)
        asked, data = with_background(prompt, data, background)
        step = await self._call(
            now, f"judge:{page.connector}:{page.page_id}:{key}", data, asked, page=page
        )
        missing: tuple[Pair, ...] = window.asked
        if step.stop_reason == MAX_TOKENS_STOP:
            halves = split(window)
            if halves is not None:
                for half, name in zip(halves, "ab"):
                    await self._ask(now, page, half, key + name, prompt, judged, background, last)
                return
        else:
            said, missing = read_answers(
                step.reply_text or "", passages, window, len(now.decision.changes)
            )
            for pair, answer in said.items():
                judged.setdefault(pair, answer)
        missing = tuple(pair for pair in missing if pair not in judged)
        if not missing:
            return
        if last:
            judged.update({pair: Judged(Verdict.UNSURE) for pair in missing})
            return
        near = {p + step for p, _ in missing for step in (-1, 0, 1)}
        shown = tuple(p for p in window.shown if p in near)
        again = Window(shown, missing)
        await self._ask(now, page, again, key + "+", JUDGE_PROMPT, judged, background, last=True)

    async def _call(
        self,
        now: _Now,
        key: str,
        data: str,
        prompt: str = JUDGE_PROMPT,
        states: tuple[str, ...] = (rows.FINDING,),
        page: RolloutPage | None = None,
        think: bool = False,
    ) -> StoredStep:
        """The model's answer under ``key``: the stored one, else a call that is paid once.
        ``page`` is the document it is about, if it is about one."""
        turn, tenant_id, rollout_id = self.turn, now.tenant_id, now.ref.rollout_id
        step = await turn.content.get_step(tenant_id, rollout_id, key)
        if step is not None:
            return step
        if self._time_is_up(now):
            raise _Stop(_TIME)
        # The step's own look may be a minute old, and the right to read the document gone.
        now = await self._begin(now.ref, states, now.until)
        if page is not None and not now.may_read(page):
            raise _NotOpened(NOT_GRANTED)
        stop = await self._may_not_pay(now)
        if stop:
            raise _Stop(stop)
        try:
            resp = await turn.llm.complete(
                prompt,
                [{"role": "user", "content": [{"type": "text", "text": data}]}],
                [],
                think=think,
            )
        except UnreadableReply:
            # It was billed, and nobody can say what it cost.
            await self._store.mark_spend_unknown(now.run)
            raise _Stop(CAP) from None
        except Exception as err:  # noqa: BLE001 - the provider's message may quote the document
            log.warning(
                "judging call failed tenant_id=%s rollout_id=%s error_type=%s",
                tenant_id,
                rollout_id,
                type(err).__name__,
            )
            if _is_lasting(err) or _attempt() >= TRIES:
                raise _NotOpened(NO_ANSWER) from None
            raise _again(err) from None
        if turn.usage is not None:
            recorded = await turn.usage.llm_call(
                tenant_id=tenant_id,
                agent_id=now.agent.agent_id,
                agent_version=now.agent.version,
                conversation_id=rollout_id,
                key=self._usage_key(now, key),
                usage=resp.usage,
                fallback_model=turn.settings.model,
            )
            if not recorded.stored:
                await self._store.mark_spend_unknown(now.run)
        text = storable(resp.text or "")
        answer = StoredStep(resp.stop_reason, [{"type": "text", "text": text}], text)
        return await turn.content.put_step(tenant_id, rollout_id, key, answer)

    def _usage_key(self, now: _Now, part: str) -> str:
        info = activity.info()
        call = ids.usage_call_key(
            now.tenant_id,
            info.workflow_id or now.ref.rollout_id,
            info.workflow_run_id or "",
            info.activity_id,
            info.attempt,
        )
        return ids.usage_part_key(call, part)

    async def _may_not_pay(self, now: _Now) -> str:
        """Why nothing may be paid for now, or "". A cost that is not known counts as the cap."""
        turn, tenant_id, rollout_id = self.turn, now.tenant_id, now.ref.rollout_id
        if turn.budgets is not None:
            reached = await turn.budgets.stop_response(
                tenant_id, now.agent.agent_id, now.agent.name
            )
            if reached is not None:
                return BUDGET
        run = await self._store.get(tenant_id, rollout_id)
        if turn.usage is None or run is None or run.spend_unknown:
            return CAP
        cost, unpriced = await turn.usage.spend_for_conversations(tenant_id, [rollout_id])
        return CAP if unpriced or cost >= CAP_USD else ""

    # --- the end ----------------------------------------------------------------------------

    @activity.defn(name="finish_finding")
    async def finish_finding(self, ref: FindRef, cut: list[str]) -> FindCounts:
        """End the search and store what was checked. ``cut`` says what ended it early."""
        async with _step(ref):
            now = await self._begin(ref, (rows.FINDING, rows.FOUND))
            run = await self._store.end_search(now.tenant_id, ref.rollout_id, self.turn.clock())
            now = replace(now, run=run)
            coverage = run.coverage
            if coverage is None:
                coverage = await self._count(now, cut)
            places = coverage.places
            return FindCounts(
                places.get(Verdict.CHANGE, 0),
                places.get(Verdict.UNSURE, 0),
                places.get(Verdict.NOT_JUDGED, 0),
            )

    @activity.defn(name="record_reading")
    async def record_reading(self, ref: FindRef, stopped: bool) -> None:
        """One audit event for all that a run read, however it ended: counts and document IDs. A
        run that was stopped is closed: a late step adds nothing, and no words of what it read
        stay. A test run writes none, as its
        other reads do not."""
        async with _step(ref):
            store, tenant_id, rollout_id = self._store, ref.tenant_id, ref.rollout_id
            if stopped:
                await store.stop(tenant_id, rollout_id)
            run = await store.get(tenant_id, rollout_id)
            if run is None or run.agent_version is None or ref.draft_version is not None:
                return
            opened: list[str] = []
            for state in (*_OPENED, rows.TO_OPEN, rows.PAST_LIMIT, rows.UNOPENED, rows.SEARCHED):
                pages = await store.pages(tenant_id, rollout_id, state, ITEMS_READ + PAGES_OPENED)
                was_item = state in (rows.TO_OPEN, rows.PAST_LIMIT, rows.UNOPENED)
                opened += [
                    f"{page.connector}:{page.page_id}"
                    for page in pages
                    if not was_item or rows.VIA_ITEM in page.via
                ]
            opened = list(dict.fromkeys([*opened, *run.progress.around]))
            await self.turn.audit.record(
                AuditEvent(
                    tenant_id=tenant_id,
                    event_key=ids.audit_tool_call_key(rollout_id, AUDIT_TOOL),
                    kind="tool_call",
                    agent_id=run.agent_id,
                    agent_version=run.agent_version,
                    requester_user_id=run.requester_user_id,
                    identity=agent_identity(run.agent_id),
                    outcome="error" if stopped else "ok",
                    conversation_id=rollout_id,
                    tool=AUDIT_TOOL,
                    input_sha256=(
                        None if run.decision is None else canonical_sha256(run.decision.to_json())
                    ),
                    read={
                        "stored_documents": sum(
                            met.documents for met in run.progress.sources.values()
                        ),
                        "list_rows": sum(read.rows or 0 for read in run.progress.lists.values()),
                        "opened": len(opened),
                        "opened_ids": opened[: PAGES_OPENED + BACKGROUND_PAGES],
                    },
                )
            )

    async def _count(self, now: _Now, cut: list[str]) -> Coverage:
        store, tenant_id, rollout_id = self._store, now.tenant_id, now.ref.rollout_id

        async def in_state(name: str) -> tuple[list[RolloutPage], list[RolloutPage]]:
            pages = await store.pages(tenant_id, rollout_id, name, PAGES_OPENED)
            readable = [p for p in pages if now.may_read(p)]
            return readable, [p for p in pages if not now.may_read(p)]

        judged, judged_gone = await in_state(rows.JUDGED)
        opened, opened_gone = await in_state(rows.TO_JUDGE)
        values, left = now.decision.old_values(), []
        for page in opened:
            matched = await asyncio.to_thread(matched_passages, page.passages, values)
            pairs = [(position, number) for position, hits in matched.items() for number in hits]
            not_judged = dict.fromkeys(pairs, Judged(Verdict.NOT_JUDGED))
            left += _places(page, now.decision, not_judged, matched)
        gone = {page.key for page in (*judged_gone, *opened_gone)}
        kept = [
            p
            for p in await store.places(tenant_id, rollout_id)
            if rows.PageKey(p.connector, p.page_id) not in gone
        ]
        coverage = _coverage(await store.counts(tenant_id, rollout_id), now.run.progress)
        unopened = dict(coverage.unopened)
        if gone:
            unopened[NOT_GRANTED] = unopened.get(NOT_GRANTED, 0) + len(gone)
        whole = sum(page.reason != _CUT for page in judged)
        coverage = replace(
            coverage,
            sources=await self._sources(now),
            lists=_lists(now),
            judged=whole,
            not_judged=len(judged) - whole + len(opened),
            unopened=unopened,
            places=dict(Counter(str(p.verdict) for p in (*kept, *left))),
            not_searchable=tuple(
                number for number in range(1, len(now.decision.changes) + 1) if number not in values
            ),
            cut=tuple(dict.fromkeys(cut)),
            other_systems=await self._other_systems(tenant_id),
        )
        log.info(
            "search ended tenant_id=%s rollout_id=%s judged=%d places=%d",
            tenant_id,
            rollout_id,
            coverage.judged,
            len(kept) + len(left),
        )
        return await store.keep(now.run, coverage, left, gone)

    async def _sources(self, now: _Now) -> tuple[SourceChecked, ...]:
        reads = await self._reads.all(now.tenant_id)
        progress, grants = now.run.progress, now.agent.grants
        granted = [(NOTION, ids.knowledge_scope(g.id), g.name) for g in grants.notion_pages]
        granted += [(DRIVE, ids.drive_scope(g.id), g.name) for g in grants.drive]
        found = []
        for connector, scope, name in granted:
            if scope not in now.roots:
                found.append(SourceChecked(connector, scope, name, OFF))
                continue
            read, met = reads.get(scope), progress.sources.get(scope)
            under_way = progress.after is not None and progress.after[0] == scope
            if met is None or (not progress.scanned and under_way):
                state = NOT_REACHED
            else:
                state = UNKNOWN if read is None else _READ_STATES[read.state]
            source = SourceChecked(connector, scope, name, state)
            if met is not None:
                notion = connector == NOTION  # a file has no such gaps, and says so of none
                source = replace(
                    source,
                    documents=met.documents,
                    too_deep=met.too_deep,
                    too_deep_unknown=met.too_deep_unknown if notion else 0,
                    headings_unknown=met.headings_unknown if notion else 0,
                )
            if read is not None:
                source = replace(
                    source,
                    read_at=None if read.finished_at is None else read.finished_at.isoformat(),
                    too_large=read.too_large_at is not None,
                    full=read.full_at is not None,
                    deferred=read.deferred,
                    failed=read.failed,
                    unread_files=read.unread_files,
                )
            found.append(source)
        return tuple(found)

    async def _other_systems(self, tenant_id: str) -> tuple[str, ...] | None:
        try:
            names = await self.turn.catalog.system_names(tenant_id)
        except Exception as err:  # noqa: BLE001 - the search is done; this one line is not known
            log.warning(
                "systems not known tenant_id=%s error_type=%s", tenant_id, type(err).__name__
            )
            return None
        return tuple(sorted(names.values()))

    @activity.defn(name="find_people")
    async def find_people(self, ref: FindRef) -> FindStep:
        """Who looks after each document with a place to show."""
        async with _step(ref):
            now = await self._begin(ref, (rows.FOUND,))
            sources = _Sources(self, now)
            while True:
                pages = await self._store.to_name(now.tenant_id, ref.rollout_id, 10)
                if not pages:
                    return FindStep()
                for page in pages:
                    if self._time_is_up(now):
                        return FindStep(left=True)
                    try:
                        keeper = await _KEEPERS[page.connector](sources, page)
                    except _NotOpened:
                        person = {"unknown": True}
                    else:
                        person = {} if keeper is None else await self._in_slack(now, *keeper)
                    await self._store.set_person(now.run, page.key, person)

    async def _in_slack(self, now: _Now, role: str, email: str) -> dict:
        """The full member with this address, as a plain name. Empty: nobody."""
        user = await self.turn.member_by_email(now.tenant_id, email)
        if user is None:
            return {}
        return {"user_id": user.id, "name": storable(user.display_name), "role": role}


# --- who looks after a document -----------------------------------------------------------

Keeper = tuple[str, str]  # the role, the address


async def _keeper_in_notion(sources: _Sources, page: RolloutPage) -> Keeper | None:
    """An item's assignee, else who last edited it; a page's last editor, else who made it: the
    first of them who is a person."""
    connector, api, _ = await sources.notion()
    keeper = page.keeper or {}
    async with sources.asking(NOTION):
        users = [(role, user_id) for role, user_id in keeper.get("users") or []]
        if keeper.get("item"):
            assignee = await connector.assignee_user_id(page.page_id)
            # Who made an item says little of who looks after it.
            users = [user for user in users if user[0] != "creator"]
            users = [("assignee", assignee), *users] if assignee else users
        for role, user_id in users:
            person = await connector.users.person(api, user_id)
            if person is not None and person.get("email"):  # a program has none
                return role, person["email"]
    return None


async def _keeper_in_drive(sources: _Sources, page: RolloutPage) -> Keeper | None:
    """A file's owner, else, in a shared drive, who last edited it."""
    emails = (page.keeper or {}).get("emails") or []
    return (emails[0][0], emails[0][1]) if emails else None


_KEEPERS = {NOTION: _keeper_in_notion, DRIVE: _keeper_in_drive}


# --- without I/O --------------------------------------------------------------------------


def _best(values: Mapping[int, OldValue], texts: Iterable[str]) -> str:
    """How well any of ``texts`` holds an old value: exactly, weakly, or "" not at all."""
    weak = False
    for text in texts:
        found = matches(values, text)
        if is_exact(found):
            return rows.VIA_EXACT
        weak = weak or bool(found)
    return rows.VIA_WEAK if weak else ""


def _matching(batch: list[ScannedPage], values: Mapping[int, OldValue]) -> list[RolloutPage]:
    found = []
    for page in batch:
        body = matches(values, page.text, page.word_edges)
        if is_exact(body):
            via = rows.VIA_EXACT
        else:
            via = _best(values, [page.title, *(page.bare_headings or [])])
            via = via or (rows.VIA_WEAK if body else "")
        if via:
            found.append(
                RolloutPage(
                    connector_of(page.scope),
                    page.page_id,
                    rank=rows.RANK_EXACT if via == rows.VIA_EXACT else rows.RANK_WEAK,
                    via=(via,),
                    scopes=(page.scope,),
                    title=page.title,
                    url=page.url,
                )
            )
    return found


def _tally(batch: list[ScannedPage]) -> dict[str, SourceScanned]:
    met: dict[str, SourceScanned] = {}
    for page in batch:
        one = SourceScanned(
            1, page.too_deep is True, page.too_deep is None, page.bare_headings is None
        )
        met[page.scope] = met.get(page.scope, SourceScanned()).plus(one)
    return met


def _distances(asked: Sequence[Sequence[float]], texts: Sequence[Sequence[float]]) -> list[float]:
    """How far each text is from the nearest of what is looked for, as the index measures it."""

    def distance(a: Sequence[float], b: Sequence[float]) -> float:
        size = math.hypot(*a) * math.hypot(*b)
        return 1 - math.sumprod(a, b) / size if size else 1.0

    return [min(distance(one, text) for one in asked) for text in texts]


def _of_hit(hit: ChunkHit) -> RolloutPage:
    return RolloutPage(
        connector_of(hit.scope),
        hit.page_id,
        rank=rows.RANK_MEANING,
        via=(rows.VIA_MEANING,),
        scopes=(hit.scope,),
        title=hit.title,
        url=hit.url,
        pieces=(hit.text,),
    )


def _of_item(item: RolloutPage) -> RolloutPage:
    return replace(item, state=rows.TO_OPEN, via=(rows.VIA_ITEM, rows.VIA_MEANING))


def _near(hits: Iterable[tuple[float, RolloutPage]]) -> list[RolloutPage]:
    """The documents of the hits, nearest first, each with all that was found of it."""
    found: dict[rows.PageKey, RolloutPage] = {}
    for _, hit in sorted(hits, key=lambda pair: pair[0]):
        page = found.get(hit.key)
        if page is None:
            full = len(found) >= MEANING_PAGES
            page = replace(hit, state=rows.PAST_LIMIT) if full else hit
        found[hit.key] = replace(
            page,
            scopes=tuple(sorted({*page.scopes, *hit.scopes})),
            pieces=tuple(dict.fromkeys([*page.pieces, *hit.pieces])),
        )
    return list(found.values())


def _places(
    page: RolloutPage,
    decision: Decision,
    judged: Mapping[Pair, Judged],
    matched: Mapping[int, Mapping],
) -> list[Place]:
    passages = {p.position: p for p in page.passages}
    return [
        place(
            page.connector,
            page.page_id,
            passages[position],
            number,
            decision.changes[number - 1],
            answer,
            matched.get(position, {}).get(number, ()),
        )
        for (position, number), answer in sorted(judged.items())
    ]


def _coverage(counts: list[rows.PageCount], progress: Progress) -> Coverage:
    """What the rows of the documents and the progress say of what was checked."""

    def total(*states: str, near: bool | None = None) -> int:
        return sum(
            c.count
            for c in counts
            if c.state in states and near in (None, c.rank == rows.RANK_MEANING)
        )

    unopened: Counter[str] = Counter()
    for c in counts:
        if c.state == rows.UNOPENED and c.rank != rows.RANK_MEANING:
            unopened[c.reason] += c.count
    lists = progress.lists.values()
    return Coverage(
        documents=progress.documents,
        items_read=total(rows.SEARCHED) + sum(c.count for c in counts if c.by_item),
        items_stored=sum(read.stored for read in lists),
        items_failed=total(rows.NOT_SEARCHED),
        items_not_read=total(rows.TO_SEARCH) + sum(read.beyond for read in lists),
        items_too_deep=sum(c.count for c in counts if c.item_too_deep),
        not_there=total(rows.NO_MATCH),
        unopened=dict(unopened),
        past_limit=total(rows.PAST_LIMIT, near=False),
        not_reached=total(rows.TO_OPEN, near=False),
        near_unopened=total(rows.UNOPENED, rows.PAST_LIMIT, rows.TO_OPEN, near=True),
        by_meaning=progress.by_meaning,
    )


def _lists(now: _Now) -> tuple[ListChecked, ...]:
    found = []
    for grant in now.agent.grants.notion_databases:
        list_id = normalize_id(grant.id)
        read = now.run.progress.lists.get(list_id)
        if list_id not in now.lists:
            read = ListRead(OFF, SOURCE_OFF)
        elif read is None:
            read = ListRead(NOT_REACHED)
        found.append(
            ListChecked(
                list_id,
                grant.name,
                read.state,
                read.reason,
                read.rows,
                read.more,
                read.unread_fields,
            )
        )
    return tuple(found)
