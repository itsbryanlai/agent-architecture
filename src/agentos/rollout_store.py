"""What a run that looks for the effects of a decision keeps: the run, the documents it looked at
and the places it found.

Rules kept here:

* A step writes only while the run is in the state the step belongs to; else ``RolloutClosed``.
  So a run that was replaced, or whose search has ended, changes no more, whoever still works.
* A document has one row however often it is found, and its state says what is left to do. A
  change of state names the state it starts from, so a repeated step does nothing twice.
* ``advance`` moves the progress together with what the step found, and only from the progress
  the step has read. Two attempts of one step can't both count.
* ``MOVES`` says which state follows which. Nothing else changes the state of a run.
* A thread has one open run. ``claim`` decides in one transaction what a new one does about the
  one that is there.
* The words of documents and the addresses of their keepers go when the search ends, and those of
  the thread when the run does. ``rollout_places`` keeps what is shown.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Protocol

from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from agentos.decision_thread import Thread
from agentos.finding import Coverage, Decision, Passage, Place, Verdict
from agentos.stores import tenant_transaction

# --- the states of a run ---
READING = "reading"  # the thread
WAITING = "waiting"  # for an answer to its question
FINDING = "finding"
FOUND = "found"  # the search has ended, nothing is posted yet
POSTING = "posting"
DONE = "done"
REPLACED = "replaced"
DIED = "died"
ENDED = "ended"  # stopped by a rule, such as a switch
# A thread has at most one run in one of these.
OPEN_STATES = (READING, WAITING, FINDING, FOUND)
# The states that may follow each. A run in a state without any is over.
MOVES: dict[str, tuple[str, ...]] = {
    READING: (WAITING, FINDING, REPLACED, DIED, ENDED),
    WAITING: (FINDING, REPLACED, ENDED),
    FINDING: (FOUND, REPLACED, DIED, ENDED),
    FOUND: (POSTING, REPLACED, DIED, ENDED),
    POSTING: (DONE, ENDED),
    DONE: (),
    REPLACED: (),
    DIED: (),
    ENDED: (),
}
# A run that works and took no step for this long is dead: nothing tries a step again as long.
DEAD_AFTER = timedelta(minutes=35)
# How often a new run looks again when others take and leave the thread at the same moment.
CLAIM_TRIES = 5


def _before(state: str) -> list[str]:
    """The states that ``state`` may follow."""
    return [before for before, after in MOVES.items() if state in after]


# --- what a new run finds in its thread ---
STARTED = "started"  # it is the thread's run now
AGAIN = "again"  # the same message has a run already, or this run is over
BUSY = "busy"  # another one works there, for somebody else

# --- the states of a document ---
TO_SEARCH = "to_search"  # an item whose text is not looked through yet
SEARCHED = "searched"  # and nothing was in it
NOT_SEARCHED = "not_searched"  # and could not be opened; ``reason`` says why
TO_OPEN = "found"  # to be opened
UNOPENED = "unopened"  # could not be; ``reason`` says why
TO_JUDGE = "read"  # its passages are stored
JUDGED = "judged"
NO_MATCH = "no_match"  # as it is now, the old value is not in it
PAST_LIMIT = "past_limit"

# --- why a document could not be opened ---
MOVED = "moved"  # gone, or no longer where the agent's grants reach
NOT_GRANTED = "not_granted"
SOURCE_OFF = "source_off"
REFUSED = "refused"  # the source refuses the connection
UNREADABLE = "unreadable"  # the source refuses this one document
NO_ANSWER = "no_answer"
KIND = "kind"  # a file of a kind that is not read

# --- why a run ends without a result, as the type of the error a step fails with ---
NOT_LIVE = "AgentNotLive"
ACTION_OFF = "ActionOff"  # the deployment or the agent's creator took the action away
NO_BUDGET = "NoBudget"
DRAFT_CHANGED = "DraftChanged"  # the version that is tried, since its test began

# Why a search stops asking the model.
CAP = "cap"
BUDGET = "budget"

# --- how it was found ---
VIA_EXACT = "exact"
VIA_WEAK = "weak"
VIA_LIST = "list"
VIA_ITEM = "item"
VIA_MEANING = "meaning"

RANK_EXACT, RANK_WEAK, RANK_MEANING = 0, 1, 2


class RolloutClosed(Exception):
    """The run is not in the state the step belongs to: it was replaced, or has ended."""


@dataclass(frozen=True)
class SourceScanned:
    """What going through one source met, as counts of documents."""

    documents: int = 0
    too_deep: int = 0
    too_deep_unknown: int = 0
    headings_unknown: int = 0

    def plus(self, other: SourceScanned) -> SourceScanned:
        return SourceScanned(
            self.documents + other.documents,
            self.too_deep + other.too_deep,
            self.too_deep_unknown + other.too_deep_unknown,
            self.headings_unknown + other.headings_unknown,
        )


@dataclass(frozen=True)
class ListRead:
    state: str
    reason: str = ""
    rows: int | None = None
    more: bool = False
    stored: int = 0  # items the index holds with a granted page
    beyond: int = 0  # items whose text is past the limit
    unread_fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class Progress:
    """How far the search came. ``after`` is the last document gone through (scope, page ID)."""

    after: tuple[str, str] | None = None
    scanned: bool = False
    sources: dict[str, SourceScanned] = field(default_factory=dict)
    documents: int | None = None
    lists: dict[str, ListRead] = field(default_factory=dict)
    by_meaning: bool = False
    # Documents opened only for what they say of the thing decided, as "connector:page ID".
    around: tuple[str, ...] = ()

    def to_json(self) -> dict:
        return {
            "after": list(self.after) if self.after else None,
            "scanned": self.scanned,
            "sources": {scope: vars(source) for scope, source in self.sources.items()},
            "documents": self.documents,
            "lists": {list_id: vars(read) for list_id, read in self.lists.items()},
            "by_meaning": self.by_meaning,
            "around": list(self.around),
        }

    @classmethod
    def from_json(cls, raw: dict) -> Progress:
        if not raw:
            return cls()
        after = raw["after"]
        lists = {
            list_id: ListRead(**{**read, "unread_fields": tuple(read["unread_fields"])})
            for list_id, read in raw["lists"].items()
        }
        sources = {scope: SourceScanned(**source) for scope, source in raw["sources"].items()}
        return cls(
            (after[0], after[1]) if after else None,
            raw["scanned"],
            sources,
            raw["documents"],
            lists,
            raw["by_meaning"],
            tuple(raw.get("around", ())),
        )


@dataclass(frozen=True)
class Rollout:
    tenant_id: str
    rollout_id: str
    agent_id: str
    created_at: datetime
    last_step_at: datetime
    state: str = READING
    requester_user_id: str = ""
    channel: str = ""  # empty for a run without a thread
    thread_ts: str = ""
    event_key: str = ""  # the message that asked for it
    decision: Decision | None = None
    progress: Progress = field(default_factory=Progress)
    progress_no: int = 0
    spend_unknown: bool = False  # a paid call whose cost could not be stored
    agent_version: int | None = None  # the version that last took a step
    coverage: Coverage | None = None
    asked_text: str = ""  # the words of the person who asked, until the run ends
    thread: Thread | None = None  # until the run ends
    thread_cursor: str | None = None  # where the next page of the thread begins


@dataclass(frozen=True)
class Claimed:
    """What a new run may do. ``other`` is the run it replaced, or the one that works there."""

    outcome: str
    other: Rollout | None = None


def _yields(old: Rollout, new: Rollout) -> str:
    """The state the thread's open run goes to for a new one, or "" when it goes on."""
    if old.state == WAITING:
        return REPLACED
    if new.created_at - old.last_step_at > DEAD_AFTER:
        return DIED
    return REPLACED if old.requester_user_id == new.requester_user_id else ""


@dataclass(frozen=True)
class PageKey:
    connector: str
    page_id: str


@dataclass(frozen=True)
class RolloutPage:
    connector: str
    page_id: str
    state: str = TO_OPEN
    rank: int = RANK_EXACT
    via: tuple[str, ...] = ()
    scopes: tuple[str, ...] = ()
    list_id: str = ""
    reason: str = ""
    title: str = ""
    url: str = ""
    edited: str = ""
    too_deep: bool = False
    pieces: tuple[str, ...] = ()
    passages: tuple[Passage, ...] = ()
    # Who looks after it, as the source has it: Notion user IDs or addresses, by role.
    keeper: dict | None = None
    # Who that is in Slack: ``user_id``, ``name`` and ``role``. Empty: nobody. None, or
    # ``unknown``: not known.
    person: dict | None = None

    @property
    def key(self) -> PageKey:
        return PageKey(self.connector, self.page_id)


@dataclass(frozen=True)
class PageCount:
    """How many documents of a run are alike in these."""

    state: str
    reason: str
    rank: int
    by_item: bool
    item_too_deep: bool  # an item of a list, with text that lies deeper than is read
    count: int


def _merged(old: RolloutPage, new: RolloutPage) -> RolloutPage:
    """One document found again. An item that waits to be looked through is to be opened now."""
    waiting = old.state in (TO_SEARCH, SEARCHED, NOT_SEARCHED) and new.state != TO_SEARCH
    return replace(
        old,
        state=new.state if waiting else old.state,
        reason="" if waiting else old.reason,
        rank=min(old.rank, new.rank),
        via=tuple(sorted({*old.via, *new.via})),
        scopes=tuple(sorted({*old.scopes, *new.scopes})),
        list_id=old.list_id or new.list_id,
        pieces=old.pieces or new.pieces,
    )


def _in_turn(pages: list[RolloutPage]) -> list[RolloutPage]:
    """The best matches first, and of those the latest edited."""
    ordered = sorted(pages, key=lambda p: (p.connector, p.page_id))
    ordered.sort(key=lambda p: p.edited, reverse=True)
    return sorted(ordered, key=lambda p: p.rank)


class RolloutStore(Protocol):
    async def open(self, rollout: Rollout) -> bool:
        """Insert a run. True when it is there and its own, also from an earlier attempt; False
        when its thread has another open one."""
        ...

    async def claim(self, rollout: Rollout) -> Claimed:
        """Take the thread for a new run, in one transaction. A repeat goes on as the first."""
        ...

    async def get(self, tenant_id: str, rollout_id: str) -> Rollout | None: ...

    async def read_on(self, run: Rollout, thread: Thread, cursor: str | None) -> bool:
        """Store what was read of the thread, with where the next page begins. False, and
        nothing is stored, when another attempt has read on since ``run`` was."""
        ...

    async def move(
        self,
        run: Rollout,
        state: str,
        now: datetime,
        decision: Decision | None = None,
        thread: Thread | None = None,
    ) -> Rollout:
        """The run in the state that follows, with its decision and its thread where they are
        given. Raises ``RolloutClosed`` where that state may not follow."""
        ...

    async def step(
        self, tenant_id: str, rollout_id: str, now: datetime, states: Sequence[str] = (FINDING,)
    ) -> Rollout:
        """The run, at the start of a step that belongs to ``states``. Notes that it is alive."""
        ...

    async def advance(
        self, run: Rollout, progress: Progress, pages: Collection[RolloutPage]
    ) -> bool:
        """Store how far the search came and what was found. False, and nothing is stored, when
        the progress is not the one ``run`` was read with."""
        ...

    async def pages(
        self, tenant_id: str, rollout_id: str, state: str, limit: int, rank: int = RANK_MEANING
    ) -> list[RolloutPage]:
        """The next documents in ``state``, of ``rank`` or better: the best matches first, and of
        those the latest edited."""
        ...

    async def documents(
        self, tenant_id: str, rollout_id: str, page_ids: Collection[str]
    ) -> list[RolloutPage]:
        """Those of the run's documents that have one of these IDs, in whatever state."""
        ...

    async def settle(
        self, run: Rollout, page: RolloutPage, before: str, places: Collection[Place] = ()
    ) -> bool:
        """Store ``page`` as it is now, with its places. False, and nothing is stored, when the
        document is not in the state ``before``."""
        ...

    async def past_limit(self, run: Rollout, rank: int) -> int:
        """Leave what still waits to be opened, of ``rank`` or better, unopened."""
        ...

    async def mark_spend_unknown(self, run: Rollout) -> None: ...

    async def note_version(self, run: Rollout, agent_version: int) -> None: ...

    async def counts(self, tenant_id: str, rollout_id: str) -> list[PageCount]: ...

    async def places(self, tenant_id: str, rollout_id: str) -> list[Place]:
        """In the order of the documents and of the passages in them."""
        ...

    async def end_search(self, tenant_id: str, rollout_id: str, now: datetime) -> Rollout:
        """Nothing is found, opened or judged after this. Again: the same run."""
        ...

    async def keep(
        self,
        run: Rollout,
        coverage: Coverage,
        places: Collection[Place],
        gone: Collection[PageKey],
    ) -> Coverage:
        """Store what was checked, once; the first one stands. ``places`` are added, those of
        the documents in ``gone`` are deleted, and so are the text of every document and the
        keeper of one without a place to show."""
        ...

    async def stop(self, tenant_id: str, rollout_id: str) -> None:
        """Close a run whose search was stopped, unless something else has closed it, and delete
        all it keeps of documents: there is nothing to show. Which ones it opened stays."""
        ...

    async def to_name(self, tenant_id: str, rollout_id: str, limit: int) -> list[RolloutPage]:
        """The documents with a place to show whose person is not known yet."""
        ...

    async def set_person(self, run: Rollout, key: PageKey, person: dict) -> None:
        """Who looks after the document. What the source said of its keeper goes."""
        ...

    async def end(self, tenant_id: str, rollout_id: str, state: str) -> None:
        """Close a run that is not over, where ``state`` may follow. The words of its thread and
        of its documents go."""
        ...


_RUN = (
    "tenant_id, rollout_id, agent_id, created_at, last_step_at, state, requester_user_id,"
    " channel, thread_ts, event_key, decision, progress, progress_no, spend_unknown, agent_version,"
    " coverage, asked_text, thread, thread_cursor"
)
_PAGE = (
    "connector, page_id, state, rank, via, scopes, list_id, reason, title, url, edited,"
    " too_deep, pieces, passages, keeper, person"
)
_KEY = "tenant_id = %(t)s AND rollout_id = %(r)s"
# Whether the document ``p`` has a place to show.
_SHOWN = f"""EXISTS (
  SELECT 1 FROM rollout_places x
  WHERE x.tenant_id = p.tenant_id AND x.rollout_id = p.rollout_id
    AND x.connector = p.connector AND x.page_id = p.page_id
    AND x.verdict <> '{Verdict.LEAVE}')"""


def _run(row: tuple) -> Rollout:
    *plain, decision, progress, progress_no, spend_unknown, agent_version = row[:15]
    coverage, asked_text, thread, thread_cursor = row[15:]
    return Rollout(
        *plain,
        decision=None if decision is None else Decision.from_json(decision),
        progress=Progress.from_json(progress),
        progress_no=progress_no,
        spend_unknown=spend_unknown,
        agent_version=agent_version,
        coverage=None if coverage is None else Coverage.from_json(coverage),
        asked_text=asked_text or "",
        thread=None if thread is None else Thread.from_json(thread),
        thread_cursor=thread_cursor,
    )


def _page(row: tuple) -> RolloutPage:
    *plain, via, scopes, list_id, reason, title, url, edited, too_deep = row[:12]
    pieces, passages, keeper, person = row[12:]
    return RolloutPage(
        *plain,
        tuple(via),
        tuple(scopes),
        list_id,
        reason,
        title,
        url,
        edited,
        too_deep,
        tuple(pieces or ()),
        tuple(Passage(**p) for p in passages or ()),
        keeper,
        person,
    )


def _json(value: dict | None) -> Jsonb | None:
    return None if value is None else Jsonb(value)


class PostgresRolloutStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    @staticmethod
    async def _insert(conn, rollout: Rollout) -> bool:
        """Whether the row is new. A run that takes the same thread at once is waited for."""
        cur = await conn.execute(
            """
            INSERT INTO rollouts (tenant_id, rollout_id, agent_id, created_at, last_step_at,
              state, requester_user_id, channel, thread_ts, event_key, decision, asked_text,
              thread)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (
                rollout.tenant_id,
                rollout.rollout_id,
                rollout.agent_id,
                rollout.created_at,
                rollout.last_step_at,
                rollout.state,
                rollout.requester_user_id,
                rollout.channel,
                rollout.thread_ts,
                rollout.event_key,
                None if rollout.decision is None else Jsonb(rollout.decision.to_json()),
                rollout.asked_text or None,
                None if rollout.thread is None else Jsonb(rollout.thread.to_json()),
            ),
        )
        return cur.rowcount > 0

    async def claim(self, rollout: Rollout) -> Claimed:
        thread = {"t": rollout.tenant_id, "c": rollout.channel, "ts": rollout.thread_ts}
        here = "tenant_id = %(t)s AND channel = %(c)s AND thread_ts = %(ts)s"
        async with tenant_transaction(self._pool, rollout.tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_RUN} FROM rollouts WHERE {here} AND event_key = %(event)s",
                thread | {"event": rollout.event_key},
            )
            same = [_run(row) for row in await cur.fetchall()]
            if own := [run for run in same if run.rollout_id == rollout.rollout_id]:
                if own[0].state not in OPEN_STATES:
                    return Claimed(AGAIN)
                # An earlier attempt may have replaced one and not said so.
                cur = await conn.execute(
                    f"SELECT {_RUN} FROM rollouts WHERE {here} AND state = '{REPLACED}'"
                    " ORDER BY created_at DESC LIMIT 1",
                    thread,
                )
                row = await cur.fetchone()
                return Claimed(STARTED, None if row is None else _run(row))
            if same:
                return Claimed(AGAIN)
            replaced = None
            for _ in range(CLAIM_TRIES):
                if await self._insert(conn, rollout):
                    return Claimed(STARTED, replaced)
                cur = await conn.execute(
                    f"SELECT {_RUN} FROM rollouts WHERE {here} AND state = ANY(%(open)s)"
                    " FOR UPDATE",
                    thread | {"open": list(OPEN_STATES)},
                )
                row = await cur.fetchone()
                if row is None:
                    continue  # it ended meanwhile
                old = _run(row)
                if old.event_key == rollout.event_key:
                    return Claimed(AGAIN)
                state = _yields(old, rollout)
                if not state:
                    return Claimed(BUSY, old)
                await self._close(conn, rollout.tenant_id, old.rollout_id, state)
                replaced = old if state == REPLACED else None
        raise RuntimeError("the thread could not be taken")  # tried again as a step

    async def read_on(self, run: Rollout, thread: Thread, cursor: str | None) -> bool:
        async with tenant_transaction(self._pool, run.tenant_id) as conn:
            cur = await conn.execute(
                "UPDATE rollouts SET thread = %(thread)s, thread_cursor = %(cursor)s"
                f" WHERE {_KEY} AND state = '{READING}'"
                " AND thread_cursor IS NOT DISTINCT FROM %(before)s",
                {
                    "t": run.tenant_id,
                    "r": run.rollout_id,
                    "thread": Jsonb(thread.to_json()),
                    "cursor": cursor,
                    "before": run.thread_cursor,
                },
            )
            return cur.rowcount > 0

    async def move(
        self,
        run: Rollout,
        state: str,
        now: datetime,
        decision: Decision | None = None,
        thread: Thread | None = None,
    ) -> Rollout:
        async with tenant_transaction(self._pool, run.tenant_id) as conn:
            cur = await conn.execute(
                f"""
                UPDATE rollouts SET state = %(state)s,
                  last_step_at = GREATEST(last_step_at, %(now)s),
                  decision = COALESCE(%(decision)s, decision),
                  thread = COALESCE(%(thread)s, thread)
                WHERE {_KEY} AND state = ANY(%(before)s) RETURNING {_RUN}
                """,
                {
                    "t": run.tenant_id,
                    "r": run.rollout_id,
                    "state": state,
                    "now": now,
                    "decision": None if decision is None else Jsonb(decision.to_json()),
                    "thread": None if thread is None else Jsonb(thread.to_json()),
                    "before": _before(state),
                },
            )
            row = await cur.fetchone()
        if row is None:
            raise RolloutClosed(run.rollout_id)
        return _run(row)

    async def open(self, rollout: Rollout) -> bool:
        async with tenant_transaction(self._pool, rollout.tenant_id) as conn:
            await self._insert(conn, rollout)
            cur = await conn.execute(
                f"SELECT 1 FROM rollouts WHERE {_KEY}",
                {"t": rollout.tenant_id, "r": rollout.rollout_id},
            )
            return await cur.fetchone() is not None

    async def get(self, tenant_id: str, rollout_id: str) -> Rollout | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_RUN} FROM rollouts WHERE {_KEY}", {"t": tenant_id, "r": rollout_id}
            )
            row = await cur.fetchone()
        return None if row is None else _run(row)

    async def step(
        self, tenant_id: str, rollout_id: str, now: datetime, states: Sequence[str] = (FINDING,)
    ) -> Rollout:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"UPDATE rollouts SET last_step_at = GREATEST(last_step_at, %(now)s)"
                f" WHERE {_KEY} AND state = ANY(%(states)s) RETURNING {_RUN}",
                {"t": tenant_id, "r": rollout_id, "now": now, "states": list(states)},
            )
            row = await cur.fetchone()
        if row is None:
            raise RolloutClosed(rollout_id)
        return _run(row)

    @staticmethod
    async def _hold(conn, run: Rollout, states: Sequence[str] = (FINDING,)) -> int:
        """Keep the run as it is until the transaction ends; the number of its progress."""
        cur = await conn.execute(
            f"SELECT progress_no FROM rollouts WHERE {_KEY} AND state = ANY(%(states)s) FOR UPDATE",
            {"t": run.tenant_id, "r": run.rollout_id, "states": list(states)},
        )
        row = await cur.fetchone()
        if row is None:
            raise RolloutClosed(run.rollout_id)
        return row[0]

    async def advance(
        self, run: Rollout, progress: Progress, pages: Collection[RolloutPage]
    ) -> bool:
        async with tenant_transaction(self._pool, run.tenant_id) as conn:
            if await self._hold(conn, run) != run.progress_no:
                return False
            await conn.execute(
                f"UPDATE rollouts SET progress = %(progress)s, progress_no = progress_no + 1"
                f" WHERE {_KEY}",
                {"t": run.tenant_id, "r": run.rollout_id, "progress": Jsonb(progress.to_json())},
            )
            if not pages:
                return True
            cur = await conn.execute(
                f"SELECT {_PAGE} FROM rollout_pages WHERE {_KEY} AND page_id = ANY(%(ids)s)",
                {
                    "t": run.tenant_id,
                    "r": run.rollout_id,
                    "ids": list({p.page_id for p in pages}),
                },
            )
            known = {page.key: page for page in map(_page, await cur.fetchall())}
            for page in pages:
                before = known.get(page.key)
                known[page.key] = page if before is None else _merged(before, page)
            for key in dict.fromkeys(p.key for p in pages):
                await self._put(conn, run, known[key])
        return True

    @staticmethod
    async def _put(conn, run: Rollout, page: RolloutPage) -> None:
        await conn.execute(
            """
            INSERT INTO rollout_pages (tenant_id, rollout_id, connector, page_id, state, rank, via,
              scopes, list_id, reason, title, url, edited, too_deep, pieces, passages, keeper)
            VALUES (%(t)s, %(r)s, %(connector)s, %(page_id)s, %(state)s, %(rank)s, %(via)s,
              %(scopes)s, %(list_id)s, %(reason)s, %(title)s, %(url)s, %(edited)s, %(too_deep)s,
              %(pieces)s, %(passages)s, %(keeper)s)
            ON CONFLICT (tenant_id, rollout_id, connector, page_id) DO UPDATE SET
              state = EXCLUDED.state, rank = EXCLUDED.rank, via = EXCLUDED.via,
              scopes = EXCLUDED.scopes, list_id = EXCLUDED.list_id, reason = EXCLUDED.reason,
              title = EXCLUDED.title, url = EXCLUDED.url, edited = EXCLUDED.edited,
              too_deep = EXCLUDED.too_deep, pieces = EXCLUDED.pieces,
              passages = EXCLUDED.passages, keeper = EXCLUDED.keeper
            """,
            {
                "t": run.tenant_id,
                "r": run.rollout_id,
                "connector": page.connector,
                "page_id": page.page_id,
                "state": page.state,
                "rank": page.rank,
                "via": list(page.via),
                "scopes": list(page.scopes),
                "list_id": page.list_id,
                "reason": page.reason,
                "title": page.title,
                "url": page.url,
                "edited": page.edited,
                "too_deep": page.too_deep,
                "pieces": list(page.pieces) or None,
                "passages": Jsonb([p.to_json() for p in page.passages]) if page.passages else None,
                "keeper": _json(page.keeper),
            },
        )

    async def pages(
        self, tenant_id: str, rollout_id: str, state: str, limit: int, rank: int = RANK_MEANING
    ) -> list[RolloutPage]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"""
                SELECT {_PAGE} FROM rollout_pages
                WHERE {_KEY} AND state = %(state)s AND rank <= %(rank)s
                ORDER BY rank, edited COLLATE "C" DESC, connector COLLATE "C", page_id COLLATE "C"
                LIMIT %(limit)s
                """,
                {"t": tenant_id, "r": rollout_id, "state": state, "rank": rank, "limit": limit},
            )
            return [_page(row) for row in await cur.fetchall()]

    async def documents(
        self, tenant_id: str, rollout_id: str, page_ids: Collection[str]
    ) -> list[RolloutPage]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_PAGE} FROM rollout_pages WHERE {_KEY} AND page_id = ANY(%(ids)s)"
                ' ORDER BY connector COLLATE "C", page_id COLLATE "C"',
                {"t": tenant_id, "r": rollout_id, "ids": list(page_ids)},
            )
            return [_page(row) for row in await cur.fetchall()]

    async def settle(
        self, run: Rollout, page: RolloutPage, before: str, places: Collection[Place] = ()
    ) -> bool:
        async with tenant_transaction(self._pool, run.tenant_id) as conn:
            await self._hold(conn, run)
            cur = await conn.execute(
                f"SELECT 1 FROM rollout_pages WHERE {_KEY} AND connector = %(connector)s"
                " AND page_id = %(page_id)s AND state = %(before)s",
                {
                    "t": run.tenant_id,
                    "r": run.rollout_id,
                    "connector": page.connector,
                    "page_id": page.page_id,
                    "before": before,
                },
            )
            if await cur.fetchone() is None:
                return False
            await self._put(conn, run, page)
            await self._add_places(conn, run, places)
        return True

    @staticmethod
    async def _add_places(conn, run: Rollout, places: Collection[Place]) -> None:
        for place in places:
            await conn.execute(
                """
                INSERT INTO rollout_places (tenant_id, rollout_id, connector, page_id, position,
                  change_no, verdict, kind, heading, passage, old_words, new_words)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (
                    run.tenant_id,
                    run.rollout_id,
                    place.connector,
                    place.page_id,
                    place.position,
                    place.change_no,
                    place.verdict,
                    place.kind,
                    place.heading,
                    place.passage,
                    place.old,
                    place.new,
                ),
            )

    async def past_limit(self, run: Rollout, rank: int) -> int:
        async with tenant_transaction(self._pool, run.tenant_id) as conn:
            await self._hold(conn, run)
            cur = await conn.execute(
                f"UPDATE rollout_pages SET state = '{PAST_LIMIT}', pieces = NULL"
                f" WHERE {_KEY} AND state = '{TO_OPEN}' AND rank <= %(rank)s",
                {"t": run.tenant_id, "r": run.rollout_id, "rank": rank},
            )
            return cur.rowcount

    async def mark_spend_unknown(self, run: Rollout) -> None:
        async with tenant_transaction(self._pool, run.tenant_id) as conn:
            await conn.execute(
                f"UPDATE rollouts SET spend_unknown = true WHERE {_KEY}",
                {"t": run.tenant_id, "r": run.rollout_id},
            )

    async def note_version(self, run: Rollout, agent_version: int) -> None:
        async with tenant_transaction(self._pool, run.tenant_id) as conn:
            await conn.execute(
                f"UPDATE rollouts SET agent_version = %(version)s WHERE {_KEY}",
                {"t": run.tenant_id, "r": run.rollout_id, "version": agent_version},
            )

    async def counts(self, tenant_id: str, rollout_id: str) -> list[PageCount]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"""
                SELECT state, reason, rank, '{VIA_ITEM}' = ANY(via) AS by_item,
                       too_deep AND list_id <> '' AS item_too_deep, count(*)
                FROM rollout_pages WHERE {_KEY}
                GROUP BY state, reason, rank, by_item, item_too_deep
                """,
                {"t": tenant_id, "r": rollout_id},
            )
            return [PageCount(*row) for row in await cur.fetchall()]

    async def places(self, tenant_id: str, rollout_id: str) -> list[Place]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"""
                SELECT connector, page_id, position, change_no, verdict, kind, heading, passage,
                       old_words, new_words
                FROM rollout_places WHERE {_KEY}
                ORDER BY connector COLLATE "C", page_id COLLATE "C", position, change_no
                """,
                {"t": tenant_id, "r": rollout_id},
            )
            rows = await cur.fetchall()
        return [Place(*row[:4], Verdict(row[4]), *row[5:]) for row in rows]

    async def end_search(self, tenant_id: str, rollout_id: str, now: datetime) -> Rollout:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"UPDATE rollouts SET state = '{FOUND}', last_step_at = GREATEST(last_step_at, %(now)s)"
                f" WHERE {_KEY} AND state IN ('{FINDING}', '{FOUND}') RETURNING {_RUN}",
                {"t": tenant_id, "r": rollout_id, "now": now},
            )
            row = await cur.fetchone()
        if row is None:
            raise RolloutClosed(rollout_id)
        return _run(row)

    async def keep(
        self,
        run: Rollout,
        coverage: Coverage,
        places: Collection[Place],
        gone: Collection[PageKey],
    ) -> Coverage:
        key = {"t": run.tenant_id, "r": run.rollout_id}
        async with tenant_transaction(self._pool, run.tenant_id) as conn:
            await self._hold(conn, run, (FOUND,))
            cur = await conn.execute(
                f"UPDATE rollouts SET coverage = %(coverage)s"
                f" WHERE {_KEY} AND coverage IS NULL RETURNING 1",
                key | {"coverage": Jsonb(coverage.to_json())},
            )
            if await cur.fetchone() is None:
                cur = await conn.execute(f"SELECT coverage FROM rollouts WHERE {_KEY}", key)
                return Coverage.from_json((await cur.fetchone())[0])
            await self._add_places(conn, run, places)
            for page in gone:
                await conn.execute(
                    f"DELETE FROM rollout_places WHERE {_KEY}"
                    " AND connector = %(connector)s AND page_id = %(page_id)s",
                    key | vars(page),
                )
            await conn.execute(
                f"""
                UPDATE rollout_pages p SET passages = NULL, pieces = NULL,
                  keeper = CASE WHEN {_SHOWN} THEN keeper END
                WHERE {_KEY}
                """,
                key,
            )
        return coverage

    async def stop(self, tenant_id: str, rollout_id: str) -> None:
        key = {"t": tenant_id, "r": rollout_id}
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                f"UPDATE rollouts SET asked_text = NULL, thread = NULL, thread_cursor = NULL,"
                f" state = CASE WHEN state = ANY(%(open)s) THEN '{ENDED}' ELSE state END"
                f" WHERE {_KEY}",
                key | {"open": list(OPEN_STATES)},
            )
            await conn.execute(f"DELETE FROM rollout_places WHERE {_KEY}", key)
            await conn.execute(
                f"UPDATE rollout_pages SET passages = NULL, pieces = NULL, keeper = NULL"
                f" WHERE {_KEY}",
                key,
            )

    async def to_name(self, tenant_id: str, rollout_id: str, limit: int) -> list[RolloutPage]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"""
                SELECT {_PAGE} FROM rollout_pages p
                WHERE {_KEY} AND person IS NULL AND {_SHOWN}
                ORDER BY rank, edited COLLATE "C" DESC, connector COLLATE "C", page_id COLLATE "C"
                LIMIT %(limit)s
                """,
                {"t": tenant_id, "r": rollout_id, "limit": limit},
            )
            return [_page(row) for row in await cur.fetchall()]

    async def set_person(self, run: Rollout, key: PageKey, person: dict) -> None:
        async with tenant_transaction(self._pool, run.tenant_id) as conn:
            await self._hold(conn, run, (FOUND,))
            await conn.execute(
                f"UPDATE rollout_pages SET person = %(person)s, keeper = NULL WHERE {_KEY}"
                " AND connector = %(connector)s AND page_id = %(page_id)s AND person IS NULL",
                {
                    "t": run.tenant_id,
                    "r": run.rollout_id,
                    "person": Jsonb(person),
                    **vars(key),
                },
            )

    async def end(self, tenant_id: str, rollout_id: str, state: str) -> None:
        _require_end(state)
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await self._close(conn, tenant_id, rollout_id, state)

    @staticmethod
    async def _close(conn, tenant_id: str, rollout_id: str, state: str) -> None:
        key = {"t": tenant_id, "r": rollout_id}
        cur = await conn.execute(
            f"UPDATE rollouts SET state = %(state)s, asked_text = NULL, thread = NULL,"
            f" thread_cursor = NULL WHERE {_KEY} AND state = ANY(%(before)s)",
            key | {"state": state, "before": _before(state)},
        )
        if cur.rowcount:
            await conn.execute(
                f"UPDATE rollout_pages SET passages = NULL, pieces = NULL, keeper = NULL"
                f" WHERE {_KEY}",
                key,
            )


def _require_end(state: str) -> None:
    if MOVES[state]:
        raise ValueError(f"a run does not end as {state}")


class InMemoryRolloutStore:
    """Test store: the same rules over dicts."""

    def __init__(self) -> None:
        self.runs: dict[tuple[str, str], Rollout] = {}
        self._pages: dict[tuple[str, str], dict[PageKey, RolloutPage]] = {}
        self._places: dict[tuple[str, str], dict[tuple, Place]] = {}

    async def open(self, rollout: Rollout) -> bool:
        key = (rollout.tenant_id, rollout.rollout_id)
        if key in self.runs:
            return True
        thread = (rollout.tenant_id, rollout.channel, rollout.thread_ts)
        if rollout.channel and rollout.state in OPEN_STATES:
            for run in self.runs.values():
                here = (run.tenant_id, run.channel, run.thread_ts)
                if here == thread and run.state in OPEN_STATES:
                    return False
        self.runs[key] = rollout
        return True

    async def claim(self, rollout: Rollout) -> Claimed:
        thread = (rollout.tenant_id, rollout.channel, rollout.thread_ts)
        here = [r for r in self.runs.values() if (r.tenant_id, r.channel, r.thread_ts) == thread]
        same = [run for run in here if run.event_key == rollout.event_key]
        if own := [run for run in same if run.rollout_id == rollout.rollout_id]:
            if own[0].state not in OPEN_STATES:
                return Claimed(AGAIN)
            gone = [run for run in here if run.state == REPLACED]
            return Claimed(STARTED, max(gone, key=lambda r: r.created_at, default=None))
        if same:
            return Claimed(AGAIN)
        replaced = None
        for old in [run for run in here if run.state in OPEN_STATES]:
            state = _yields(old, rollout)
            if not state:
                return Claimed(BUSY, old)
            await self.end(old.tenant_id, old.rollout_id, state)
            replaced = old if state == REPLACED else None
        self.runs[rollout.tenant_id, rollout.rollout_id] = rollout
        return Claimed(STARTED, replaced)

    async def read_on(self, run: Rollout, thread: Thread, cursor: str | None) -> bool:
        now = self.runs[run.tenant_id, run.rollout_id]
        if now.state != READING or now.thread_cursor != run.thread_cursor:
            return False
        self._set(now, thread=thread, thread_cursor=cursor)
        return True

    async def move(
        self,
        run: Rollout,
        state: str,
        now: datetime,
        decision: Decision | None = None,
        thread: Thread | None = None,
    ) -> Rollout:
        held = self._held(run.tenant_id, run.rollout_id, _before(state))
        return self._set(
            held,
            state=state,
            last_step_at=max(held.last_step_at, now),
            decision=decision or held.decision,
            thread=thread or held.thread,
        )

    async def get(self, tenant_id: str, rollout_id: str) -> Rollout | None:
        return self.runs.get((tenant_id, rollout_id))

    def _held(self, tenant_id: str, rollout_id: str, states: Sequence[str] = (FINDING,)) -> Rollout:
        run = self.runs.get((tenant_id, rollout_id))
        if run is None or run.state not in states:
            raise RolloutClosed(rollout_id)
        return run

    def _set(self, run: Rollout, **changes) -> Rollout:
        self.runs[run.tenant_id, run.rollout_id] = changed = replace(run, **changes)
        return changed

    def _of(self, tenant_id: str, rollout_id: str) -> dict[PageKey, RolloutPage]:
        return self._pages.setdefault((tenant_id, rollout_id), {})

    async def step(
        self, tenant_id: str, rollout_id: str, now: datetime, states: Sequence[str] = (FINDING,)
    ) -> Rollout:
        run = self._held(tenant_id, rollout_id, states)
        return self._set(run, last_step_at=max(run.last_step_at, now))

    async def advance(
        self, run: Rollout, progress: Progress, pages: Collection[RolloutPage]
    ) -> bool:
        now = self._held(run.tenant_id, run.rollout_id)
        if now.progress_no != run.progress_no:
            return False
        self._set(now, progress=progress, progress_no=now.progress_no + 1)
        known = self._of(run.tenant_id, run.rollout_id)
        for page in pages:
            before = known.get(page.key)
            known[page.key] = page if before is None else _merged(before, page)
        return True

    async def pages(
        self, tenant_id: str, rollout_id: str, state: str, limit: int, rank: int = RANK_MEANING
    ) -> list[RolloutPage]:
        pages = self._of(tenant_id, rollout_id).values()
        return _in_turn([p for p in pages if p.state == state and p.rank <= rank])[:limit]

    async def documents(
        self, tenant_id: str, rollout_id: str, page_ids: Collection[str]
    ) -> list[RolloutPage]:
        found = [p for p in self._of(tenant_id, rollout_id).values() if p.page_id in page_ids]
        return sorted(found, key=lambda p: (p.connector, p.page_id))

    async def settle(
        self, run: Rollout, page: RolloutPage, before: str, places: Collection[Place] = ()
    ) -> bool:
        self._held(run.tenant_id, run.rollout_id)
        known = self._of(run.tenant_id, run.rollout_id)
        if page.key not in known or known[page.key].state != before:
            return False
        known[page.key] = page
        self._add_places(run, places)
        return True

    def _add_places(self, run: Rollout, places: Collection[Place]) -> None:
        kept = self._places.setdefault((run.tenant_id, run.rollout_id), {})
        for place in places:
            key = (place.connector, place.page_id, place.position, place.change_no)
            kept.setdefault(key, place)

    async def past_limit(self, run: Rollout, rank: int) -> int:
        self._held(run.tenant_id, run.rollout_id)
        known = self._of(run.tenant_id, run.rollout_id)
        waiting = [p for p in known.values() if p.state == TO_OPEN and p.rank <= rank]
        for page in waiting:
            known[page.key] = replace(page, state=PAST_LIMIT, pieces=())
        return len(waiting)

    async def mark_spend_unknown(self, run: Rollout) -> None:
        self._set(self.runs[run.tenant_id, run.rollout_id], spend_unknown=True)

    async def note_version(self, run: Rollout, agent_version: int) -> None:
        self._set(self.runs[run.tenant_id, run.rollout_id], agent_version=agent_version)

    async def counts(self, tenant_id: str, rollout_id: str) -> list[PageCount]:
        alike = Counter(
            (p.state, p.reason, p.rank, VIA_ITEM in p.via, p.too_deep and p.list_id != "")
            for p in self._of(tenant_id, rollout_id).values()
        )
        return [PageCount(*key, count) for key, count in alike.items()]

    async def places(self, tenant_id: str, rollout_id: str) -> list[Place]:
        kept = self._places.get((tenant_id, rollout_id), {})
        return [kept[key] for key in sorted(kept)]

    async def end_search(self, tenant_id: str, rollout_id: str, now: datetime) -> Rollout:
        run = self._held(tenant_id, rollout_id, (FINDING, FOUND))
        return self._set(run, state=FOUND, last_step_at=max(run.last_step_at, now))

    def _forget(self, tenant_id: str, rollout_id: str, **more) -> None:
        known = self._of(tenant_id, rollout_id)
        for key, page in known.items():
            known[key] = replace(page, passages=(), pieces=(), **more)

    async def keep(
        self,
        run: Rollout,
        coverage: Coverage,
        places: Collection[Place],
        gone: Collection[PageKey],
    ) -> Coverage:
        now = self._held(run.tenant_id, run.rollout_id, (FOUND,))
        if now.coverage is not None:
            return now.coverage
        self._set(now, coverage=coverage)
        self._add_places(run, places)
        kept = self._places.setdefault((run.tenant_id, run.rollout_id), {})
        for key in [k for k in kept if PageKey(k[0], k[1]) in gone]:
            del kept[key]
        self._forget(run.tenant_id, run.rollout_id)
        shown, known = (
            self._shown(run.tenant_id, run.rollout_id),
            self._of(run.tenant_id, run.rollout_id),
        )
        for key in known.keys() - shown:
            known[key] = replace(known[key], keeper=None)
        return coverage

    async def stop(self, tenant_id: str, rollout_id: str) -> None:
        run = self.runs.get((tenant_id, rollout_id))
        if run is not None and run.state in OPEN_STATES:
            self._set(run, state=ENDED, asked_text="", thread=None, thread_cursor=None)
        self._places.pop((tenant_id, rollout_id), None)
        self._forget(tenant_id, rollout_id, keeper=None)

    def _shown(self, tenant_id: str, rollout_id: str) -> set[PageKey]:
        places = self._places.get((tenant_id, rollout_id), {}).values()
        return {PageKey(p.connector, p.page_id) for p in places if p.verdict != Verdict.LEAVE}

    async def to_name(self, tenant_id: str, rollout_id: str, limit: int) -> list[RolloutPage]:
        shown = self._shown(tenant_id, rollout_id)
        pages = self._of(tenant_id, rollout_id).values()
        return _in_turn([p for p in pages if p.key in shown and p.person is None])[:limit]

    async def set_person(self, run: Rollout, key: PageKey, person: dict) -> None:
        self._held(run.tenant_id, run.rollout_id, (FOUND,))
        known = self._of(run.tenant_id, run.rollout_id)
        if key in known and known[key].person is None:
            known[key] = replace(known[key], person=person, keeper=None)

    async def end(self, tenant_id: str, rollout_id: str, state: str) -> None:
        _require_end(state)
        run = self.runs.get((tenant_id, rollout_id))
        if run is not None and run.state in _before(state):
            self._set(run, state=state, asked_text="", thread=None, thread_cursor=None)
            self._forget(tenant_id, rollout_id, keeper=None)
