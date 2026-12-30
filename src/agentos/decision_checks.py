"""Checks of a version on an example: a decision, and the documents it is known to make wrong.

A case is what was decided, as a person says it, and links to the documents the search should
find. Cases belong to an agent version and are copied to a new draft, like the test questions. A
run searches with the draft for each of its cases, one after the other
(``workflows/decision_check.py``).

* What a run stores of a case is codes and the keys of documents, once: never a title, never words
  of a document. Titles come from the search's own rows while those are kept.
* The score is worked out whenever it is shown, so a place added afterwards counts at once.
* A run closes once. Asked to stop, it stays ``running`` until its workflow has closed it, so no
  second one starts while a paid call is still under way.
"""

from __future__ import annotations

import hashlib
import re
from collections import Counter
from collections.abc import Callable, Collection, Mapping
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any, Protocol
from urllib.parse import parse_qs, urlsplit, urlunsplit

from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from agentos import rollout_store as rows
from agentos.config import DRIVE_ID
from agentos.connectors.notion import normalize_id
from agentos.finding import Decision, Verdict, storable
from agentos.rollout_store import (
    KIND,
    MOVED,
    NO_ANSWER,
    NOT_GRANTED,
    REFUSED,
    SOURCE_OFF,
    UNREADABLE,
    RolloutPage,
)
from agentos.stores import joined_transaction, tenant_transaction
from agentos.switches import DRIVE, NOTION
from agentos.test_sets import TestSetError
from agentos.usage import utcnow

DECISION_MAX = 2000
PLACES_MAX = 20
CASES_MAX = 5

# One case, its reading included. The run ends its cases itself, early enough to close its row
# before Temporal ends the workflow.
CASE_LIMIT = timedelta(minutes=10)
CASES_LIMIT = timedelta(minutes=70)
RUN_LIMIT = timedelta(minutes=75)

# --- a run ---
RUNNING = "running"
DONE = "done"
FAILED = "failed"
STOPPED = "stopped"

# --- how a case ended, besides the codes a search ends with ---
CHECKED = "checked"
UNCLEAR = "unclear"
NOT_UNDERSTOOD = "not_understood"  # the model gave no answer
CASE_STOPPED = "stopped"
CASE_FAILED = "failed"

# --- the verdict of a score ---
PASSED = "passed"
NOT_PASSED = "not_passed"
UNFINISHED = "unfinished"
NOT_RUN = "not_run"  # there is no result

# --- why an expected document was not listed, besides why one could not be opened ---
VALUE_GONE = "value_gone"
LEFT = "left"
NOBODY_JUDGED = "not_judged"
NOT_REACHED = "not_reached"
NO_MATCH = "no_match"
NOT_READ = "not_read"
LIST_READ = "list_read"
MAYBE_IN_LIST = "maybe_in_list"

MISSED_TEXT = {
    MOVED: "It is gone, or no longer where this draft may read.",
    NOT_GRANTED: "This draft may not read it.",
    SOURCE_OFF: "Its source is switched off.",
    REFUSED: "Its source refuses the connection.",
    UNREADABLE: "Its source doesn't let this document be read.",
    NO_ANSWER: "There was no answer when it was read or judged.",
    KIND: "It is a kind of file that isn't read.",
    VALUE_GONE: "The old value isn't in it as it is now.",
    LEFT: "It was read and left as it is.",
    NOBODY_JUDGED: "The old value is there, but nobody judged it.",
    NOT_REACHED: "The run ended before it got there.",
    NO_MATCH: "It was read, and nothing in it matched.",
    NOT_READ: (
        "This draft doesn't read it: it isn't under what it may read, or it hasn't been read yet."
    ),
    LIST_READ: "The list was read, and this item was not among those looked through.",
    MAYBE_IN_LIST: (
        "It wasn't looked through: this draft may not read it, it hasn't been read yet, or it is "
        "an item of a list with more items than one run looks through."
    ),
}


class DecisionRefused(TestSetError):
    """The decision or its links cannot be used as they are typed."""


class LinksRefused(DecisionRefused):
    """It is the links that cannot be used."""


# --- links -------------------------------------------------------------------------------------

_NOTION_HOST = re.compile(r"(?:[a-z0-9-]+\.)*notion\.(?:so|com|site)")
_NOTION_ID = re.compile(
    r"(?<![0-9a-zA-Z])(?:[0-9a-f]{32}|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})(?![0-9a-zA-Z])",
    re.IGNORECASE,
)
_GOOGLE_HOSTS = ("docs.google.com", "drive.google.com")
_GOOGLE_PATH = re.compile(
    r"/(?:file|document|spreadsheets|presentation)/(?:u/\d+/)?d/([A-Za-z0-9_-]+)(?:/|$)"
)
_GOOGLE_BY_QUERY = re.compile(r"/(?:u/\d+/)?(?:open|uc)")


@dataclass(frozen=True)
class ExpectedPlace:
    """A document that a decision makes wrong. ``list_id`` is the list its link names, if any.
    ``found`` marks one taken over from the results of a run, not typed."""

    connector: str
    id: str
    url: str
    list_id: str = ""
    found: bool = False

    @property
    def key(self) -> str:
        return place_key(self.connector, self.id)


def place_key(connector: str, page_id: str) -> str:
    return f"{connector}:{page_id}"


def place_of_link(text: str) -> ExpectedPlace | None:
    """The page, list item or file a link opens; None for anything else, such as a folder or a
    list. A link to a passage names its document."""
    raw = text.strip()
    if not raw or any(ch.isspace() or not ch.isprintable() for ch in raw):
        return None
    try:
        parts = urlsplit(raw if "://" in raw else f"https://{raw}")
        host = (parts.hostname or "").lower()
    except ValueError:
        return None
    if parts.scheme not in ("http", "https"):
        return None
    query = parse_qs(parts.query)
    url = urlunsplit(("https", host, parts.path, parts.query, ""))
    if _NOTION_HOST.fullmatch(host):
        in_path = _NOTION_ID.findall(parts.path)
        opened = _NOTION_ID.fullmatch(query.get("p", [""])[0])
        if opened:  # an item, opened beside its list
            list_id = normalize_id(in_path[-1]) if in_path else ""
            return ExpectedPlace(NOTION, normalize_id(opened[0]), url, list_id)
        if not in_path or "v" in query:
            return None
        return ExpectedPlace(NOTION, normalize_id(in_path[-1]), url)
    if host in _GOOGLE_HOSTS:
        found = _GOOGLE_PATH.search(parts.path)
        by_query = _GOOGLE_BY_QUERY.fullmatch(parts.path)
        file_id = found[1] if found else query.get("id", [""])[0] if by_query else ""
        if DRIVE_ID.fullmatch(file_id):
            return ExpectedPlace(DRIVE, file_id, url)
    return None


def typed_places(text: str) -> tuple[ExpectedPlace, ...]:
    """The documents of the typed links, one per line and each once."""
    found: dict[str, ExpectedPlace] = {}
    for number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        place = place_of_link(line)
        if place is None:
            raise LinksRefused(
                f"Line {number} isn't a link to a Notion page, an item of a Notion list or a "
                "Google file."
            )
        found.setdefault(place.key, place)
    if not found:
        raise LinksRefused("Give at least one link, one per line.")
    if len(found) > PLACES_MAX:
        raise LinksRefused(f"Give at most {PLACES_MAX} links. There are {len(found)}.")
    return tuple(found.values())


def typed_decision(text: str) -> str:
    said = storable(text).strip()
    if not said:
        raise DecisionRefused("Write what was decided first.")
    if len(said) > DECISION_MAX:
        raise DecisionRefused(f"What was decided can have at most {DECISION_MAX:,} characters.")
    return said


def place_url(connector: str, page_id: str, url: str = "") -> str:
    """``url`` where it opens that document, else an address that does."""
    given = place_of_link(url)
    if given is not None and given.key == place_key(connector, page_id):
        return given.url
    if connector == NOTION:
        return f"https://www.notion.so/{page_id}"
    return f"https://drive.google.com/open?id={page_id}"


def text_sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


# --- cases, runs and results -------------------------------------------------------------------


@dataclass(frozen=True)
class DecisionCase:
    tenant_id: str
    agent_id: str
    version: int
    case_id: str
    decision: str
    places: tuple[ExpectedPlace, ...]
    seq: int = 0
    created_by: str = ""
    created_at: datetime | None = None

    @property
    def decision_sha256(self) -> str:
        return text_sha256(self.decision)


@dataclass(frozen=True)
class CaseOutcome:
    """What a run came to for one case. ``missed`` gives each expected document that was not
    listed its reason."""

    decision_sha256: str
    code: str
    cut: tuple[str, ...] = ()
    cost: str = ""  # in US dollars; "" when it is not known
    listed: tuple[str, ...] = ()
    not_judged: tuple[str, ...] = ()
    missed: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_json(cls, raw: Mapping[str, Any]) -> CaseOutcome:
        lists = {name: tuple(raw[name]) for name in ("cut", "listed", "not_judged")}
        return cls(**{**raw, **lists})


@dataclass(frozen=True)
class DecisionRun:
    """One run. ``case_ids`` are its cases in their order. ``approved_reads``: when it started,
    the version read nothing that no admin has approved."""

    tenant_id: str
    run_id: str
    agent_id: str
    version: int
    started_by: str
    definition_sha256: str
    case_ids: tuple[str, ...]
    approved_reads: bool = False
    status: str = RUNNING
    started_at: datetime | None = None
    finished_at: datetime | None = None
    stop_asked_at: datetime | None = None
    results: dict[str, CaseOutcome] = field(default_factory=dict)


@dataclass(frozen=True)
class Score:
    """``verdict`` is "" when the case never came to a search."""

    found: tuple[ExpectedPlace, ...]
    missed: tuple[tuple[ExpectedPlace, str], ...]  # with the reason code, "" when not known
    also: tuple[str, ...]
    verdict: str


def score(places: Collection[ExpectedPlace], result: CaseOutcome) -> Score:
    """Nine in ten of the expected documents must be listed, and at most one in five of those
    listed may be others. A search that was cut short neither passes nor fails."""
    expected, listed = {p.key for p in places}, set(result.listed)
    found = tuple(p for p in places if p.key in listed)
    missed = tuple((p, result.missed.get(p.key, "")) for p in places if p.key not in listed)
    also = tuple(key for key in result.listed if key not in expected)
    if result.code == CASE_FAILED or (result.code == CHECKED and result.cut):
        verdict = UNFINISHED
    elif result.code != CHECKED:
        verdict = ""
    elif len(found) * 10 >= len(expected) * 9 and len(also) * 5 <= len(listed):
        verdict = PASSED
    else:
        verdict = NOT_PASSED
    return Score(found, missed, also, verdict)


def tally(cases: Collection[DecisionCase], run: DecisionRun) -> list[tuple[int, str]]:
    """How many cases of the run came to what, as words: those that passed and failed always,
    the others where there are any."""
    counts = Counter(
        NOT_RUN if result is None else score(case.places, result).verdict
        for case in cases
        if case.case_id in run.case_ids
        for result in [run.results.get(case.case_id)]
    )
    always = [(counts[PASSED], "passed"), (counts[NOT_PASSED], "failed")]
    others = {UNFINISHED: "did not finish", "": "could not be checked", NOT_RUN: "not run"}
    return always + [(counts[k], words) for k, words in others.items() if counts[k]]


def is_old(case: DecisionCase, run: DecisionRun, definition_sha256: str) -> bool:
    """Whether the result of ``case`` is for another definition, text or place than now."""
    result = run.results.get(case.case_id)
    if result is None:
        return False
    if run.definition_sha256 != definition_sha256 or result.decision_sha256 != case.decision_sha256:
        return True
    known = {*result.listed, *result.missed}
    return result.code == CHECKED and any(p.key not in known for p in case.places)


_BY_STATE = {
    rows.NO_MATCH: VALUE_GONE,
    rows.SEARCHED: VALUE_GONE,
    rows.JUDGED: LEFT,
    rows.TO_JUDGE: NOBODY_JUDGED,
    rows.PAST_LIMIT: NOT_REACHED,
    rows.TO_OPEN: NOT_REACHED,
    rows.TO_SEARCH: NOT_REACHED,
}


def why_missed(
    place: ExpectedPlace,
    page: RolloutPage | None,
    verdicts: Collection[str],
    *,
    may_read: bool = True,
    source_off: bool = False,
    indexed: bool = False,
    lists: Mapping[str, rows.ListRead] | None = None,
) -> str:
    """Why a search did not list ``place``, from its records alone: the document's row, the
    verdicts on its places, whether the draft reads it with a source, and the lists it read."""
    if page is not None:
        if page.state in (rows.UNOPENED, rows.NOT_SEARCHED):
            return page.reason
        if not may_read:
            return NOT_GRANTED
        if Verdict.NOT_JUDGED in verdicts:
            return NOBODY_JUDGED
        return _BY_STATE[page.state]
    if source_off:
        return SOURCE_OFF
    if indexed:
        return NO_MATCH
    read = {list_id: r for list_id, r in (lists or {}).items() if not r.reason}
    if place.list_id in read:
        return LIST_READ
    if place.connector == NOTION and any(r.beyond or r.more for r in read.values()):
        return MAYBE_IN_LIST
    return NOT_READ


@dataclass(frozen=True)
class Search:
    """What the page shows of a case's search besides its result, while its rows are kept: what
    was understood, and the title and address of each listed document by its key."""

    decision: Decision | None = None
    pages: dict[str, tuple[str, str]] = field(default_factory=dict)


@dataclass(frozen=True)
class DecisionReview:
    """The decisions of a version as one person sees them. ``sees`` is whether they are shown the
    results: a result tells whether a document holds a value, so while the version reads what no
    admin has approved, only admins are. ``hidden`` counts, for the others, the places an admin
    took over from a result. ``blocked`` says why this person may not start a run."""

    cases: list[DecisionCase]
    ticked: bool
    sees: bool
    blocked: str = ""
    run: DecisionRun | None = None
    old: frozenset[str] = frozenset()
    searches: dict[str, Search] = field(default_factory=dict)
    hidden: dict[str, int] = field(default_factory=dict)


# --- the store ---------------------------------------------------------------------------------


class DecisionCheckStore(Protocol):
    """``conn`` joins a unit of work."""

    async def cases(self, tenant_id: str, agent_id: str, version: int) -> list[DecisionCase]:
        """The version's cases, in the order they were added."""
        ...

    async def add_case(self, tenant_id: str, case: DecisionCase, conn: Any = None) -> None: ...

    async def change_case(self, tenant_id: str, case: DecisionCase, conn: Any = None) -> bool:
        """Store the decision and the places of ``case``; False when it is gone."""
        ...

    async def remove_case(
        self, tenant_id: str, agent_id: str, version: int, case_id: str, conn: Any = None
    ) -> bool: ...

    async def copy_cases(
        self, tenant_id: str, agent_id: str, from_version: int, to_version: int, conn: Any = None
    ) -> int:
        """Copy one version's cases to a new draft. Returns how many."""
        ...

    async def start_run(self, tenant_id: str, run: DecisionRun, conn: Any = None) -> bool:
        """Store a run as running, before its workflow starts. False, and nothing is stored,
        while another run of the version is running."""
        ...

    async def ask_stop(self, tenant_id: str, run_id: str, conn: Any = None) -> bool:
        """Note that the run is to stop. False when it is over."""
        ...

    async def save_result(
        self, tenant_id: str, run_id: str, case_id: str, result: CaseOutcome
    ) -> bool:
        """Store the result of a case, once and only while the run is running."""
        ...

    async def close_run(self, tenant_id: str, run_id: str, status: str, conn: Any = None) -> None:
        """Close a running run. One that is closed stays as it is."""
        ...

    async def get_run(self, tenant_id: str, run_id: str) -> DecisionRun | None: ...

    async def latest_run(
        self, tenant_id: str, agent_id: str, version: int
    ) -> DecisionRun | None: ...


_CASE = "tenant_id, agent_id, version, case_id, decision, places, seq, created_by, created_at"
_RUN = (
    "tenant_id, run_id, agent_id, version, started_by, definition_sha256, case_ids,"
    " approved_reads, status, started_at, finished_at, stop_asked_at, results"
)
_OF_VERSION = "tenant_id = %(t)s AND agent_id = %(a)s AND version = %(v)s"
_RUNNING = f"tenant_id = %(t)s AND run_id = %(r)s AND status = '{RUNNING}'"


def _case(row: tuple) -> DecisionCase:
    return DecisionCase(*row[:5], tuple(ExpectedPlace(**p) for p in row[5]), *row[6:])


def _run(row: tuple) -> DecisionRun:
    results = {case_id: CaseOutcome.from_json(raw) for case_id, raw in row[12].items()}
    return DecisionRun(*row[:6], tuple(row[6]), *row[7:12], results)


def _places(case: DecisionCase) -> Jsonb:
    return Jsonb([asdict(place) for place in case.places])


class PostgresDecisionCheckStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def cases(self, tenant_id: str, agent_id: str, version: int) -> list[DecisionCase]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_CASE} FROM decision_cases WHERE {_OF_VERSION} ORDER BY seq",
                {"t": tenant_id, "a": agent_id, "v": version},
            )
            return [_case(row) for row in await cur.fetchall()]

    async def add_case(self, tenant_id: str, case: DecisionCase, conn: Any = None) -> None:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await db.execute(
                f"""
                INSERT INTO decision_cases ({_CASE})
                VALUES (%(t)s, %(a)s, %(v)s, %(c)s, %(decision)s, %(places)s,
                        (SELECT COALESCE(MAX(seq), 0) + 1 FROM decision_cases WHERE {_OF_VERSION}),
                        %(by)s, now())
                """,
                {
                    "t": tenant_id,
                    "a": case.agent_id,
                    "v": case.version,
                    "c": case.case_id,
                    "decision": case.decision,
                    "places": _places(case),
                    "by": case.created_by,
                },
            )

    async def change_case(self, tenant_id: str, case: DecisionCase, conn: Any = None) -> bool:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                f"UPDATE decision_cases SET decision = %(decision)s, places = %(places)s"
                f" WHERE {_OF_VERSION} AND case_id = %(c)s",
                {
                    "t": tenant_id,
                    "a": case.agent_id,
                    "v": case.version,
                    "c": case.case_id,
                    "decision": case.decision,
                    "places": _places(case),
                },
            )
            return cur.rowcount > 0

    async def remove_case(
        self, tenant_id: str, agent_id: str, version: int, case_id: str, conn: Any = None
    ) -> bool:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                f"DELETE FROM decision_cases WHERE {_OF_VERSION} AND case_id = %(c)s",
                {"t": tenant_id, "a": agent_id, "v": version, "c": case_id},
            )
            return cur.rowcount > 0

    async def copy_cases(
        self, tenant_id: str, agent_id: str, from_version: int, to_version: int, conn: Any = None
    ) -> int:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                f"""
                INSERT INTO decision_cases ({_CASE})
                SELECT tenant_id, agent_id, %(to)s, case_id, decision, places, seq, created_by,
                       now()
                FROM decision_cases WHERE {_OF_VERSION}
                """,
                {"t": tenant_id, "a": agent_id, "v": from_version, "to": to_version},
            )
            return cur.rowcount

    async def start_run(self, tenant_id: str, run: DecisionRun, conn: Any = None) -> bool:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                """
                INSERT INTO decision_runs (tenant_id, run_id, agent_id, version, started_by,
                  definition_sha256, case_ids, approved_reads, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, agent_id, version) WHERE status = 'running' DO NOTHING
                """,
                (
                    tenant_id,
                    run.run_id,
                    run.agent_id,
                    run.version,
                    run.started_by,
                    run.definition_sha256,
                    list(run.case_ids),
                    run.approved_reads,
                    RUNNING,
                ),
            )
            return cur.rowcount > 0

    async def ask_stop(self, tenant_id: str, run_id: str, conn: Any = None) -> bool:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                f"UPDATE decision_runs SET stop_asked_at = COALESCE(stop_asked_at, now())"
                f" WHERE {_RUNNING}",
                {"t": tenant_id, "r": run_id},
            )
            return cur.rowcount > 0

    async def save_result(
        self, tenant_id: str, run_id: str, case_id: str, result: CaseOutcome
    ) -> bool:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"UPDATE decision_runs SET results = results || %(result)s"
                f" WHERE {_RUNNING} AND NOT results ? %(c)s",
                {
                    "t": tenant_id,
                    "r": run_id,
                    "c": case_id,
                    "result": Jsonb({case_id: asdict(result)}),
                },
            )
            return cur.rowcount > 0

    async def close_run(self, tenant_id: str, run_id: str, status: str, conn: Any = None) -> None:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await db.execute(
                f"UPDATE decision_runs SET status = %(status)s, finished_at = now()"
                f" WHERE {_RUNNING}",
                {"t": tenant_id, "r": run_id, "status": status},
            )

    async def get_run(self, tenant_id: str, run_id: str) -> DecisionRun | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_RUN} FROM decision_runs WHERE tenant_id = %s AND run_id = %s",
                (tenant_id, run_id),
            )
            row = await cur.fetchone()
        return None if row is None else _run(row)

    async def latest_run(self, tenant_id: str, agent_id: str, version: int) -> DecisionRun | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_RUN} FROM decision_runs WHERE {_OF_VERSION}"
                " ORDER BY started_at DESC, run_id DESC LIMIT 1",
                {"t": tenant_id, "a": agent_id, "v": version},
            )
            row = await cur.fetchone()
        return None if row is None else _run(row)


class InMemoryDecisionCheckStore:
    """The same store in memory, for tests."""

    def __init__(self, clock: Callable[[], datetime] = utcnow):
        self._cases: dict[tuple[str, str, int, str], DecisionCase] = {}
        self._runs: dict[tuple[str, str], DecisionRun] = {}
        self._clock = clock

    def snapshot(self) -> tuple[dict, dict]:
        return dict(self._cases), dict(self._runs)

    def restore(self, state: tuple[dict, dict]) -> None:
        self._cases, self._runs = dict(state[0]), dict(state[1])

    async def cases(self, tenant_id: str, agent_id: str, version: int) -> list[DecisionCase]:
        of = (tenant_id, agent_id, version)
        return sorted((c for k, c in self._cases.items() if k[:3] == of), key=lambda c: c.seq)

    async def add_case(self, tenant_id: str, case: DecisionCase, conn: Any = None) -> None:
        there = await self.cases(tenant_id, case.agent_id, case.version)
        seq = max((c.seq for c in there), default=0) + 1
        self._cases[tenant_id, case.agent_id, case.version, case.case_id] = replace(
            case, seq=seq, created_at=self._clock()
        )

    async def change_case(self, tenant_id: str, case: DecisionCase, conn: Any = None) -> bool:
        key = (tenant_id, case.agent_id, case.version, case.case_id)
        old = self._cases.get(key)
        if old is None:
            return False
        self._cases[key] = replace(old, decision=case.decision, places=case.places)
        return True

    async def remove_case(
        self, tenant_id: str, agent_id: str, version: int, case_id: str, conn: Any = None
    ) -> bool:
        return self._cases.pop((tenant_id, agent_id, version, case_id), None) is not None

    async def copy_cases(
        self, tenant_id: str, agent_id: str, from_version: int, to_version: int, conn: Any = None
    ) -> int:
        cases = await self.cases(tenant_id, agent_id, from_version)
        for case in cases:
            self._cases[tenant_id, agent_id, to_version, case.case_id] = replace(
                case, version=to_version, created_at=self._clock()
            )
        return len(cases)

    async def start_run(self, tenant_id: str, run: DecisionRun, conn: Any = None) -> bool:
        of = (tenant_id, run.agent_id, run.version)
        if any(
            (r.tenant_id, r.agent_id, r.version) == of and r.status == RUNNING
            for r in self._runs.values()
        ):
            return False
        self._runs[tenant_id, run.run_id] = replace(run, started_at=self._clock())
        return True

    def _change(self, tenant_id: str, run_id: str, **changes: Any) -> bool:
        run = self._runs.get((tenant_id, run_id))
        if run is None or run.status != RUNNING:
            return False
        self._runs[tenant_id, run_id] = replace(run, **changes)
        return True

    async def ask_stop(self, tenant_id: str, run_id: str, conn: Any = None) -> bool:
        return self._change(tenant_id, run_id, stop_asked_at=self._clock())

    async def save_result(
        self, tenant_id: str, run_id: str, case_id: str, result: CaseOutcome
    ) -> bool:
        run = self._runs.get((tenant_id, run_id))
        if run is None or case_id in run.results:
            return False
        return self._change(tenant_id, run_id, results={**run.results, case_id: result})

    async def close_run(self, tenant_id: str, run_id: str, status: str, conn: Any = None) -> None:
        self._change(tenant_id, run_id, status=status, finished_at=self._clock())

    async def get_run(self, tenant_id: str, run_id: str) -> DecisionRun | None:
        return self._runs.get((tenant_id, run_id))

    async def latest_run(self, tenant_id: str, agent_id: str, version: int) -> DecisionRun | None:
        of = (tenant_id, agent_id, version)
        runs = [r for r in self._runs.values() if (r.tenant_id, r.agent_id, r.version) == of]
        return max(runs, key=lambda r: (r.started_at, r.run_id), default=None)
