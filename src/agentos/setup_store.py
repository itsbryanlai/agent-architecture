"""What is kept of setting an agent up by conversation.

A thread is one person's work on one agent: ``talk`` is the conversation with the setup
assistant, ``try`` the questions they put to the draft itself. Two people on one agent have a
thread each, and no method reads one by anything less than the person's whole key.

* A turn is one message and everything done to answer it. The thread's row holds the current
  turn's number; ``add`` and ``require_turn`` refuse a write that names another turn, or a turn
  that ended, so work that outlived its turn changes nothing.
* A person has one running turn at a time, whatever the agent and the thread: a unique index
  says so. What begins a turn holds the person's lock, so it either begins or sees which runs.
  A turn that never ended stops counting after ``GIVE_UP_AFTER``. One that ran when its
  conversation was started again (``ending_turn``) writes nothing more, but counts until it ends.
* A card that is used begins a turn by itself, once. While a turn runs the card waits
  (``card_waiting``) until a step reads its outcome or the turn has ended.
* Every message has a key: the request that sent it, the model step that wrote it, or the tool
  call it answers. A second write under a key stores nothing and returns what is there.
* Bodies are encrypted under the tenant's key before they reach the store's rows. Nothing here
  logs one.
* ``setup_spend`` holds what each person's calls cost, because the usage tables name nobody.
"""

from __future__ import annotations

import copy
import json
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Literal, Protocol

from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.crypto_keys import KeyStore, TenantKeyError
from agentos.payload_codec import decrypt_for_tenant, encrypt_for_tenant
from agentos.setup_errors import SetupBusy, TurnMoved
from agentos.stores import joined_transaction, tenant_transaction

TALK: Literal["talk"] = "talk"
TRY: Literal["try"] = "try"

WAITING, WORKING, FAILED = "waiting", "working", "failed"

PERSON, ASSISTANT, TOOL = "person", "assistant", "tool"
# Begins the turn that answers what a person did with a card. Its body is empty: the outcome
# is kept with the card.
CARD = "card"

# A turn that never ended is closed after this long. A turn ends itself after three minutes.
GIVE_UP_AFTER = timedelta(minutes=5)


@dataclass(frozen=True)
class SetupThread:
    tenant_id: str
    agent_id: str
    member_id: str
    thread: str = TALK

    @property
    def key(self) -> tuple[str, str, str, str]:
        return self.tenant_id, self.agent_id, self.member_id, self.thread


@dataclass(frozen=True)
class SetupTurnRef:
    """One turn, as its workflow is given it: IDs and numbers, never text."""

    tenant_id: str
    agent_id: str
    member_id: str
    thread: str
    started: int
    turn_no: int

    @property
    def of(self) -> SetupThread:
        return SetupThread(self.tenant_id, self.agent_id, self.member_id, self.thread)

    @property
    def workflow_id(self) -> str:
        return ids.setup_turn_workflow_id(
            self.tenant_id, self.agent_id, self.member_id, self.thread, self.started, self.turn_no
        )


@dataclass(frozen=True)
class Conversation:
    state: str
    turn_no: int
    last_seq: int
    created_at: datetime
    turn_at: datetime
    last_at: datetime
    # A card was used while another turn ran, and no step has read its outcome yet.
    card_waiting: bool = False
    # The turn that ran when the conversation was started again, until it has ended.
    ending_turn: int | None = None

    @property
    def started(self) -> int:
        """When the conversation began, as its workflows' IDs name it."""
        return int(self.created_at.timestamp())


@dataclass(frozen=True)
class SetupMessage:
    seq: int
    turn_no: int
    role: str
    step_key: str
    body: dict[str, Any] = field(repr=False)
    tool: str | None = None
    tool_ref: str | None = None
    at: datetime | None = None


def _busy(thread: SetupThread, other: SetupThread, ending: bool, role: str | None) -> SetupBusy:
    """What the turn that runs in ``other`` is for, told to the person who sent something to
    ``thread``. ``role`` says what began it: a message or a card."""
    if ending:
        return SetupBusy(None)
    if other.agent_id != thread.agent_id:
        return SetupBusy(
            "your last click for another agent"
            if role == CARD
            else "what you wrote about another agent"
        )
    if other.thread == TRY and thread.thread != TRY:
        return SetupBusy("the question you put to the agent")
    here = "" if other == thread else " about this agent"
    return SetupBusy(f"your last {'click' if role == CARD else 'message'}{here}")


class SetupStore(Protocol):
    async def get(self, thread: SetupThread) -> Conversation | None: ...

    async def begin(
        self, thread: SetupThread, key: str, body: dict[str, Any], at: datetime, conn: Any = None
    ) -> tuple[Conversation, bool]:
        """Store a person's message and begin the turn that answers it, in one step. False
        when ``key`` already stored one: nothing changes. ``SetupBusy`` while a turn of this
        person runs, here or in another thread."""
        ...

    async def begin_again(self, thread: SetupThread, at: datetime) -> Conversation | None:
        """Begin a new turn for the message a failed turn left unanswered. None when the
        thread has not failed. ``SetupBusy`` as for ``begin``."""
        ...

    async def begin_step(self, thread: SetupThread, turn_no: int) -> list[SetupMessage]:
        """The thread's messages, for a model step of the running turn. Every card outcome in
        them counts as read. ``TurnMoved`` when the turn is not running."""
        ...

    async def require_turn(self, thread: SetupThread, turn_no: int, conn: Any = None) -> None:
        """``TurnMoved`` unless this turn is still running. With ``conn``, the turn cannot
        end before that unit of work does."""
        ...

    async def add(
        self,
        thread: SetupThread,
        turn_no: int,
        role: str,
        key: str,
        body: dict[str, Any],
        at: datetime,
        tool: str | None = None,
        tool_ref: str | None = None,
    ) -> SetupMessage:
        """Store what the turn wrote under ``key``, and return what is stored there."""
        ...

    async def find(self, thread: SetupThread, key: str) -> SetupMessage | None: ...

    async def messages(self, thread: SetupThread, after: int = 0) -> list[SetupMessage]:
        """The messages after ``after``, oldest first."""
        ...

    async def finish(self, thread: SetupThread, turn_no: int, state: str, at: datetime) -> bool:
        """End the turn. False when it is not running any more; one whose conversation was
        started again stops counting as running."""
        ...

    async def settle_card(
        self,
        thread: SetupThread,
        tool_ref: str,
        outcome: dict[str, Any],
        at: datetime,
        answer: bool = True,
    ) -> tuple[SetupMessage, Conversation | None] | None:
        """Keep what the person did with a card, once, and begin the turn that answers it.
        None when there is no such card. No conversation when nothing was begun: the card was
        settled before, ``answer`` is False, or a turn runs and the card waits for it."""
        ...

    async def begin_waiting_card(
        self, tenant_id: str, member_id: str, at: datetime
    ) -> tuple[SetupThread, Conversation] | None:
        """Begin the turn of a card that waited; None when none waits or a turn runs."""
        ...

    async def talks(self, tenant_id: str, member_id: str) -> list[tuple[str, datetime]]:
        """The agents this person has a setup conversation about and when it last changed,
        newest first."""
        ...

    async def clear(self, thread: SetupThread, at: datetime) -> None:
        """Delete the messages. The row stays, so a turn number is never used twice, and a turn
        that runs counts as running until it ends or is given up."""
        ...

    async def delete_tenant(self, tenant_id: str, conn: Any = None) -> None: ...

    async def record_spend(
        self, tenant_id: str, member_id: str, usage_key: str, cost: Decimal | None, at: datetime
    ) -> None: ...

    async def member_spend(
        self, tenant_id: str, member_id: str, start: datetime
    ) -> tuple[Decimal, int]:
        """The person's spend from ``start`` on, and how many calls have no known price."""
        ...


class _Sealed:
    """Encrypts and decrypts bodies. A key made since the last refresh is loaded once."""

    def __init__(self, keys: KeyStore):
        self._keys = keys

    async def _seal(self, tenant_id: str, body: dict[str, Any]) -> tuple[bytes, int]:
        plain = json.dumps(body, ensure_ascii=False).encode()
        try:
            return encrypt_for_tenant(self._keys, tenant_id, plain)
        except TenantKeyError:
            await self._keys.refresh()
            return encrypt_for_tenant(self._keys, tenant_id, plain)

    async def _open(self, tenant_id: str, blob: bytes, version: int) -> dict[str, Any]:
        try:
            plain = decrypt_for_tenant(self._keys, tenant_id, blob, version)
        except TenantKeyError:
            await self._keys.refresh()
            plain = decrypt_for_tenant(self._keys, tenant_id, blob, version)
        return json.loads(plain)


_CONVERSATION = "state, turn_no, last_seq, created_at, turn_at, last_at, card_waiting, ending_turn"
# A turn that counts as running.
_RUNS = f"(state = '{WORKING}' OR ending_turn IS NOT NULL)"
_MESSAGE = "seq, turn_no, role, step_key, body_encrypted, key_version, tool, tool_ref, at"
_THREAD = "tenant_id = %s AND agent_id = %s AND member_id = %s AND thread = %s"


class PostgresSetupStore(_Sealed):
    def __init__(self, pool: AsyncConnectionPool, keys: KeyStore):
        super().__init__(keys)
        self._pool = pool

    async def _message(self, tenant_id: str, row: tuple) -> SetupMessage:
        seq, turn_no, role, key, blob, version, tool, tool_ref, at = row
        body = await self._open(tenant_id, bytes(blob), version)
        return SetupMessage(seq, turn_no, role, key, body, tool, tool_ref, at)

    @staticmethod
    async def _row(db, thread: SetupThread, lock: str = "") -> Conversation | None:
        cur = await db.execute(
            f"SELECT {_CONVERSATION} FROM setup_conversations WHERE {_THREAD} {lock}", thread.key
        )
        row = await cur.fetchone()
        return None if row is None else Conversation(*row)

    @staticmethod
    async def _stored(db, thread: SetupThread, key: str) -> tuple | None:
        cur = await db.execute(
            f"SELECT {_MESSAGE} FROM setup_messages WHERE {_THREAD} AND step_key = %s",
            (*thread.key, key),
        )
        return await cur.fetchone()

    @staticmethod
    async def _insert(
        db, thread: SetupThread, turn_no, role, key, sealed, at, tool=None, tool_ref=None
    ) -> int:
        cur = await db.execute(
            f"UPDATE setup_conversations SET last_seq = last_seq + 1, last_at = %s "
            f"WHERE {_THREAD} RETURNING last_seq",
            (at, *thread.key),
        )
        (seq,) = await cur.fetchone()
        await db.execute(
            """
            INSERT INTO setup_messages
              (tenant_id, agent_id, member_id, thread, seq, turn_no, role, step_key,
               body_encrypted, key_version, tool, tool_ref, at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (*thread.key, seq, turn_no, role, key, *sealed, tool, tool_ref, at),
        )
        return seq

    @staticmethod
    async def _lock_member(db, tenant_id: str, member_id: str) -> None:
        await db.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (ids.setup_member_lock(tenant_id, member_id),),
        )

    @staticmethod
    async def _next_turn(db, thread: SetupThread, at: datetime) -> Conversation | None:
        """Under the member's lock. None when another turn of the person runs."""
        await db.execute(
            f"UPDATE setup_conversations SET ending_turn = NULL, "
            f"state = CASE WHEN state = '{WORKING}' THEN '{FAILED}' ELSE state END "
            f"WHERE tenant_id = %s AND member_id = %s AND {_RUNS} AND turn_at <= %s",
            (thread.tenant_id, thread.member_id, at - GIVE_UP_AFTER),
        )
        cur = await db.execute(
            f"UPDATE setup_conversations SET state = '{WORKING}', turn_no = turn_no + 1, "
            f"turn_at = %s, last_at = %s, card_waiting = false WHERE {_THREAD} AND NOT EXISTS ("
            "SELECT 1 FROM setup_conversations WHERE tenant_id = %s AND member_id = %s "
            f"AND {_RUNS}) RETURNING {_CONVERSATION}",
            (at, at, *thread.key, thread.tenant_id, thread.member_id),
        )
        row = await cur.fetchone()
        return None if row is None else Conversation(*row)

    @staticmethod
    async def _refusal(db, thread: SetupThread) -> SetupBusy:
        cur = await db.execute(
            f"""
            SELECT agent_id, thread, ending_turn IS NOT NULL,
                   (SELECT m.role FROM setup_messages m
                    WHERE m.tenant_id = c.tenant_id AND m.agent_id = c.agent_id
                      AND m.member_id = c.member_id AND m.thread = c.thread
                      AND m.role IN ('{PERSON}', '{CARD}') ORDER BY m.seq DESC LIMIT 1)
            FROM setup_conversations c WHERE tenant_id = %s AND member_id = %s AND {_RUNS}
            """,
            (thread.tenant_id, thread.member_id),
        )
        row = await cur.fetchone()
        if row is None:  # it ended just now
            return SetupBusy("your last message")
        agent_id, name, ending, role = row
        other = SetupThread(thread.tenant_id, agent_id, thread.member_id, name)
        return _busy(thread, other, ending, role)

    async def _card_turn(self, db, thread: SetupThread, at: datetime) -> Conversation | None:
        row = await self._next_turn(db, thread, at)
        if row is None:
            return None
        sealed = await self._seal(thread.tenant_id, {})
        key = ids.setup_card_key(row.turn_no)
        seq = await self._insert(db, thread, row.turn_no, CARD, key, sealed, at)
        return replace(row, last_seq=seq)

    async def get(self, thread):
        async with tenant_transaction(self._pool, thread.tenant_id) as db:
            return await self._row(db, thread)

    async def begin(self, thread, key, body, at, conn=None):
        sealed = await self._seal(thread.tenant_id, body)
        async with joined_transaction(self._pool, thread.tenant_id, conn) as db:
            await self._lock_member(db, thread.tenant_id, thread.member_id)
            await db.execute(
                """
                INSERT INTO setup_conversations
                  (tenant_id, agent_id, member_id, thread, state, turn_no, created_at, turn_at,
                   last_at)
                VALUES (%s, %s, %s, %s, 'waiting', 0, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (*thread.key, at, at, at),
            )
            row = await self._row(db, thread, "FOR UPDATE")
            assert row is not None
            if await self._stored(db, thread, key) is not None:
                return row, False
            row = await self._next_turn(db, thread, at)
            if row is None:
                raise await self._refusal(db, thread)
            seq = await self._insert(db, thread, row.turn_no, PERSON, key, sealed, at)
            return replace(row, last_seq=seq), True

    async def begin_again(self, thread, at):
        async with tenant_transaction(self._pool, thread.tenant_id) as db:
            await self._lock_member(db, thread.tenant_id, thread.member_id)
            row = await self._row(db, thread, "FOR UPDATE")
            if row is None or row.state != FAILED:
                return None
            row = await self._next_turn(db, thread, at)
            if row is None:
                raise await self._refusal(db, thread)
            return row

    async def begin_step(self, thread, turn_no):
        # The row stays locked while the messages are read: a card settled now is either among
        # them or still waits afterwards.
        async with tenant_transaction(self._pool, thread.tenant_id) as db:
            await self.require_turn(thread, turn_no, conn=db)
            await db.execute(
                f"UPDATE setup_conversations SET card_waiting = false WHERE {_THREAD}", thread.key
            )
            rows = await self._rows(db, thread, 0)
        return [await self._message(thread.tenant_id, row) for row in rows]

    async def require_turn(self, thread, turn_no, conn=None):
        async with joined_transaction(self._pool, thread.tenant_id, conn) as db:
            row = await self._row(db, thread, "FOR UPDATE")
        if row is None or row.state != WORKING or row.turn_no != turn_no:
            raise TurnMoved()

    async def add(self, thread, turn_no, role, key, body, at, tool=None, tool_ref=None):
        sealed = await self._seal(thread.tenant_id, body)
        async with tenant_transaction(self._pool, thread.tenant_id) as db:
            await self.require_turn(thread, turn_no, conn=db)
            stored = await self._stored(db, thread, key)
            if stored is None:
                await self._insert(db, thread, turn_no, role, key, sealed, at, tool, tool_ref)
                stored = await self._stored(db, thread, key)
        assert stored is not None
        return await self._message(thread.tenant_id, stored)

    async def find(self, thread, key):
        async with tenant_transaction(self._pool, thread.tenant_id) as db:
            row = await self._stored(db, thread, key)
        return None if row is None else await self._message(thread.tenant_id, row)

    @staticmethod
    async def _rows(db, thread: SetupThread, after: int) -> list[tuple]:
        cur = await db.execute(
            f"SELECT {_MESSAGE} FROM setup_messages WHERE {_THREAD} AND seq > %s ORDER BY seq",
            (*thread.key, after),
        )
        return await cur.fetchall()

    async def messages(self, thread, after=0):
        async with tenant_transaction(self._pool, thread.tenant_id) as db:
            rows = await self._rows(db, thread, after)
        return [await self._message(thread.tenant_id, row) for row in rows]

    async def finish(self, thread, turn_no, state, at):
        async with tenant_transaction(self._pool, thread.tenant_id) as db:
            cur = await db.execute(
                f"UPDATE setup_conversations SET state = %s, last_at = %s "
                f"WHERE {_THREAD} AND turn_no = %s AND state = '{WORKING}'",
                (state, at, *thread.key, turn_no),
            )
            if cur.rowcount == 1:
                return True
            await db.execute(
                f"UPDATE setup_conversations SET ending_turn = NULL "
                f"WHERE {_THREAD} AND ending_turn = %s",
                (*thread.key, turn_no),
            )
            return False

    async def settle_card(self, thread, tool_ref, outcome, at, answer=True):
        async with tenant_transaction(self._pool, thread.tenant_id) as db:
            await self._lock_member(db, thread.tenant_id, thread.member_id)
            await self._row(db, thread, "FOR UPDATE")
            cur = await db.execute(
                f"SELECT {_MESSAGE} FROM setup_messages "
                f"WHERE {_THREAD} AND role = '{TOOL}' AND tool_ref = %s",
                (*thread.key, tool_ref),
            )
            row = await cur.fetchone()
            if row is None:
                return None
            message = await self._message(thread.tenant_id, row)
            if not message.body.get("card"):
                return None
            if message.body.get("outcome"):
                return message, None
            body = {**message.body, "outcome": outcome}
            blob, version = await self._seal(thread.tenant_id, body)
            await db.execute(
                f"UPDATE setup_messages SET body_encrypted = %s, key_version = %s "
                f"WHERE {_THREAD} AND seq = %s",
                (blob, version, *thread.key, message.seq),
            )
            row = await self._card_turn(db, thread, at) if answer else None
            if answer and row is None:
                await db.execute(
                    f"UPDATE setup_conversations SET card_waiting = true WHERE {_THREAD}",
                    thread.key,
                )
        return replace(message, body=body), row

    async def begin_waiting_card(self, tenant_id, member_id, at):
        async with tenant_transaction(self._pool, tenant_id) as db:
            await self._lock_member(db, tenant_id, member_id)
            cur = await db.execute(
                "SELECT agent_id, thread FROM setup_conversations WHERE tenant_id = %s "
                "AND member_id = %s AND card_waiting ORDER BY last_at LIMIT 1",
                (tenant_id, member_id),
            )
            found = await cur.fetchone()
            if found is None:
                return None
            thread = SetupThread(tenant_id, found[0], member_id, found[1])
            row = await self._card_turn(db, thread, at)
            return None if row is None else (thread, row)

    async def talks(self, tenant_id, member_id):
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                "SELECT agent_id, last_at FROM setup_conversations WHERE tenant_id = %s "
                f"AND member_id = %s AND thread = '{TALK}' ORDER BY last_at DESC, agent_id",
                (tenant_id, member_id),
            )
            return [(agent_id, last_at) for agent_id, last_at in await cur.fetchall()]

    async def clear(self, thread, at):
        async with tenant_transaction(self._pool, thread.tenant_id) as db:
            await self._row(db, thread, "FOR UPDATE")
            await db.execute(f"DELETE FROM setup_messages WHERE {_THREAD}", thread.key)
            await db.execute(
                f"UPDATE setup_conversations SET state = '{WAITING}', turn_no = turn_no + 1, "
                "ending_turn = CASE WHEN state = 'working' THEN turn_no ELSE ending_turn END, "
                f"last_at = %s, card_waiting = false WHERE {_THREAD}",
                (at, *thread.key),
            )

    async def delete_tenant(self, tenant_id, conn=None):
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            for table in ("setup_messages", "setup_conversations", "setup_spend"):
                await db.execute(f"DELETE FROM {table} WHERE tenant_id = %s", (tenant_id,))

    async def record_spend(self, tenant_id, member_id, usage_key, cost, at):
        async with tenant_transaction(self._pool, tenant_id) as db:
            await db.execute(
                """
                INSERT INTO setup_spend (tenant_id, usage_key, member_id, cost_usd, at)
                VALUES (%s, %s, %s, %s, %s) ON CONFLICT (tenant_id, usage_key) DO NOTHING
                """,
                (tenant_id, usage_key, member_id, cost, at),
            )

    async def member_spend(self, tenant_id, member_id, start):
        # A call priced later has its price in usage_adjustments, as in the usage totals.
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                """
                SELECT COALESCE(sum(COALESCE(s.cost_usd, a.cost_usd)), 0),
                       count(*) FILTER (WHERE s.cost_usd IS NULL AND a.cost_usd IS NULL)
                FROM setup_spend s
                LEFT JOIN usage_adjustments a
                  ON a.tenant_id = s.tenant_id AND a.usage_key = s.usage_key
                WHERE s.tenant_id = %s AND s.member_id = %s AND s.at >= %s
                """,
                (tenant_id, member_id, start),
            )
            cost, unpriced = await cur.fetchone()
        return Decimal(cost), int(unpriced)


class InMemorySetupStore(_Sealed):
    """The same contract for tests, bodies encrypted too."""

    def __init__(self, keys: KeyStore):
        super().__init__(keys)
        self._threads: dict[SetupThread, Conversation] = {}
        # Each message with its body left empty, beside the encrypted body.
        self._messages: dict[SetupThread, list[tuple[SetupMessage, tuple[bytes, int]]]] = {}
        self._spend: dict[tuple[str, str], tuple[str, Decimal | None, datetime]] = {}

    def snapshot(self) -> tuple:
        return (
            dict(self._threads),
            {k: list(v) for k, v in self._messages.items()},
            copy.copy(self._spend),
        )

    def restore(self, state: tuple) -> None:
        self._threads, self._messages, self._spend = state

    async def _opened(self, thread: SetupThread, row) -> SetupMessage:
        message, sealed = row
        return replace(message, body=await self._open(thread.tenant_id, *sealed))

    def _stored(self, thread: SetupThread, key: str):
        rows = self._messages.get(thread, [])
        return next((r for r in rows if r[0].step_key == key), None)

    def _insert(self, thread, turn_no, role, key, sealed, at, tool=None, tool_ref=None) -> None:
        row = self._threads[thread]
        seq = row.last_seq + 1
        self._threads[thread] = replace(row, last_seq=seq, last_at=at)
        message = SetupMessage(seq, turn_no, role, key, {}, tool, tool_ref, at)
        self._messages.setdefault(thread, []).append((message, sealed))

    def _working(self, thread: SetupThread, at: datetime) -> SetupThread | None:
        """The person's thread whose turn runs, after closing one that never ended."""
        for other, row in list(self._threads.items()):
            if (other.tenant_id, other.member_id) != (thread.tenant_id, thread.member_id):
                continue
            if row.state == WORKING or row.ending_turn is not None:
                if row.turn_at > at - GIVE_UP_AFTER:
                    return other
                state = FAILED if row.state == WORKING else row.state
                self._threads[other] = replace(row, state=state, ending_turn=None)
        return None

    def _next_turn(self, thread: SetupThread, at: datetime) -> Conversation:
        running = self._working(thread, at)
        if running is not None:
            begun = [m.role for m, _ in self._messages.get(running, []) if m.role in (PERSON, CARD)]
            ending = self._threads[running].ending_turn is not None
            raise _busy(thread, running, ending, begun[-1] if begun else None)
        row = self._threads.get(thread) or Conversation(WAITING, 0, 0, at, at, at)
        row = replace(
            row,
            state=WORKING,
            turn_no=row.turn_no + 1,
            turn_at=at,
            last_at=at,
            card_waiting=False,
        )
        self._threads[thread] = row
        return row

    async def _card_turn(self, thread: SetupThread, at: datetime) -> Conversation | None:
        sealed = await self._seal(thread.tenant_id, {})
        try:
            row = self._next_turn(thread, at)
        except SetupBusy:
            return None
        self._insert(thread, row.turn_no, CARD, ids.setup_card_key(row.turn_no), sealed, at)
        return self._threads[thread]

    async def get(self, thread):
        return self._threads.get(thread)

    async def begin(self, thread, key, body, at, conn=None):
        sealed = await self._seal(thread.tenant_id, body)
        if self._stored(thread, key) is not None:
            return self._threads[thread], False
        row = self._next_turn(thread, at)
        self._insert(thread, row.turn_no, PERSON, key, sealed, at)
        return self._threads[thread], True

    async def begin_again(self, thread, at):
        row = self._threads.get(thread)
        return None if row is None or row.state != FAILED else self._next_turn(thread, at)

    async def begin_step(self, thread, turn_no):
        await self.require_turn(thread, turn_no)
        self._threads[thread] = replace(self._threads[thread], card_waiting=False)
        return await self.messages(thread)

    async def require_turn(self, thread, turn_no, conn=None):
        row = self._threads.get(thread)
        if row is None or row.state != WORKING or row.turn_no != turn_no:
            raise TurnMoved()

    async def add(self, thread, turn_no, role, key, body, at, tool=None, tool_ref=None):
        sealed = await self._seal(thread.tenant_id, body)
        await self.require_turn(thread, turn_no)
        if self._stored(thread, key) is None:
            self._insert(thread, turn_no, role, key, sealed, at, tool, tool_ref)
        return await self._opened(thread, self._stored(thread, key))

    async def find(self, thread, key):
        row = self._stored(thread, key)
        return None if row is None else await self._opened(thread, row)

    async def messages(self, thread, after=0):
        rows = [r for r in self._messages.get(thread, []) if r[0].seq > after]
        return [await self._opened(thread, r) for r in rows]

    async def finish(self, thread, turn_no, state, at):
        row = self._threads.get(thread)
        if row is None or row.state != WORKING or row.turn_no != turn_no:
            if row is not None and row.ending_turn == turn_no:
                self._threads[thread] = replace(row, ending_turn=None)
            return False
        self._threads[thread] = replace(row, state=state, last_at=at)
        return True

    async def settle_card(self, thread, tool_ref, outcome, at, answer=True):
        rows = self._messages.get(thread, [])
        for i, row in enumerate(rows):
            if row[0].role != TOOL or row[0].tool_ref != tool_ref:
                continue
            message = await self._opened(thread, row)
            if not message.body.get("card"):
                return None
            if message.body.get("outcome"):
                return message, None
            body = {**message.body, "outcome": outcome}
            rows[i] = (row[0], await self._seal(thread.tenant_id, body))
            begun = await self._card_turn(thread, at) if answer else None
            if answer and begun is None:
                self._threads[thread] = replace(self._threads[thread], card_waiting=True)
            return replace(message, body=body), begun
        return None

    async def begin_waiting_card(self, tenant_id, member_id, at):
        waiting = [
            (row.last_at, thread)
            for thread, row in self._threads.items()
            if (thread.tenant_id, thread.member_id) == (tenant_id, member_id) and row.card_waiting
        ]
        if not waiting:
            return None
        _, thread = min(waiting, key=lambda w: w[0])
        row = await self._card_turn(thread, at)
        return None if row is None else (thread, row)

    async def talks(self, tenant_id, member_id):
        found = [
            (thread.agent_id, row.last_at)
            for thread, row in self._threads.items()
            if (thread.tenant_id, thread.member_id, thread.thread) == (tenant_id, member_id, TALK)
        ]
        return sorted(sorted(found), key=lambda t: t[1], reverse=True)

    async def clear(self, thread, at):
        self._messages.pop(thread, None)
        row = self._threads.get(thread)
        if row is not None:
            self._threads[thread] = replace(
                row,
                state=WAITING,
                turn_no=row.turn_no + 1,
                last_at=at,
                card_waiting=False,
                ending_turn=row.turn_no if row.state == WORKING else row.ending_turn,
            )

    async def delete_tenant(self, tenant_id, conn=None):
        self._threads = {t: r for t, r in self._threads.items() if t.tenant_id != tenant_id}
        self._messages = {t: r for t, r in self._messages.items() if t.tenant_id != tenant_id}
        self._spend = {k: r for k, r in self._spend.items() if k[0] != tenant_id}

    async def record_spend(self, tenant_id, member_id, usage_key, cost, at):
        self._spend.setdefault((tenant_id, usage_key), (member_id, cost, at))

    async def member_spend(self, tenant_id, member_id, start):
        costs = [
            cost
            for (tenant, _), (member, cost, at) in self._spend.items()
            if tenant == tenant_id and member == member_id and at >= start
        ]
        return sum((c for c in costs if c is not None), Decimal(0)), costs.count(None)
