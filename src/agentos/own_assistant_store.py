"""The connections of people's own AI assistants to the console, and what was handed out.

A person allows a connection on the console's page; it acts as that person and nobody else. The
assistant gets a code, trades it for an access and a refresh token, and trades each refresh token
for the next pair. Every one is ``<tenant>.<256 random bits>`` and stored as its SHA-256: the
tenant only names the row-level-security scope of the lookup, and the stored row decides.

A code and a refresh token work once. One that comes back, or that comes from another client, was
copied: the whole connection ends, with every token it had. So does a code sent with the wrong
callback or verifier.

``find`` answers for one call and nothing longer. ``exists`` is asked again inside a change's
unit of work, whose lock ``end`` and the removal of a member take too, so no change lands after a
connection ended.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import secrets
import uuid
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any, Protocol

from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.stores import joined_transaction, tenant_transaction

CODE_LIFETIME = timedelta(minutes=2)
ACCESS_LIFETIME = timedelta(hours=1)
# From the last refresh: an assistant nobody uses for this long asks to be allowed again.
REFRESH_LIFETIME = timedelta(days=30)
# From when the person allowed it, however often it was renewed. Slack is asked at each renewal
# whether they are still there, but may not answer.
CONNECTION_LIFETIME = timedelta(days=90)

CODE, ACCESS, REFRESH = "code", "access", "refresh"


@dataclass(frozen=True)
class AssistantConnection:
    tenant_id: str
    connection_id: str
    user_id: str
    client_name: str
    created_at: datetime
    last_used_at: datetime | None
    expires_at: datetime


@dataclass(frozen=True)
class CodeGrant:
    """What a code is bound to: the client, the callback it is sent to, and the S256 challenge."""

    client_sha256: str
    redirect_uri: str
    challenge: str


@dataclass(frozen=True)
class IssuedTokens:
    connection: AssistantConnection
    access: str
    refresh: str
    access_until: datetime


@dataclass(frozen=True)
class _Token:
    connection_id: str
    kind: str
    client_sha256: str
    expires_at: datetime
    redirect_uri: str | None = None
    challenge: str | None = None
    spent_at: datetime | None = None


def token_hash(token: str) -> str:
    """What is stored for a code or token: its SHA-256, in hex."""
    return hashlib.sha256(token.encode()).hexdigest()


def challenge_of(verifier: str) -> str:
    """The S256 challenge of a PKCE verifier."""
    digest = hashlib.sha256(verifier.encode()).digest()
    return base64.urlsafe_b64encode(digest).decode().rstrip("=")


def _new_token(tenant_id: str) -> str:
    return f"{tenant_id}.{secrets.token_urlsafe(32)}"


def _new_connection(
    tenant_id: str, user_id: str, client_name: str, now: datetime
) -> AssistantConnection:
    return AssistantConnection(
        tenant_id=tenant_id,
        connection_id=ids.assistant_connection_id(tenant_id, uuid.uuid4().hex),
        user_id=user_id,
        client_name=client_name,
        created_at=now,
        last_used_at=None,
        expires_at=now + CODE_LIFETIME,
    )


def _fits(token: _Token, client_sha256: str, redirect_uri: str, verifier: str) -> bool:
    """Whether what came with an unspent code or refresh token is what it was given for."""
    if token.spent_at is not None or not hmac.compare_digest(token.client_sha256, client_sha256):
        return False
    if token.kind == REFRESH:
        return True
    return token.redirect_uri == redirect_uri and hmac.compare_digest(
        token.challenge or "", challenge_of(verifier)
    )


class AssistantStore(Protocol):
    async def allow(
        self,
        tenant_id: str,
        user_id: str,
        client_name: str,
        grant: CodeGrant,
        now: datetime,
        conn: Any = None,
    ) -> tuple[AssistantConnection, str]:
        """A new connection of this person and its code. Drops the tenant's expired ones."""
        ...

    async def holder(
        self, tenant_id: str, kind: str, token: str, client_sha256: str, now: datetime
    ) -> str | None:
        """Whose code or refresh token (``kind``) this is, or None when it is not known, ran
        out, is spent or is another client's. Changes nothing."""
        ...

    async def trade(
        self,
        tenant_id: str,
        kind: str,
        token: str,
        client_sha256: str,
        now: datetime,
        redirect_uri: str = "",
        verifier: str = "",
    ) -> IssuedTokens | None:
        """An access and a refresh token for a code or a refresh token (``kind``), or None.
        One that is spent, or came with something else than it was given for, ends its
        connection."""
        ...

    async def find(self, tenant_id: str, access: str, now: datetime) -> AssistantConnection | None:
        """The connection a live access token belongs to, marked as used now."""
        ...

    async def exists(self, tenant_id: str, connection_id: str, conn: Any = None) -> bool: ...

    async def of_person(
        self, tenant_id: str, user_id: str, now: datetime
    ) -> list[AssistantConnection]:
        """This person's connections an assistant took up, the last made first."""
        ...

    async def end(self, tenant_id: str, user_id: str, connection_id: str, conn: Any = None) -> bool:
        """End one connection of this person. False when they have no such one."""
        ...

    async def end_person(self, tenant_id: str, user_id: str, conn: Any = None) -> None: ...

    async def delete_tenant(self, tenant_id: str, conn: Any = None) -> None: ...

    async def count_call(self, tenant_id: str, user_id: str, now: datetime) -> int:
        """Count one call; how many this person's assistants made in this minute."""
        ...


_COLUMNS = "tenant_id, connection_id, user_id, client_name, created_at, last_used_at, expires_at"


class PostgresAssistantStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def allow(self, tenant_id, user_id, client_name, grant, now, conn=None):
        made, code = _new_connection(tenant_id, user_id, client_name, now), _new_token(tenant_id)
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await db.execute(
                "DELETE FROM assistant_connections WHERE tenant_id = %s AND expires_at <= %s",
                (tenant_id, now),
            )
            await db.execute(
                f"INSERT INTO assistant_connections ({_COLUMNS}) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (
                    tenant_id,
                    made.connection_id,
                    user_id,
                    client_name,
                    now,
                    None,
                    made.expires_at,
                ),
            )
            await self._put(
                db,
                tenant_id,
                code,
                _Token(
                    made.connection_id,
                    CODE,
                    grant.client_sha256,
                    made.expires_at,
                    grant.redirect_uri,
                    grant.challenge,
                ),
            )
        return made, code

    @staticmethod
    async def _put(db: Any, tenant_id: str, raw: str, token: _Token) -> None:
        await db.execute(
            """
            INSERT INTO assistant_tokens
              (tenant_id, token_hash, connection_id, kind, client_sha256, redirect_uri,
               challenge, expires_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                tenant_id,
                token_hash(raw),
                token.connection_id,
                token.kind,
                token.client_sha256,
                token.redirect_uri,
                token.challenge,
                token.expires_at,
            ),
        )

    async def holder(self, tenant_id, kind, token, client_sha256, now):
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                """
                SELECT c.user_id FROM assistant_tokens t
                JOIN assistant_connections c USING (tenant_id, connection_id)
                WHERE t.tenant_id = %s AND t.token_hash = %s AND t.kind = %s
                  AND t.client_sha256 = %s AND t.expires_at > %s AND t.spent_at IS NULL
                """,
                (tenant_id, token_hash(token), kind, client_sha256, now),
            )
            row = await cur.fetchone()
        return None if row is None else row[0]

    async def trade(self, tenant_id, kind, token, client_sha256, now, redirect_uri="", verifier=""):
        key = (tenant_id, token_hash(token), kind)
        async with tenant_transaction(self._pool, tenant_id) as db:
            # The connection is locked first and the token read after it, so of two that come
            # with the same token at once the second sees it spent.
            cur = await db.execute(
                f"""
                SELECT {_COLUMNS} FROM assistant_connections
                WHERE tenant_id = %s AND connection_id = (
                  SELECT connection_id FROM assistant_tokens
                  WHERE tenant_id = %s AND token_hash = %s AND kind = %s)
                FOR UPDATE
                """,
                (tenant_id, *key),
            )
            row = await cur.fetchone()
            if row is None:
                return None
            connection = AssistantConnection(*row)
            cur = await db.execute(
                """
                SELECT connection_id, kind, client_sha256, expires_at, redirect_uri, challenge,
                       spent_at
                FROM assistant_tokens WHERE tenant_id = %s AND token_hash = %s AND kind = %s
                """,
                key,
            )
            row = await cur.fetchone()
            if row is None or row[3] <= now:
                return None
            if not _fits(_Token(*row), client_sha256, redirect_uri, verifier):
                await db.execute(
                    "DELETE FROM assistant_connections WHERE tenant_id = %s AND connection_id = %s",
                    (tenant_id, connection.connection_id),
                )
                return None
            await db.execute(
                "UPDATE assistant_tokens SET spent_at = %s "
                "WHERE tenant_id = %s AND token_hash = %s AND kind = %s",
                (now, *key),
            )
            await db.execute(
                "DELETE FROM assistant_tokens "
                "WHERE tenant_id = %s AND connection_id = %s AND expires_at <= %s",
                (tenant_id, connection.connection_id, now),
            )
            issued = _issue(connection, now)
            for raw, made in _pair(issued, client_sha256):
                await self._put(db, tenant_id, raw, made)
            await db.execute(
                "UPDATE assistant_connections SET last_used_at = %s, expires_at = %s "
                "WHERE tenant_id = %s AND connection_id = %s",
                (now, issued.connection.expires_at, tenant_id, connection.connection_id),
            )
        return issued

    async def find(self, tenant_id, access, now):
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                f"""
                UPDATE assistant_connections SET last_used_at = %s
                WHERE tenant_id = %s AND connection_id = (
                  SELECT connection_id FROM assistant_tokens
                  WHERE tenant_id = %s AND token_hash = %s AND kind = %s AND expires_at > %s)
                RETURNING {_COLUMNS}
                """,
                (now, tenant_id, tenant_id, token_hash(access), ACCESS, now),
            )
            row = await cur.fetchone()
        return None if row is None else AssistantConnection(*row)

    async def exists(self, tenant_id, connection_id, conn=None):
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                "SELECT 1 FROM assistant_connections WHERE tenant_id = %s AND connection_id = %s",
                (tenant_id, connection_id),
            )
            return await cur.fetchone() is not None

    async def of_person(self, tenant_id, user_id, now):
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                f"""
                SELECT {_COLUMNS} FROM assistant_connections
                WHERE tenant_id = %s AND user_id = %s AND expires_at > %s
                  AND last_used_at IS NOT NULL
                ORDER BY created_at DESC, connection_id
                """,
                (tenant_id, user_id, now),
            )
            return [AssistantConnection(*row) for row in await cur.fetchall()]

    async def end(self, tenant_id, user_id, connection_id, conn=None):
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                "DELETE FROM assistant_connections "
                "WHERE tenant_id = %s AND user_id = %s AND connection_id = %s",
                (tenant_id, user_id, connection_id),
            )
            return cur.rowcount == 1

    async def end_person(self, tenant_id, user_id, conn=None):
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            for table in ("assistant_connections", "assistant_calls"):
                await db.execute(
                    f"DELETE FROM {table} WHERE tenant_id = %s AND user_id = %s",
                    (tenant_id, user_id),
                )

    async def delete_tenant(self, tenant_id, conn=None):
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            for table in ("assistant_connections", "assistant_calls"):
                await db.execute(f"DELETE FROM {table} WHERE tenant_id = %s", (tenant_id,))

    async def count_call(self, tenant_id, user_id, now):
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                """
                INSERT INTO assistant_calls AS c (tenant_id, user_id, minute, calls)
                VALUES (%s, %s, %s, 1)
                ON CONFLICT (tenant_id, user_id) DO UPDATE SET
                  calls = CASE WHEN c.minute = EXCLUDED.minute THEN c.calls + 1 ELSE 1 END,
                  minute = EXCLUDED.minute
                RETURNING calls
                """,
                (tenant_id, user_id, _minute(now)),
            )
            return (await cur.fetchone())[0]


def _minute(now: datetime) -> datetime:
    return now.replace(second=0, microsecond=0)


def _issue(connection: AssistantConnection, now: datetime) -> IssuedTokens:
    ends = connection.created_at + CONNECTION_LIFETIME
    taken_up = replace(connection, last_used_at=now, expires_at=min(now + REFRESH_LIFETIME, ends))
    tenant_id = connection.tenant_id
    access_until = min(now + ACCESS_LIFETIME, ends)
    return IssuedTokens(taken_up, _new_token(tenant_id), _new_token(tenant_id), access_until)


def _pair(issued: IssuedTokens, client_sha256: str) -> list[tuple[str, _Token]]:
    one, until = issued.connection.connection_id, issued.connection.expires_at
    return [
        (issued.access, _Token(one, ACCESS, client_sha256, issued.access_until)),
        (issued.refresh, _Token(one, REFRESH, client_sha256, until)),
    ]


class InMemoryAssistantStore:
    def __init__(self) -> None:
        self._connections: dict[tuple[str, str], AssistantConnection] = {}
        self._tokens: dict[tuple[str, str], _Token] = {}
        self._calls: dict[tuple[str, str], tuple[datetime, int]] = {}

    def snapshot(self) -> tuple:
        return dict(self._connections), dict(self._tokens), dict(self._calls)

    def restore(self, state: tuple) -> None:
        self._connections, self._tokens, self._calls = (dict(part) for part in state)

    def _drop(self, tenant_id: str, gone) -> None:
        """Delete the tenant's connections that ``gone`` names, and their tokens."""
        ended = {k for k, c in self._connections.items() if k[0] == tenant_id and gone(c)}
        self._connections = {k: c for k, c in self._connections.items() if k not in ended}
        self._tokens = {
            k: t for k, t in self._tokens.items() if (k[0], t.connection_id) not in ended
        }

    async def allow(self, tenant_id, user_id, client_name, grant, now, conn=None):
        made, code = _new_connection(tenant_id, user_id, client_name, now), _new_token(tenant_id)
        self._drop(tenant_id, lambda c: c.expires_at <= now)
        self._connections[(tenant_id, made.connection_id)] = made
        self._tokens[(tenant_id, token_hash(code))] = _Token(
            made.connection_id,
            CODE,
            grant.client_sha256,
            made.expires_at,
            grant.redirect_uri,
            grant.challenge,
        )
        return made, code

    async def holder(self, tenant_id, kind, token, client_sha256, now):
        held = self._tokens.get((tenant_id, token_hash(token)))
        if held is None or held.kind != kind or held.client_sha256 != client_sha256:
            return None
        if held.expires_at <= now or held.spent_at is not None:
            return None
        return self._connections[(tenant_id, held.connection_id)].user_id

    async def trade(self, tenant_id, kind, token, client_sha256, now, redirect_uri="", verifier=""):
        key = (tenant_id, token_hash(token))
        held = self._tokens.get(key)
        if held is None or held.kind != kind or held.expires_at <= now:
            return None
        if not _fits(held, client_sha256, redirect_uri, verifier):
            self._drop(tenant_id, lambda c: c.connection_id == held.connection_id)
            return None
        issued = _issue(self._connections[(tenant_id, held.connection_id)], now)
        self._connections[(tenant_id, held.connection_id)] = issued.connection
        self._tokens[key] = replace(held, spent_at=now)
        self._tokens = {
            k: t
            for k, t in self._tokens.items()
            if t.connection_id != held.connection_id or t.expires_at > now
        }
        for raw, made in _pair(issued, client_sha256):
            self._tokens[(tenant_id, token_hash(raw))] = made
        return issued

    async def find(self, tenant_id, access, now):
        held = self._tokens.get((tenant_id, token_hash(access)))
        if held is None or held.kind != ACCESS or held.expires_at <= now:
            return None
        key = (tenant_id, held.connection_id)
        self._connections[key] = replace(self._connections[key], last_used_at=now)
        return self._connections[key]

    async def exists(self, tenant_id, connection_id, conn=None):
        return (tenant_id, connection_id) in self._connections

    async def of_person(self, tenant_id, user_id, now):
        found = [
            c
            for (tenant, _), c in self._connections.items()
            if tenant == tenant_id
            and c.user_id == user_id
            and c.expires_at > now
            and c.last_used_at is not None
        ]
        found.sort(key=lambda c: c.connection_id)
        return sorted(found, key=lambda c: c.created_at, reverse=True)

    async def end(self, tenant_id, user_id, connection_id, conn=None):
        held = self._connections.get((tenant_id, connection_id))
        if held is None or held.user_id != user_id:
            return False
        self._drop(tenant_id, lambda c: c.connection_id == connection_id)
        return True

    async def end_person(self, tenant_id, user_id, conn=None):
        self._drop(tenant_id, lambda c: c.user_id == user_id)
        self._calls.pop((tenant_id, user_id), None)

    async def delete_tenant(self, tenant_id, conn=None):
        self._drop(tenant_id, lambda c: True)
        self._calls = {k: v for k, v in self._calls.items() if k[0] != tenant_id}

    async def count_call(self, tenant_id, user_id, now):
        minute, calls = self._calls.get((tenant_id, user_id), (None, 0))
        calls = calls + 1 if minute == _minute(now) else 1
        self._calls[(tenant_id, user_id)] = (_minute(now), calls)
        return calls
