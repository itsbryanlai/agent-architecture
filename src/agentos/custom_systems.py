"""Connecting a system a customer names, and keeping its sign-in fresh.

An admin gives the address. ``find`` asks what is there and where one signs in; ``leave`` prepares
the trip to that sign-in and ``arrive`` trades what came back, proves it on the system itself, and
only then is there anything to store. ``ControlPlane`` checks the role, commits the rows with
their audit event and is what the pages call.

``access_token`` is how a call gets its token. The stored sign-in names the address and the
sign-in server it was made for and is used for no other. A refresh token works once, so one
process at a time renews it, under a lease on the system's row and outside any transaction; the
renewal finishes when its caller is cancelled, and lands only over the sign-in it started from.

``check`` is the only way to a tool that can be called, and ``send`` the way to call it. ``check``
reads what the system offers now and hands out the tool only when that is, to the letter, what an
admin reviewed; otherwise the tool is paused and the admins are told. ``look`` is the same
comparison without a call to make.
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
import uuid
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any

from agentos import ids
from agentos.audit import AuditStore, InMemoryAuditStore
from agentos.config import ConfigError, Settings
from agentos.connector_health import ConnectorHealthChecker
from agentos.connectors import outside_sign_in as sign_in
from agentos.connectors.base import SignInLost, UnknownConnector
from agentos.connectors.mcp_client import (
    McpClient,
    McpSession,
    OutsideTool,
    PreparedCall,
    ToolAnswer,
    ToolList,
)
from agentos.connectors.outside_http import Address, Fault, OutsideError, OutsideHttp
from agentos.connectors.outside_sign_in import Client, SignInError, SignInServer, Tokens, Unusable
from agentos.credentials import TenantCredentials
from agentos.custom_connectors import (
    CustomConnector,
    CustomConnectorStore,
    CustomTool,
    free_name,
)
from agentos.custom_tools import compare, label_of, pause_notice
from agentos.models import AuditEvent
from agentos.unit_of_work import InMemoryUnitOfWork, UnitOfWork
from agentos.usage import utcnow

log = logging.getLogger("agentos.custom_systems")

LOOK_SECONDS = 10.0  # for each of: what the system speaks, its tools, where one signs in
SIGN_IN_SECONDS = 10.0  # for one request to the sign-in server
LEASE_SECONDS = 20.0  # longer than a renewal takes, so nobody starts a second one beside it
WAIT_SECONDS, WAITS = 0.5, 24  # for somebody else's renewal: a little longer than one takes
RENEW_BEFORE = timedelta(seconds=60)

IDENTITY = "system:custom-systems"

_NO_ANSWER = "{host} didn't answer. Try again in a few minutes."
_WORDS = {
    Fault.BAD_ADDRESS: (
        "That address can't be used. It must start with https:// and have no port number."
    ),
    Fault.NOT_PUBLIC: "{host} isn't on the public internet, so it can't be reached from here.",
    Fault.TOO_MANY_TOOLS: "{host} offers more tools than can be connected.",
    **dict.fromkeys(
        (
            Fault.UNREACHABLE,
            Fault.TIMEOUT,
            Fault.BROKEN,
            Fault.RATE_LIMITED,
            Fault.SERVER_ERROR,
            Fault.TOO_MANY_CALLS,
        ),
        _NO_ANSWER,
    ),
}
_NOT_USABLE = "{host} answered, but not in a way agents can use. Check the address."
_MOVED = "{host} has moved. If you know this address, connect it instead: {moved}"
_UNUSABLE = {
    Unusable.ONLY_A_KEY: "This system only accepts a key. That isn't supported.",
    Unusable.NOT_SUPPORTED: "The way {host} wants you to sign in isn't supported.",
}
_CODE_REFUSED = "{host} didn't accept the sign-in. Try again."
_TOKEN_REFUSED = "You signed in, but {host} still doesn't let agents in with that account."


def custom_systems_on(settings: Settings) -> bool:
    switch = (settings.custom_connectors or "").strip()
    if switch not in ("", "0", "1"):
        raise ConfigError(f"AGENTOS_CUSTOM_CONNECTORS must be 1 or unset; got {switch!r}")
    return switch == "1"


class SystemRefused(Exception):
    """A system can't be connected, or changed that way. The text is for the admin."""


class SystemGone(SystemRefused):
    def __init__(self) -> None:
        super().__init__("That system isn't connected any more.")


class SystemBusy(Exception):
    """There is no token to use just now; trying again can help."""

    def __init__(self) -> None:
        super().__init__("the sign-in to the system could not be renewed just now")


@dataclass(frozen=True)
class Found:
    """What is at an address. ``sign_in`` is None when it asks for none. ``title`` is what the
    system calls itself and ``tools`` what it offers, once it has let us in."""

    address: Address
    title: str
    sign_in: SignInServer | None
    tools: ToolList | None = field(default=None, repr=False)


@dataclass(frozen=True)
class Leaving:
    """An admin on the way to a system's sign-in, and what is needed when they come back."""

    found: Found
    server: SignInServer
    client: Client
    callback: str
    verifier: str = field(repr=False)

    def url(self, state: str) -> str:
        return sign_in.authorization_url(
            self.server, self.client, self.callback, state, self.verifier
        )

    def came_from(self, issuer: str | None) -> bool:
        """Whether the server this trip went to is the one that sent the browser back."""
        if issuer is None:
            return not self.server.names_itself
        return issuer == self.server.issuer


@dataclass(frozen=True)
class KeptSignIn:
    """A sign-in as stored, bound to the address and the server it is for."""

    address: str = field(repr=False)
    issuer: str
    resource: str = field(repr=False)
    client: Client
    access: str = field(repr=False)
    refresh: str | None = field(repr=False)
    expires_at: datetime | None

    def write(self) -> str:
        expires_at = None if self.expires_at is None else self.expires_at.isoformat()
        return json.dumps({**asdict(self), "expires_at": expires_at})

    @classmethod
    def read(cls, text: str) -> KeptSignIn:
        kept = json.loads(text)
        kept["client"] = Client(**kept["client"])
        if kept["expires_at"] is not None:
            kept["expires_at"] = datetime.fromisoformat(kept["expires_at"])
        return cls(**kept)

    def renewed(self, tokens: Tokens, now: datetime) -> KeptSignIn:
        return replace(
            self,
            access=tokens.access,
            refresh=tokens.refresh or self.refresh,
            expires_at=_expiry(tokens, now),
        )

    def is_for(self, system: CustomConnector) -> bool:
        ours = (self.address, self.issuer, self.client.client_id)
        return ours == (system.address, system.issuer, system.client_id)

    def is_fresh(self, now: datetime) -> bool:
        if self.expires_at is None:
            return True
        return now < self.expires_at - (RENEW_BEFORE if self.refresh else timedelta(0))


def _expiry(tokens: Tokens, now: datetime) -> datetime | None:
    return None if tokens.lifetime is None else now + timedelta(seconds=tokens.lifetime)


@dataclass(frozen=True)
class Arrived:
    """A system that let us in. ``kept`` is None for one without a sign-in."""

    found: Found
    revoke_at: Address | None = None
    kept: KeptSignIn | None = None


@dataclass(frozen=True)
class Saved:
    """A system as stored, and which of its tools that paused."""

    system: CustomConnector
    paused: list[CustomTool]


class ToolStopped(Exception):
    """The tool may not be called now. The text is for the model and the person who asked.
    ``paused``: until an admin has looked at it, rather than turned off."""

    def __init__(self, text: str, paused: bool = False):
        super().__init__(text)
        self.paused = paused


@dataclass(frozen=True)
class Checked:
    """A tool that was, a moment ago, exactly what an admin reviewed; and the session to call it
    in. Made by ``CustomSystems.check`` alone, for one call."""

    system: CustomConnector
    tool: CustomTool
    live: OutsideTool
    session: McpSession
    sign_in: str = field(repr=False)  # as stored when the check passed; empty for none


@dataclass(frozen=True)
class Ended:
    """A sign-in no longer stored, still to be ended at its server."""

    revoke_at: Address | None
    kept: KeptSignIn


class CustomSystems:
    def __init__(
        self,
        store: CustomConnectorStore,
        credentials: TenantCredentials,
        http: OutsideHttp | None = None,
        health: ConnectorHealthChecker | None = None,
        audit: AuditStore | None = None,
        uow: UnitOfWork | None = None,
        clock: Callable[[], datetime] = utcnow,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self.store = store
        self._credentials = credentials
        self._http = http or OutsideHttp()
        self._client = McpClient(self._http)
        self._health = health
        self._audit = audit or InMemoryAuditStore()
        self._uow = uow or InMemoryUnitOfWork(store, self._audit)
        self._clock = clock
        self._sleep = sleep
        self._renewals: set[asyncio.Task[str]] = set()

    # --- connecting ---------------------------------------------------------------------

    async def find(self, tenant_id: str, text: str) -> Found:
        try:
            address = Address.parse(text.strip())
        except OutsideError as err:
            raise SystemRefused(_WORDS[err.fault]) from None
        try:
            session, tools = await self._ask(tenant_id, address, None)
        except OutsideError as err:
            if err.fault is not Fault.UNAUTHORIZED:
                raise self._refused(tenant_id, address.host, err) from None
            challenge = err.challenge
        else:
            # Some show anybody their tools and ask for a sign-in only when one is used.
            try:
                server = await sign_in.find_sign_in(
                    self._http, address, None, until=_from_now(LOOK_SECONDS)
                )
            except (OutsideError, SignInError) as err:
                describes_none = isinstance(err, SignInError) and err.reason is Unusable.ONLY_A_KEY
                if not describes_none:
                    raise self._refused(tenant_id, address.host, err) from None
                return Found(address, session.server_title, None, tools)
            return Found(address, "", server)
        try:
            server = await sign_in.find_sign_in(
                self._http, address, challenge, until=_from_now(LOOK_SECONDS)
            )
        except (OutsideError, SignInError) as err:
            raise self._refused(tenant_id, address.host, err) from None
        return Found(address, "", server)

    async def leave(self, tenant_id: str, found: Found, callback: str, document: str) -> Leaving:
        """``document`` is where the console describes itself. A sign-in server can only read
        it from a public address, so a console on this computer registers instead."""
        server = found.sign_in
        if server is None:
            raise SystemRefused("This system asks for no sign-in. Connect it again.")
        try:
            if server.takes_document and document.startswith("https://"):
                client = Client(document)
            else:
                client = await sign_in.register(
                    self._http, server, callback, until=_from_now(SIGN_IN_SECONDS)
                )
        except (OutsideError, SignInError) as err:
            raise self._refused(tenant_id, server.token.host, err) from None
        return Leaving(found, server, client, callback, secrets.token_urlsafe(48))

    async def arrive(self, tenant_id: str, trip: Leaving, code: str) -> Arrived:
        """Trade ``code`` and use what it gave on the system. Stores nothing."""
        server, address = trip.server, trip.found.address
        try:
            tokens = await sign_in.exchange(
                self._http,
                server,
                trip.client,
                trip.callback,
                code,
                trip.verifier,
                until=_from_now(SIGN_IN_SECONDS),
            )
        except OutsideError as err:
            words = _CODE_REFUSED if err.fault is Fault.REFUSED else None
            raise self._refused(tenant_id, server.token.host, err, words) from None
        kept = KeptSignIn(
            address=address.url,
            issuer=server.issuer,
            resource=server.resource,
            client=trip.client,
            access=tokens.access,
            refresh=tokens.refresh,
            expires_at=_expiry(tokens, self._clock()),
        )
        arrived = Arrived(trip.found, server.revoke, kept)
        try:
            session, tools = await self._ask(tenant_id, address, tokens.access)
        except OutsideError as err:
            await self.end(tenant_id, arrived)
            words = _TOKEN_REFUSED if err.fault in (Fault.UNAUTHORIZED, Fault.REFUSED) else None
            raise self._refused(tenant_id, address.host, err, words) from None
        found = replace(trip.found, title=session.server_title, tools=tools)
        return replace(arrived, found=found)

    async def save(self, tenant_id: str, actor: str, arrived: Arrived, conn: Any) -> Saved:
        """Store the system and its tools on the unit of work's connection. One at the same
        address is the same system: it keeps its name and what was decided about its tools.
        ``tell`` about the ones it paused, after the commit."""
        found, kept = arrived.found, arrived.kept
        server = found.sign_in
        others = await self.store.all(tenant_id, conn=conn)
        old = next((other for other in others if other.address == found.address.url), None)
        system = CustomConnector(
            tenant_id=tenant_id,
            connector=old.connector if old else ids.custom_connector(uuid.uuid4().hex),
            name=old.name if old else free_name(found.title, found.address.host, others),
            address=found.address.url,
            issuer=server.issuer if server else None,
            token_endpoint=server.token.url if server else None,
            revocation_endpoint=server.revoke.url if server and server.revoke else None,
            client_id=kept.client.client_id if kept else None,
            connected_by=actor,
            connected_at=self._clock(),
        )
        await self.store.save(system, conn=conn)
        kind = ids.connector_credential_kind(system.connector)
        if kept is None:
            await self._credentials.delete(tenant_id, kind, conn=conn)
        else:
            await self._credentials.store_with_current_key(tenant_id, kind, kept.write(), conn=conn)
        paused = [] if found.tools is None else await self._follow(system, found.tools, conn)
        return Saved(system, paused)

    async def _ask(
        self, tenant_id: str, address: Address, token: str | None
    ) -> tuple[McpSession, ToolList]:
        """A session with the system, and its tools. Some answer anybody's first question and
        ask for a sign-in only when it comes to the tools."""
        session = await self._client.open(tenant_id, address, token, deadline=LOOK_SECONDS)
        return session, await session.list_tools(deadline=LOOK_SECONDS)

    def _refused(
        self,
        tenant_id: str,
        host: str,
        err: OutsideError | SignInError,
        words: str | None = None,
    ) -> SystemRefused:
        log.info("tenant=%s: %s can't be connected: %s", tenant_id, host, err)
        moved = ""
        if isinstance(err, SignInError):
            words = words or _UNUSABLE[err.reason]
        elif err.moved_to is not None:
            words, moved = _MOVED, err.moved_to.url
        return SystemRefused(
            (words or _WORDS.get(err.fault, _NOT_USABLE)).format(host=host, moved=moved)
        )

    # --- the tools ----------------------------------------------------------------------

    async def check(self, tenant_id: str, connector: str, action: str) -> Checked:
        """The tool ``action`` to call now, once: its live definition is the reviewed one.

        ``ToolStopped`` when it isn't on, or isn't what an admin allowed: it is paused then.
        Otherwise what ``access_token`` raises, and ``OutsideError`` when the system didn't
        answer, which pauses nothing.
        """
        system, session, live, sign_in = await self._live(tenant_id, connector)
        rows = await self._keep_up(system, live)
        tool = next((row for row in rows if row.action == action), None)
        if tool is None or not tool.is_on:
            raise ToolStopped("That action is no longer available.")
        if tool.paused is not None:
            raise ToolStopped(
                f"{label_of(tool.reviewed)} ({system.name}) is paused until an admin has looked "
                "at it.",
                paused=True,
            )
        same = next(one for one in live.tools if one.name == tool.reviewed.name)
        return Checked(system, tool, same, session, sign_in)

    async def send(self, checked: Checked, call: PreparedCall, *, deadline: float) -> ToolAnswer:
        """Send ``call``, prepared in the checked session, once. A sign-in turned down only now
        is lost as it is in ``check``: ``SignInLost`` or ``SystemBusy``. Everything else that
        goes wrong is ``OutsideError``, whose ``sent`` says what is known."""
        try:
            return await checked.session.send(call, deadline=deadline)
        except OutsideError as err:
            if err.fault is not Fault.UNAUTHORIZED:
                raise
        system = checked.system
        raise await self._lost(system.tenant_id, system.connector, checked.sign_in)

    async def look(self, tenant_id: str, connector: str) -> None:
        """Compare what the system offers now with what is stored. Raises as ``check`` does."""
        system, _, live, _ = await self._live(tenant_id, connector)
        await self._keep_up(system, live)

    async def look_for_admin(self, tenant_id: str, connector: str) -> None:
        """``look``, for an admin who waits for it: what goes wrong is ``SystemRefused``."""
        system = await self.store.get(tenant_id, connector)
        if system is None:
            raise SystemGone
        try:
            await self.look(tenant_id, connector)
        except UnknownConnector:
            raise SystemGone from None
        except SignInLost:
            raise SystemRefused(
                f"{system.host} no longer accepts this connection. Sign in again."
            ) from None
        except SystemBusy:
            raise SystemRefused(_NO_ANSWER.format(host=system.host)) from None
        except OutsideError as err:
            raise self._refused(tenant_id, system.host, err) from None

    async def _live(
        self, tenant_id: str, connector: str
    ) -> tuple[CustomConnector, McpSession, ToolList, str]:
        """What the system offers now, and the stored sign-in it was asked with. A token it
        refuses is renewed once, before its time."""
        refused = None
        while True:
            token = await self.access_token(tenant_id, connector, refused)
            system, text, _ = await self._held(tenant_id, connector)
            try:
                session, live = await self._ask(tenant_id, Address.parse(system.address), token)
            except OutsideError as err:
                if err.fault is not Fault.UNAUTHORIZED:
                    raise
                if token is None or refused is not None:
                    raise await self._lost(tenant_id, connector, text) from None
                refused = token
                continue
            if self._health is not None:
                await self._health.mark_healthy(tenant_id, connector)
            return system, session, live, text

    async def _keep_up(self, system: CustomConnector, live: ToolList) -> list[CustomTool]:
        """The system's tools as stored, once they say what it offers now."""
        tenant_id, connector = system.tenant_id, system.connector
        rows = await self.store.tools(tenant_id, connector)
        if not compare(tenant_id, connector, rows, live, self._clock()):
            return rows
        async with self._uow.begin(tenant_id) as conn:
            if await self.store.get(tenant_id, connector, conn=conn) is None:
                raise UnknownConnector("the system is no longer connected")
            paused = await self._follow(system, live, conn)
            rows = await self.store.tools(tenant_id, connector, conn=conn)
        await self.tell(system, paused)
        return rows

    async def _follow(self, system: CustomConnector, live: ToolList, conn: Any) -> list[CustomTool]:
        """Store what changed, on the unit of work's connection. Returns what that paused."""
        tenant_id, connector, now = system.tenant_id, system.connector, self._clock()
        rows = await self.store.tools(tenant_id, connector, conn=conn)
        paused = []
        for change in compare(tenant_id, connector, rows, live, now):
            if change.after is None:
                assert change.before is not None
                await self.store.delete_tool(change.before, conn=conn)
                continue
            await self.store.save_tool(change.after, conn=conn)
            if change.pauses:
                paused.append(change.after)
                await self._audit.record(_pause_event(system, change.after, now), conn=conn)
        return paused

    async def tell(self, system: CustomConnector, paused: list[CustomTool]) -> None:
        """Tell the admins about tools that were just paused, once."""
        if not paused:
            return
        log.warning(
            "tenant=%s: %s changed, %d tools paused",
            system.tenant_id,
            system.connector,
            len(paused),
        )
        if self._health is not None:
            assert paused[0].paused is not None
            await self._health.tell_admins(
                system.tenant_id,
                system.connector,
                "tools_paused",
                paused[0].paused.since,
                pause_notice(system, paused),
            )

    # --- the token of a call ------------------------------------------------------------

    async def access_token(
        self, tenant_id: str, connector: str, refused: str | None = None
    ) -> str | None:
        """The token to call the system with, or None when it asks for no sign-in. Never
        ``refused``, one the system turned down although its time isn't up.

        ``SignInLost`` when only an admin's new sign-in helps, ``SystemBusy`` when trying again
        can, ``UnknownConnector`` when the system is no longer connected.
        """
        for _ in range(WAITS):
            system, _, kept = await self._held(tenant_id, connector)
            if system.issuer is None:
                return None
            if kept is not None and kept.is_fresh(self._clock()) and kept.access != refused:
                return kept.access
            holder = uuid.uuid4().hex
            if await self.store.take_lease(tenant_id, connector, holder, LEASE_SECONDS):
                renewal = asyncio.create_task(self._renew(tenant_id, connector, holder, refused))
                self._renewals.add(renewal)
                renewal.add_done_callback(self._renewals.discard)
                return await asyncio.shield(renewal)
            await self._sleep(WAIT_SECONDS)
        raise SystemBusy

    async def _held(
        self, tenant_id: str, connector: str
    ) -> tuple[CustomConnector, str, KeptSignIn | None]:
        """The system, and its sign-in as stored and as read when it has one for this system.
        The two are read one after the other, so what doesn't fit is read again."""
        for _ in range(2):
            system = await self.store.get(tenant_id, connector)
            if system is None:
                raise UnknownConnector("the system is no longer connected")
            text = await self._credentials.system_sign_in(tenant_id, connector) or ""
            kept = KeptSignIn.read(text) if text else None
            if kept is not None and kept.is_for(system):
                return system, text, kept
        return system, text, None

    async def _renew(self, tenant_id: str, connector: str, holder: str, refused: str | None) -> str:
        try:
            system, text, kept = await self._held(tenant_id, connector)
            if kept is not None and kept.is_fresh(self._clock()) and kept.access != refused:
                return kept.access  # whoever held the lease before us renewed it
            if kept is None or kept.refresh is None:
                raise await self._lost(tenant_id, connector, text)
            assert system.token_endpoint is not None
            try:
                tokens = await sign_in.refresh(
                    self._http,
                    Address.parse(system.token_endpoint),
                    kept.client,
                    kept.refresh,
                    kept.resource,
                    until=_from_now(SIGN_IN_SECONDS),
                )
            except OutsideError as err:
                log.info("tenant=%s: %s not renewed: %s", tenant_id, connector, err)
                if err.fault is Fault.REFUSED:
                    raise await self._lost(tenant_id, connector, text) from None
                raise SystemBusy from None
            new = kept.renewed(tokens, self._clock())
            kind = ids.connector_credential_kind(connector)
            if not await self._credentials.replace_if_current(tenant_id, kind, text, new.write()):
                # Disconnected meanwhile, the new sign-in has to end as well. Connected again,
                # there is a newer one, which ending this one could end too.
                if await self._credentials.system_sign_in(tenant_id, connector) is None:
                    await self.end(tenant_id, Ended(_revoke_at(system), new))
                raise SystemBusy
            # After a refusal, only an answer from the system says that it works again.
            if self._health is not None and refused is None:
                await self._health.mark_healthy(tenant_id, connector)
            return new.access
        finally:
            await self.store.drop_lease(tenant_id, connector, holder)

    async def _lost(self, tenant_id: str, connector: str, used: str) -> Exception:
        """What to raise when the sign-in ``used`` is worth nothing. A newer one may be."""
        if (await self._credentials.system_sign_in(tenant_id, connector) or "") != used:
            return SystemBusy()
        lost = SignInLost("the system no longer accepts its sign-in")
        if self._health is not None:
            await self._health.note_error(tenant_id, connector, lost)
        return lost

    # --- disconnecting ------------------------------------------------------------------

    async def remove(self, system: CustomConnector, conn: Any) -> Ended | None:
        """Delete the system, its tools and its sign-in on the unit of work's connection. What
        comes back is for ``end``, after the commit; None when there is nothing to end."""
        tenant_id, connector = system.tenant_id, system.connector
        kind = ids.connector_credential_kind(connector)
        text = await self._credentials.take(tenant_id, kind, conn=conn)
        await self.store.delete(tenant_id, connector, conn=conn)
        return None if text is None else Ended(_revoke_at(system), KeptSignIn.read(text))

    async def end(self, tenant_id: str, ended: Ended | Arrived) -> None:
        """End a sign-in at its server, when it can. Best effort: we have forgotten it anyway."""
        kept = ended.kept
        if ended.revoke_at is None or kept is None:
            return
        tokens = Tokens(kept.access, kept.refresh, None)
        try:
            await sign_in.revoke(
                self._http,
                ended.revoke_at,
                kept.client,
                tokens,
                until=_from_now(SIGN_IN_SECONDS),
            )
        except OutsideError as err:
            log.warning(
                "tenant=%s: a sign-in was not ended at %s: %s",
                tenant_id,
                ended.revoke_at.host,
                err,
            )

    async def end_all(self, tenant_id: str, ended: Iterable[Ended]) -> None:
        """``end`` for each at once, so many slow servers take no longer than one."""
        await asyncio.gather(*(self.end(tenant_id, one) for one in ended))


def _pause_event(system: CustomConnector, tool: CustomTool, now: datetime) -> AuditEvent:
    tenant_id = system.tenant_id
    return AuditEvent(
        tenant_id=tenant_id,
        event_key=ids.audit_tool_paused_key(tenant_id, tool.action, now.isoformat()),
        kind="connector",
        agent_id=None,
        agent_version=None,
        requester_user_id=IDENTITY,
        identity=IDENTITY,
        tool="system_tool_paused",
        target=f"{system.connector} {system.host} {tool.action}",
        input_sha256=tool.sha256,
    )


def _revoke_at(system: CustomConnector) -> Address | None:
    url = system.revocation_endpoint
    return None if url is None else Address.parse(url)


def _from_now(seconds: float) -> float:
    return asyncio.get_running_loop().time() + seconds
