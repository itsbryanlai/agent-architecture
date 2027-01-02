"""Slack people and channels by name, for showing on the console's pages.

Display only: nothing here decides what anyone may do. A name is read from the tenant's
stored directory (``slack_directory``); Slack is asked only for what is missing there. A
lookup never raises, and what has no answer within the page's time limit stays an ID. A
name is personal data: it is cached in this process and never logged.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Awaitable, Callable, Coroutine, Iterable
from datetime import datetime, timedelta
from typing import Any, TypeVar

from agentos.config import is_user_group
from agentos.slack_client import SlackPoster
from agentos.slack_directory import InMemorySlackDirectoryStore, SlackDirectoryStore

log = logging.getLogger("agentos.slack_names")

T = TypeVar("T")

# Anything else (an import, an operator, ``user:<id>``) is never sent to Slack.
USER_ID = re.compile(r"[UW][A-Z0-9_]+")
CHANNEL_ID = re.compile(r"[CG][A-Z0-9_]+")
LOOKUP_SECONDS = 2.0
CACHED_FOR = timedelta(minutes=10)
CACHE_SIZE = 5000
AT_ONCE = 4


class SlackNames:
    """The process's name lookup: a small expiring cache of user names, per tenant."""

    def __init__(
        self,
        slack_for: Callable[[str], Awaitable[SlackPoster]] | None,
        clock: Callable[[], datetime],
        seconds: float = LOOKUP_SECONDS,
        directory: SlackDirectoryStore | None = None,
    ):
        self.slack_for = slack_for
        self.directory = InMemorySlackDirectoryStore() if directory is None else directory
        self.seconds = seconds
        self._clock = clock
        # (tenant ID, user ID) to (name, when it stops being good), oldest first.
        self._users: dict[tuple[str, str], tuple[str, datetime]] = {}

    def page(self, tenant_id: str) -> PageNames:
        return PageNames(self, tenant_id)

    def cached(self, tenant_id: str, user_id: str) -> str | None:
        entry = self._users.get((tenant_id, user_id))
        if entry is None or self._clock() >= entry[1]:
            return None
        return entry[0]

    def remember(self, tenant_id: str, user_id: str, name: str) -> None:
        self._users.pop((tenant_id, user_id), None)
        self._users[(tenant_id, user_id)] = (name, self._clock() + CACHED_FOR)
        if len(self._users) > CACHE_SIZE:
            del self._users[next(iter(self._users))]


class PageNames:
    """The names one page shows, and the reader's time zone. ``users``, ``channels`` and ``groups`` (user groups) map an
    ID to its name and hold only those that have one. All of a page's lookups share one time
    limit."""

    def __init__(self, names: SlackNames, tenant_id: str):
        self.users: dict[str, str] = {}
        self.channels: dict[str, str] = {}
        self.groups: dict[str, str] = {}
        self._names = names
        self._tenant_id = tenant_id
        self._seconds_left = names.seconds

    def recall(self, user_ids: Iterable[str | None]) -> None:
        """Take the names already cached; Slack is not asked."""
        for user_id in user_ids:
            if user_id and (name := self._names.cached(self._tenant_id, user_id)):
                self.users[user_id] = name

    def approver(self, slack_id: str) -> str:
        """Who a person or a user group that must approve is, as a sentence names them."""
        if is_user_group(slack_id):
            return f"anyone in {self.groups.get(slack_id, slack_id)}"
        return self.users.get(slack_id, slack_id)

    def said(self, text: str, slack_ids: Iterable[str]) -> str:
        """``text`` with these IDs of people, user groups and channels replaced by names."""
        named = {
            i: f"#{self.channels[i]}" if i in self.channels else self.approver(i) for i in slack_ids
        }
        return re.sub(r"\w+", lambda word: named.get(word[0], word[0]), text)

    async def resolve(
        self,
        users: Iterable[str | None] = (),
        channels: Iterable[str | None] = (),
        groups: Iterable[str | None] = (),
    ) -> None:
        """Look up the names of these IDs; one that cannot be named is left out."""
        users = {u for u in users if u and USER_ID.fullmatch(u)}
        self.recall(users)
        users -= self.users.keys()
        channels = {c for c in channels if c and CHANNEL_ID.fullmatch(c)} - self.channels.keys()
        groups = {g for g in groups if g and is_user_group(g)} - self.groups.keys()
        if not (users or channels or groups):
            return
        await self._in_time(self._look_up(users, channels, groups))

    async def time_zone(self, user_id: str) -> str:
        """The time zone this person has in Slack, or "" when Slack can't say within the page's
        time limit."""
        if self._names.slack_for is None:
            return ""

        async def ask() -> str:
            slack = await self._names.slack_for(self._tenant_id)
            return (await slack.user_info(user_id)).time_zone

        return await self._in_time(ask()) or ""

    async def _in_time(self, lookup: Coroutine[Any, Any, T]) -> T | None:
        """What the lookup finds, or None when it fails or the page's time is up."""
        loop = asyncio.get_running_loop()
        started = loop.time()
        try:
            return await asyncio.wait_for(lookup, self._seconds_left)
        except Exception as err:  # noqa: BLE001 - a page shows IDs rather than fail
            self._failed(err)
            return None
        finally:
            self._seconds_left = max(0.0, self._seconds_left - (loop.time() - started))

    async def _look_up(self, users: set[str], channels: set[str], groups: set[str]) -> None:
        try:
            await self._read(users | channels | groups)
        except Exception as err:  # noqa: BLE001 - Slack is asked instead
            self._failed(err)
        users = users - self.users.keys()
        channels = channels - self.channels.keys()
        if self._names.slack_for is not None and (users or channels):
            await self._ask(users, channels)

    async def _read(self, slack_ids: set[str]) -> None:
        """Take the names the stored directory has. A private channel is not named from it:
        the directory may be a day old, and Slack's own list stops naming the channel as soon
        as the app is no longer in it."""
        for slack_id, entry in (
            await self._names.directory.named(self._tenant_id, slack_ids)
        ).items():
            if USER_ID.fullmatch(slack_id):
                self.users[slack_id] = entry.name
                self._names.remember(self._tenant_id, slack_id, entry.name)
            elif is_user_group(slack_id):
                self.groups[slack_id] = entry.name
            elif not entry.is_private:
                self.channels[slack_id] = entry.name

    async def _ask(self, users: set[str], channels: set[str]) -> None:
        slack = await self._names.slack_for(self._tenant_id)
        gate = asyncio.Semaphore(AT_ONCE)

        async def user(user_id: str) -> None:
            async with gate:
                try:
                    name = (await slack.user_info(user_id)).display_name
                except Exception as err:  # noqa: BLE001 - this one stays an ID
                    self._failed(err)
                    return
            if name:
                self.users[user_id] = name
                self._names.remember(self._tenant_id, user_id, name)

        async def listed() -> None:
            try:
                found = await slack.list_channels()
            except Exception as err:  # noqa: BLE001 - channels stay IDs
                self._failed(err)
                return
            self.channels.update({c.id: c.name for c in found if c.id in channels and c.name})

        lookups = [user(user_id) for user_id in users]
        if channels:
            lookups.append(listed())
        await asyncio.gather(*lookups)

    def _failed(self, err: Exception) -> None:
        log.warning(
            "console name lookup failed tenant_id=%s: %s", self._tenant_id, type(err).__name__
        )
