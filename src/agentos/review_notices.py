"""Slack messages about a version waiting for approval.

When a version is submitted each admin of the tenant except the submitter gets one direct
message with a link to its page, and the submitter gets one when another admin publishes or
rejects it. A message names the person and the agent, never the instructions.

The control plane calls this after the change has committed, and only the request that made
the change gets that far: a retry finds the version already moved and is refused, so nobody
is told twice. The sending runs in the background, a few people at a time, with one attempt and
a time limit per person, so a slow or failing Slack neither delays nor fails the change. A wait
Slack asks for (``Retry-After``) does not count against the person's limit; a second limit
bounds the whole notice. It lives in this process only: a console that is killed right after
the commit loses the message, and the version still shows as pending. The person who installs
the app is sent one message the same way, with a link to the welcome page. ``drain`` lets an orderly
stop finish what is being sent and drops what is left when its time is up.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Coroutine, Iterable
from urllib.parse import quote

from agentos.agent_store import AgentVersionRecord
from agentos.audience_watch import _is_user_id
from agentos.hidden_text import mark_hidden
from agentos.slack_client import SlackPoster, on_rate_limit_wait
from agentos.slack_format import escape_slack

log = logging.getLogger("agentos.review_notices")

DRAIN_SECONDS = 10.0
# Below DRAIN_SECONDS, so an orderly stop outlasts a person Slack never answers for.
PERSON_SECONDS = 8.0
# For everyone in one notice, the waits Slack asks for included.
NOTICE_SECONDS = 300.0
AT_ONCE = 5


def _agent_name(record: AgentVersionRecord) -> str:
    """The agent's name as code, on one line: Slack turns no address in code into a link, and
    a name cannot pass itself off as more of the message."""
    name = mark_hidden(" ".join(record.agent().name.split()))
    return f"`{escape_slack(name.replace('`', chr(39)))}`"


def _person(user_id: str) -> str:
    return f"<@{user_id}>" if _is_user_id(user_id) else escape_slack(user_id)


class ReviewNotices:
    """``admins_for`` gives a tenant's admins, configured and stored; ``role_of`` a person's
    role, None once they have none. Without ``slack_for``
    nothing is sent; without ``console_url`` (no console pages) a message has no link."""

    def __init__(
        self,
        slack_for: Callable[[str], Awaitable[SlackPoster]] | None,
        admins_for: Callable[[str], Awaitable[Iterable[str]]],
        role_of: Callable[[str, str], Awaitable[str | None]],
        console_url: str | None = None,
        person_seconds: float = PERSON_SECONDS,
    ):
        self._slack_for = slack_for
        self._admins_for = admins_for
        self._role_of = role_of
        self._console_url = console_url
        self._person_seconds = person_seconds
        self._sending: set[asyncio.Task] = set()

    def submitted(self, record: AgentVersionRecord, submitter: str) -> None:
        async def people() -> list[str]:
            return [a for a in await self._admins_for(record.tenant_id) if a != submitter]

        self._start(record, people, f"{_person(submitter)} asks you to approve {{agent}}.")

    def decided(self, record: AgentVersionRecord, admin: str, approved: bool) -> None:
        submitter = record.submitted_by
        if submitter is None or submitter == admin:
            return

        async def people() -> list[str]:
            # Someone removed since they submitted learns nothing more about the agent.
            return [submitter] if await self._role_of(record.tenant_id, submitter) else []

        text = (
            f"{_person(admin)} approved {{agent}}. It is published."
            if approved
            else f"{_person(admin)} did not approve {{agent}}. It is a draft again."
        )
        self._start(record, people, text)

    def installed(
        self,
        tenant_id: str,
        installer: str,
        slack: SlackPoster,
        offered: Callable[[], Awaitable[bool]],
    ) -> None:
        """Tell the person who installed the app where to begin, when setup by conversation is
        ``offered`` to them. ``slack`` is a client on the token that install brought: the
        tenant's stored one may not be readable yet."""
        if self._console_url is None:
            return
        url = f"{self._console_url}/ui/{quote(tenant_id, safe='')}/welcome"

        async def send() -> None:
            try:
                async with asyncio.timeout(self._person_seconds) as limit:
                    on_rate_limit_wait.set(lambda s: limit.reschedule(limit.when() + s))
                    if not await offered():
                        return
                    channel = await slack.open_dm(installer)
                    await slack.post_message(
                        channel, f"Slack is connected. <{url}|Set up your first agent>"
                    )
            except Exception as err:  # noqa: BLE001 - the install stands whatever happens here
                log.warning(
                    "welcome message not sent tenant_id=%s error_type=%s",
                    tenant_id,
                    type(err).__name__,
                )

        self._run(send())

    async def drain(self, seconds: float = DRAIN_SECONDS) -> None:
        """Wait for the messages being sent, at most ``seconds``, then stop sending."""
        if not self._sending:
            return
        _, left = await asyncio.wait(set(self._sending), timeout=seconds)
        for task in left:
            task.cancel()
        if left:
            log.warning("review notices cut short by the stop count=%d", len(left))

    def _start(
        self,
        record: AgentVersionRecord,
        people: Callable[[], Awaitable[list[str]]],
        text: str,
    ) -> None:
        if self._slack_for is None:
            return
        self._run(self._send(record, people, text))

    def _run(self, sending: Coroutine[None, None, None]) -> None:
        task = asyncio.create_task(sending, name="review-notice")
        # The loop keeps only a weak reference to a task.
        self._sending.add(task)
        task.add_done_callback(self._sending.discard)

    async def _send(self, record, people, text) -> None:
        try:
            recipients = [p for p in dict.fromkeys(await people()) if _is_user_id(p)]
            if not recipients:
                return
            message = text.replace("{agent}", _agent_name(record)) + self._link(record)
            slack = await self._slack_for(record.tenant_id)
        except Exception as err:  # noqa: BLE001 - the change stands whatever happens here
            self._failed(record, err)
            return
        slots = asyncio.Semaphore(AT_ONCE)

        async def tell(person: str) -> None:
            async with slots:
                try:
                    async with asyncio.timeout(self._person_seconds) as limit:
                        # This task's own context: nobody else's call sees it.
                        on_rate_limit_wait.set(lambda s: limit.reschedule(limit.when() + s))
                        await slack.post_message(await slack.open_dm(person), message)
                except Exception as err:  # noqa: BLE001 - the others are still told
                    self._failed(record, err)

        try:
            async with asyncio.timeout(NOTICE_SECONDS):
                await asyncio.gather(*(tell(person) for person in recipients))
        except TimeoutError as err:
            self._failed(record, err)

    def _link(self, record: AgentVersionRecord) -> str:
        if self._console_url is None:
            return ""
        path = (
            f"/ui/{quote(record.tenant_id, safe='')}/agents/{quote(record.agent_id, safe='')}"
            f"/versions/{record.version}"
        )
        return f" <{self._console_url}{path}|Open it in the console>"

    @staticmethod
    def _failed(record: AgentVersionRecord, err: Exception) -> None:
        log.warning(
            "review notice not sent tenant_id=%s agent_id=%s version=%d error_type=%s",
            record.tenant_id,
            record.agent_id,
            record.version,
            type(err).__name__,
        )
