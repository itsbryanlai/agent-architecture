"""Slack messages about a version waiting for approval.

When a version is submitted each admin of the tenant except the submitter gets one direct
message with a link to its page, and the submitter gets one when another admin publishes or
rejects it. A message names the person and the agent, never the instructions.

The control plane calls this after the change has committed, and only the request that made
the change gets that far: a retry finds the version already moved and is refused, so nobody
is told twice. The sending runs in the background, one attempt per person, so a slow or
failing Slack neither delays nor fails the change. It lives in this process only: a console
that is killed right after the commit loses the message, and the version still shows as
pending. ``drain`` lets an orderly stop finish what is being sent.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterable
from urllib.parse import quote

from agentos.agent_store import AgentVersionRecord
from agentos.audience_watch import _is_user_id
from agentos.slack_client import SlackPoster
from agentos.slack_format import escape_slack

log = logging.getLogger("agentos.review_notices")

DRAIN_SECONDS = 10.0


def _person(user_id: str) -> str:
    return f"<@{user_id}>" if _is_user_id(user_id) else escape_slack(user_id)


class ReviewNotices:
    """``admins_for`` gives a tenant's admins, configured and stored. Without ``slack_for``
    nothing is sent; without ``console_url`` (no console pages) a message has no link."""

    def __init__(
        self,
        slack_for: Callable[[str], Awaitable[SlackPoster]] | None,
        admins_for: Callable[[str], Awaitable[Iterable[str]]],
        console_url: str | None = None,
    ):
        self._slack_for = slack_for
        self._admins_for = admins_for
        self._console_url = console_url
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
            return [submitter]

        text = (
            f"{_person(admin)} approved {{agent}}. It is published."
            if approved
            else f"{_person(admin)} did not approve {{agent}}. It is a draft again."
        )
        self._start(record, people, text)

    async def drain(self, seconds: float = DRAIN_SECONDS) -> None:
        """Wait for the messages being sent, at most ``seconds``."""
        if self._sending:
            await asyncio.wait(set(self._sending), timeout=seconds)

    def _start(
        self,
        record: AgentVersionRecord,
        people: Callable[[], Awaitable[list[str]]],
        text: str,
    ) -> None:
        if self._slack_for is None:
            return
        task = asyncio.create_task(self._send(record, people, text), name="review-notice")
        # The loop keeps only a weak reference to a task.
        self._sending.add(task)
        task.add_done_callback(self._sending.discard)

    async def _send(self, record, people, text) -> None:
        try:
            recipients = [p for p in dict.fromkeys(await people()) if _is_user_id(p)]
            if not recipients:
                return
            # One line, so a name cannot pass itself off as more of the message.
            name = " ".join(record.agent().name.split())
            message = text.replace("{agent}", escape_slack(name)) + self._link(record)
            slack = await self._slack_for(record.tenant_id)
        except Exception as err:  # noqa: BLE001 - the change stands whatever happens here
            self._failed(record, err)
            return
        for person in recipients:
            try:
                await slack.post_message(await slack.open_dm(person), message)
            except Exception as err:  # noqa: BLE001 - the others are still told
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
