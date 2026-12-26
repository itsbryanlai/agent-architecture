"""Alerts over fakes: one fault that a test opens and closes, a Slack channel, and a clock."""

from datetime import UTC, datetime, timedelta

from agentos.alerts import CONNECTOR_FAULT, AlertPoster, Alerts, Found, InMemoryAlertStore
from agentos.config import AlertChannel
from agentos.slack_client import FakeSlack

HOME = AlertChannel("t-ours", "C0ALERTS")
START = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
FAULT = Found("drive", {"connector": "drive", "tenants": "1"})
OTHER_FAULT = Found("notion", {"connector": "notion", "tenants": "1"})


class Clock:
    def __init__(self, now: datetime = START):
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def go(self, **ahead) -> None:
        self.now += timedelta(**ahead)


class AlertWorld:
    def __init__(self, store=None, home: AlertChannel = HOME):
        self.home = home
        self.clock = Clock()
        self.store = store or InMemoryAlertStore()
        self.slack = FakeSlack(channels={home.channel: "alerts"})
        self.alerts = Alerts(self.store, home, self.clock)
        self.poster = self.new_poster()

    def new_poster(self) -> AlertPoster:
        return AlertPoster(self.store, self.home, self.slack_for, self.clock)

    async def slack_for(self, tenant_id: str) -> FakeSlack:
        return {self.home.tenant_id: self.slack}[tenant_id]

    async def open(self, *faults: Found) -> None:
        for _ in range(2):
            await self.alerts.report(CONNECTOR_FAULT, list(faults or [FAULT]))

    async def close(self) -> None:
        await self.alerts.report(CONNECTOR_FAULT, [])

    async def rows(self) -> list[tuple[str, bool, str]]:
        """Each row: what is at fault, whether it is, and what was said."""
        return [(r.key, r.is_open, r.said) for r in await self.store.list(self.home.tenant_id)]

    def posts(self) -> list[tuple[str, str | None]]:
        """Each post: the channel, and the thread it is in."""
        return [(post["channel"], post["thread_ts"]) for post in self.slack.messages]
