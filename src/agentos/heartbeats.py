"""Heartbeats of an activity whose steps can each take longer than its heartbeat timeout."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from temporalio import activity

HEARTBEAT_SECONDS = 10.0


@asynccontextmanager
async def heartbeats() -> AsyncIterator[None]:
    """Tell Temporal the worker is alive until the block ends. The activity's own timeout is
    what ends one that hangs."""

    async def beat() -> None:
        while True:
            activity.heartbeat()
            await asyncio.sleep(HEARTBEAT_SECONDS)

    beating = asyncio.create_task(beat()) if activity.in_activity() else None
    try:
        yield
    finally:
        if beating is not None:
            beating.cancel()
