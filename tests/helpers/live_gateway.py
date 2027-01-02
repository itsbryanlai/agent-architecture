"""The gateway app driven over HTTP against a harness: signed messages, clicks and form saves."""

import json
import secrets
from urllib.parse import urlencode

import httpx
from slack_sdk.signature import SignatureVerifier

from agentos.config import Settings, TenantsConfig
from agentos.gateway.app import APPROVAL_ACTIONS, EDIT_ACTION, create_app
from agentos.gateway.relay import InboundRelay
from agentos.models import LLMResponse, ToolCall
from agentos.stores import InMemoryTaskLinkStore
from tests.conftest import ALICE, TEAM
from tests.helpers.gateway import im_event, signed_headers

THREAD = "1700000000.000100"


class Gateway:
    """The gateway app on the harness's Temporal client, its content store and its Slack fake."""

    def __init__(self, h, temporal=None):
        self.h = h
        self.secret = secrets.token_hex(8)
        self.app = create_app(
            Settings(),
            TenantsConfig.of(h.agents),
            temporal or h.client,
            InMemoryTaskLinkStore(),
            SignatureVerifier(self.secret),
            slack_for=self._slack_for,
            agents=h.agent_store,
            content=h.acts.content,
            clock=lambda: h.acts.clock(),
        )
        self.relay = InboundRelay(h.acts.content, self.app.state.deps.tenants, h.client)
        self.http = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app), base_url="http://gateway"
        )

    async def _slack_for(self, tenant):
        return self.h.slack

    async def post(self, path: str, body: bytes, content_type: str) -> httpx.Response:
        return await self.http.post(
            path, content=body, headers=signed_headers(self.secret, body, content_type)
        )

    async def say(self, text: str, event_id: str = "Ev1") -> httpx.Response:
        payload = im_event(text=text, channel="D1", ts=THREAD)
        payload["event_id"] = event_id
        body = json.dumps(payload).encode()
        resp = await self.post("/slack/events", body, "application/json")
        await self.relay.deliver_once()
        return resp

    async def interact(self, payload: dict) -> httpx.Response:
        body = urlencode({"payload": json.dumps({"team": {"id": TEAM}, **payload})}).encode()
        return await self.post("/slack/interactivity", body, "application/x-www-form-urlencoded")

    async def click(
        self, action_id: str, value: dict, user: str = ALICE, **extra
    ) -> httpx.Response:
        return await self.interact(
            {
                "type": "block_actions",
                "user": {"id": user},
                "trigger_id": "trig",
                "actions": [{"action_id": action_id, "value": json.dumps(value)}],
                **extra,
            }
        )

    async def save_edit(self, fields: dict, user: str = ALICE) -> httpx.Response:
        view = self.h.slack.views()[-1]["view"]
        values = {name: {"value": {"value": text}} for name, text in fields.items()}
        return await self.interact(
            {
                "type": "view_submission",
                "user": {"id": user},
                "view": {
                    "callback_id": view["callback_id"],
                    "private_metadata": view["private_metadata"],
                    "state": {"values": values},
                },
            }
        )


def card_value(h, which: int = -1) -> dict:
    """The task ID and nonce on the newest approval card (or an update that redrew it).

    An answer's feedback buttons are actions too, so only a message with task buttons counts.
    """
    shown = [p["blocks"] for p in h.slack.posts() if p["blocks"]] + [
        u["blocks"] for u in h.slack.updates() if u["blocks"]
    ]
    task_actions = set(APPROVAL_ACTIONS) | {EDIT_ACTION}
    cards = [
        blocks
        for blocks in shown
        if any(
            b["type"] == "actions" and {e["action_id"] for e in b["elements"]} & task_actions
            for b in blocks
        )
    ]
    actions = next(b for b in cards[which] if b["type"] == "actions")
    return json.loads(actions["elements"][0]["value"])


def tool_turn(*calls: ToolCall, stop: str = "tool_use") -> LLMResponse:
    return LLMResponse(text=None, tool_calls=list(calls), stop_reason=stop)


def answer(text: str, stop: str = "end_turn") -> LLMResponse:
    return LLMResponse(text=text, tool_calls=[], stop_reason=stop)


def create(call_id: str, title: str = "New monitor", details: str = "Flickers.") -> ToolCall:
    return ToolCall(call_id, "create_item", {"title": title, "details": details})
