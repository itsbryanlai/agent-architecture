"""The LLM behind the agent loop.

``LLMClient`` is the only interface workflows' activities use. There are two
real clients: ``AnthropicLLMClient`` (the default) calls Claude through the
Messages API with tool use, and ``QwenLLMClient`` calls Qwen through an
OpenAI-compatible Chat Completions endpoint. The scripted fake replays queued
responses for tests and never touches the network.

Chat history and tool definitions are always in Anthropic Messages format. The
Qwen client translates them to OpenAI format on the way out and translates the
reply back, so nothing outside this module knows which provider is in use.

Tool-call IDs are made by the model's server and are only unique in its own reply: an
OpenAI-compatible endpoint may call the first tool ``call_0`` in every reply. Everything
the runtime keys by an ID (stored tool output, the audit row of a call, a result in
history) would then find an earlier step's row. So each client namespaces the IDs of a
reply with a prefix of its own on the way in, and removes the prefix on the way out, so the
server sees only the IDs it made.

Each real client imports its SDK inside ``__init__``, so importing this module
never needs an SDK to initialise and never fails for a missing key. Keys are
passed in by the caller from settings and are never read, logged or printed
here.
"""

from __future__ import annotations

import copy
import json
import re
import uuid
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from agentos.models import LLMResponse, ToolCall, Usage
from agentos.workflows import LLM_TIMEOUT

# A model call gives up well inside its activity's start_to_close_timeout, so the attempt fails
# with a retryable timeout while the activity is still alive, and the call is not left running
# (and billed) after Temporal has given up on it. The SDKs never retry (``max_retries=0``):
# Temporal owns retries, so one failed call is one attempt of the activity.
LLM_REQUEST_TIMEOUT_SECONDS = LLM_TIMEOUT.total_seconds() - 15
SDK_MAX_RETRIES = 0

# Upper bound on tokens the model may generate per call, for every provider.
MAX_TOKENS = 3072


_NAMESPACED = re.compile(r"^t[0-9a-f]{8}-")


def namespace_tool_calls(resp: LLMResponse) -> LLMResponse:
    """``resp`` with every tool-call ID prefixed by one that no other reply has."""
    if not resp.tool_calls:
        return resp
    prefix = f"t{uuid.uuid4().hex[:8]}-"
    content = [
        {**block, "id": prefix + block["id"]} if block.get("type") == "tool_use" else block
        for block in resp.content
    ]
    calls = [ToolCall(prefix + c.id, c.name, c.input, c.kind, c.problem) for c in resp.tool_calls]
    return LLMResponse(
        text=resp.text,
        tool_calls=calls,
        stop_reason=resp.stop_reason,
        content=content,
        usage=resp.usage,
    )


def server_id(call_id: str) -> str:
    """The tool-call ID as the model's server made it."""
    return _NAMESPACED.sub("", call_id, count=1)


def _for_server(messages: list[dict]) -> list[dict]:
    """``messages`` with the tool-call IDs the server made, not the namespaced ones."""
    out: list[dict] = []
    for message in messages:
        content = message.get("content")
        if isinstance(content, list):
            blocks = []
            for block in content:
                if isinstance(block, dict) and block.get("type") == "tool_use":
                    block = {**block, "id": server_id(block["id"])}
                elif isinstance(block, dict) and block.get("type") == "tool_result":
                    block = {**block, "tool_use_id": server_id(block["tool_use_id"])}
                blocks.append(block)
            message = {**message, "content": blocks}
        out.append(message)
    return out


class LLMClient(Protocol):
    async def complete(
        self,
        system: str,
        messages: list[dict],
        tools: list[dict],
        max_tokens: int | None = None,
        think: bool = False,
    ) -> LLMResponse:
        """One model call. ``max_tokens`` limits the reply below ``MAX_TOKENS``. ``think`` lets
        the model reason before it answers, where the provider has a switch for it (Qwen):
        slower, and what it thinks is billed as output."""
        ...


class UnreadableReply(Exception):
    """The provider answered, and billed, but its reply is not one we can read."""


def _read(convert: Callable[[Any], LLMResponse], resp: Any) -> LLMResponse:
    try:
        return namespace_tool_calls(convert(resp))
    except Exception as err:
        raise UnreadableReply(type(err).__name__) from err


class AnthropicLLMClient:
    """Calls Claude with the agent's system prompt, history and tools."""

    def __init__(self, api_key: str, model: str, http_client=None):
        # Imported here so tests that never build the real client do not need
        # the SDK to initialise anything. ``http_client`` lets a test supply a transport.
        from anthropic import AsyncAnthropic

        self._client = AsyncAnthropic(
            api_key=api_key,
            timeout=LLM_REQUEST_TIMEOUT_SECONDS,
            max_retries=SDK_MAX_RETRIES,
            http_client=http_client,
        )
        self._model = model

    async def complete(
        self,
        system: str,
        messages: list[dict],
        tools: list[dict],
        max_tokens: int | None = None,
        think: bool = False,
    ) -> LLMResponse:
        kwargs: dict = {
            "model": self._model,
            "max_tokens": max_tokens or MAX_TOKENS,
            "system": system,
            "messages": _for_server(messages),
        }
        if tools:
            kwargs["tools"] = tools
        resp = await self._client.messages.create(**kwargs)
        return _read(to_llm_response, resp)


def to_llm_response(resp) -> LLMResponse:
    """Map an Anthropic ``Message`` to ``LLMResponse``, by block type."""
    texts: list[str] = []
    calls: list[ToolCall] = []
    for block in resp.content:
        if block.type == "text":
            texts.append(block.text)
        elif block.type == "tool_use":
            calls.append(ToolCall(id=block.id, name=block.name, input=dict(block.input or {})))
    # Raw blocks are kept so the assistant turn, including any thinking blocks,
    # goes back to the model unchanged on the next call.
    raw = [block.model_dump(mode="json", exclude_none=True) for block in resp.content]
    text = "".join(texts).strip() or None
    return LLMResponse(
        text=text,
        tool_calls=calls,
        stop_reason=str(resp.stop_reason),
        content=raw,
        usage=_anthropic_usage(resp),
    )


def _count(value) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def _anthropic_usage(resp) -> Usage:
    """Token counts from an Anthropic ``Message``. A count the provider leaves out is 0."""
    used = getattr(resp, "usage", None)
    return Usage(
        input_tokens=_count(getattr(used, "input_tokens", 0)),
        output_tokens=_count(getattr(used, "output_tokens", 0)),
        cache_read_tokens=_count(getattr(used, "cache_read_input_tokens", 0)),
        cache_write_tokens=_count(getattr(used, "cache_creation_input_tokens", 0)),
        model=getattr(resp, "model", None) or None,
    )


class QwenLLMClient:
    """Calls Qwen through its OpenAI-compatible Chat Completions endpoint.

    ``client`` lets tests pass a fake; when it is ``None`` the real
    ``openai.AsyncOpenAI`` client is built for ``base_url``. ``thinking`` turns
    Qwen's thinking mode on or off. It is off by default because thinking output
    counts toward ``MAX_TOKENS`` and makes each turn slower. Thinking text is
    never written to history.
    """

    def __init__(
        self,
        api_key: str,
        base_url: str,
        model: str,
        thinking: bool = False,
        client=None,
        http_client=None,
    ):
        if client is None:
            # Imported here so nothing fails at import time and tests that
            # never build the real client do not need the SDK.
            from openai import AsyncOpenAI

            client = AsyncOpenAI(
                api_key=api_key,
                base_url=base_url,
                timeout=LLM_REQUEST_TIMEOUT_SECONDS,
                max_retries=SDK_MAX_RETRIES,
                http_client=http_client,
            )
        self._client = client
        self._model = model
        self._thinking = thinking

    async def complete(
        self,
        system: str,
        messages: list[dict],
        tools: list[dict],
        max_tokens: int | None = None,
        think: bool = False,
    ) -> LLMResponse:
        kwargs: dict = {
            "model": self._model,
            "messages": to_openai_messages(system, messages),
            "max_tokens": max_tokens or MAX_TOKENS,
            # Not a standard OpenAI parameter, so the SDK must send it in the
            # request body as an extra field.
            "extra_body": {"enable_thinking": self._thinking or think},
        }
        if tools:
            kwargs["tools"] = to_openai_tools(tools)
        resp = await self._client.chat.completions.create(**kwargs)
        return _read(from_openai_response, resp)


def to_openai_tools(tools: list[dict]) -> list[dict]:
    """Turn Anthropic tool definitions into OpenAI function tools."""
    return [
        {
            "type": "function",
            "function": {
                "name": tool["name"],
                "description": tool.get("description", ""),
                "parameters": tool["input_schema"],
            },
        }
        for tool in tools
    ]


def _tool_result_text(block: dict) -> str:
    content = block.get("content")
    if isinstance(content, list):
        text = "".join(
            part.get("text", "")
            for part in content
            if isinstance(part, dict) and part.get("type") == "text"
        )
    else:
        text = content or ""
    if block.get("is_error"):
        text = f"Error: {text}"
    return text


def _user_to_openai(content) -> list[dict]:
    if isinstance(content, str):
        return [{"role": "user", "content": content}]
    out: list[dict] = []
    texts: list[str] = []
    for block in content:
        kind = block.get("type")
        if kind == "tool_result":
            out.append(
                {
                    "role": "tool",
                    "tool_call_id": server_id(block["tool_use_id"]),
                    "content": _tool_result_text(block),
                }
            )
        elif kind == "text":
            texts.append(block.get("text", ""))
        # Any other block type has no OpenAI equivalent and is dropped.
    if texts:
        out.append({"role": "user", "content": "".join(texts)})
    return out


def _assistant_to_openai(content) -> dict:
    if isinstance(content, str):
        return {"role": "assistant", "content": content or None}
    texts: list[str] = []
    calls: list[dict] = []
    for block in content:
        kind = block.get("type")
        if kind == "text":
            texts.append(block.get("text", ""))
        elif kind == "tool_use":
            calls.append(
                {
                    "id": server_id(block["id"]),
                    "type": "function",
                    "function": {
                        "name": block["name"],
                        "arguments": json.dumps(block.get("input") or {}),
                    },
                }
            )
        # Thinking, redacted thinking and unknown blocks are dropped. History
        # written while Anthropic was the provider can contain them.
    msg: dict = {"role": "assistant", "content": "".join(texts) or None}
    if calls:
        msg["tool_calls"] = calls
    return msg


def to_openai_messages(system: str, messages: list[dict]) -> list[dict]:
    """Translate an Anthropic-format history into OpenAI chat messages.

    The system prompt becomes the first message. Tool results become ``tool``
    messages, in block order, ahead of any text the same user turn carries.
    """
    out: list[dict] = [{"role": "system", "content": system}]
    for message in messages:
        role = message.get("role")
        content = message.get("content")
        if role == "user":
            out.extend(_user_to_openai(content))
        elif role == "assistant":
            out.append(_assistant_to_openai(content))
    return out


_FINISH_REASONS = {"tool_calls": "tool_use", "stop": "end_turn", "length": "max_tokens"}


def from_openai_response(resp) -> LLMResponse:
    """Map an OpenAI chat completion to ``LLMResponse``.

    ``content`` is rebuilt as Anthropic-format blocks so history stays in one
    format. Thinking output (``reasoning_content``) is never kept.
    """
    choice = resp.choices[0]
    message = choice.message
    text = (message.content or "").strip() or None
    calls: list[ToolCall] = []
    for call in message.tool_calls or []:
        try:
            parsed = json.loads(call.function.arguments or "")
        except (TypeError, ValueError):
            parsed = None
        # Keep the call even when its arguments are unusable: the agent loop
        # then returns the tool's own validation error to the model.
        calls.append(
            ToolCall(
                id=call.id,
                name=call.function.name,
                input=parsed if isinstance(parsed, dict) else {},
            )
        )
    finish = choice.finish_reason
    stop_reason = _FINISH_REASONS.get(finish, str(finish))
    content: list[dict] = []
    if text:
        content.append({"type": "text", "text": text})
    for call in calls:
        content.append({"type": "tool_use", "id": call.id, "name": call.name, "input": call.input})
    return LLMResponse(
        text=text,
        tool_calls=calls,
        stop_reason=stop_reason,
        content=content,
        usage=_openai_usage(resp),
    )


def _openai_usage(resp) -> Usage:
    """Token counts from a chat completion.

    ``prompt_tokens`` includes the tokens served from the cache, so those are
    taken out of the input count and reported as cache reads. These endpoints
    report no cache writes.
    """
    used = getattr(resp, "usage", None)
    prompt = _count(getattr(used, "prompt_tokens", 0))
    cached = _count(getattr(getattr(used, "prompt_tokens_details", None), "cached_tokens", 0))
    cached = min(cached, prompt)
    return Usage(
        input_tokens=prompt - cached,
        output_tokens=_count(getattr(used, "completion_tokens", 0)),
        cache_read_tokens=cached,
        cache_write_tokens=0,
        model=getattr(resp, "model", None) or None,
    )


class ScriptedLLMClient:
    """Test fake: returns queued responses in order and records every call.

    A queued exception instance is raised instead of returned. Once the queue is empty,
    ``answers``, if set, gives the response to each recorded call. ``run_after`` runs a hook
    once the nth call has returned, to change the world between two calls of one turn.
    """

    answers: Callable[[dict], LLMResponse] | None = None

    def __init__(self, responses: list[LLMResponse | Exception] | None = None):
        self.responses: list[LLMResponse | Exception] = list(responses or [])
        self.calls: list[dict] = []
        self._after: dict[int, Callable[[], Awaitable[None]]] = {}

    def run_after(self, call_number: int, hook: Callable[[], Awaitable[None]]) -> None:
        self._after[call_number] = hook

    def queue(self, *responses: LLMResponse | Exception) -> None:
        self.responses.extend(responses)

    async def complete(
        self,
        system: str,
        messages: list[dict],
        tools: list[dict],
        max_tokens: int | None = None,
        think: bool = False,
    ) -> LLMResponse:
        self.calls.append(
            {
                "system": system,
                "messages": copy.deepcopy(messages),
                "tools": copy.deepcopy(tools),
                "max_tokens": max_tokens,
                "think": think,
            }
        )
        if self.responses:
            item = self.responses.pop(0)
        elif self.answers is not None:
            item = self.answers(self.calls[-1])
        else:
            raise RuntimeError("ScriptedLLMClient has no more responses queued")
        hook = self._after.pop(len(self.calls), None)
        if hook is not None:
            await hook()
        if isinstance(item, Exception):
            raise item
        return item
