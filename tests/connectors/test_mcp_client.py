"""What the client for a customer's tool server sends, and what it makes of the answers."""

import json
import logging
import traceback

import pytest

from agentos.connectors.mcp_client import TAKES_PER_MINUTE, McpClient
from agentos.connectors.outside_http import Address, Fault, OutsideError, Sent
from tests.helpers.mcp_server import (
    MODERN,
    SESSION,
    URL,
    McpServer,
    json_reply,
    loop_clock,
    raw,
    reply,
    silent,
    stream_reply,
    tool,
)

TENANT = "T1"
TOKEN = "token-of-the-admin"
SECRET = "salary-of-bob"
TEXT = {"type": "string"}


async def connect(server: McpServer, url: str = URL, token: str | None = TOKEN):
    client = McpClient(server.http())
    return await client.open(TENANT, Address.parse(url), token, deadline=30)


async def call(server: McpServer, arguments: dict | None = None):
    session = await connect(server)
    [found] = (await session.list_tools(deadline=30)).tools
    prepared = await session.prepare_call(found, arguments or {})
    return await session.send(prepared, deadline=30)


@pytest.mark.parametrize("streams", [False, True])
@pytest.mark.parametrize(
    ("versions", "spoken"),
    [
        ((MODERN,), MODERN),
        ((MODERN, "2025-11-25"), MODERN),
        (("2025-11-25", "2025-06-18"), "2025-11-25"),
        (("2025-06-18",), "2025-06-18"),
    ],
)
async def test_a_call_works_with_each_version(versions, spoken, streams):
    """Fails if a server of one of the three versions, answering in JSON or as a stream, can't
    be used, or the call reaches it more than once or without the sign-in."""
    async with McpServer([tool(text=TEXT)], versions, streams=streams) as server:
        answer = await call(server, {"text": "hi"})
        assert (answer.is_error, answer.content) == (False, ({"type": "text", "text": "done"},))
        assert server.carried_out == [("add_note", {"text": "hi"})]
        last = server.seen[-1].headers
        assert last["mcp-protocol-version"] == spoken
        assert last.get("mcp-session-id") == (None if spoken == MODERN else SESSION)
        assert {seen.headers["authorization"] for seen in server.seen} == {f"Bearer {TOKEN}"}


def refusal(code: int, **data) -> bytes:
    error = {"code": code, "message": SECRET, "data": data}
    return json.dumps({"jsonrpc": "2.0", "id": 1, "error": error}).encode()


@pytest.mark.parametrize(
    ("discover", "outcome"),
    [
        (reply(405), "2025-11-25"),
        (json_reply(b"not json", 400), "2025-11-25"),
        (json_reply(refusal(-32601)), "2025-11-25"),
        (json_reply(refusal(-32022, supported=["2025-06-18"]), 400), "2025-06-18"),
        (json_reply(refusal(-32022, supported=["2030-01-01"]), 400), Fault.UNSUPPORTED_VERSION),
        (json_reply(refusal(-32022, supported=[MODERN]), 400), Fault.UNSUPPORTED_VERSION),
        (json_reply(refusal(-32020), 400), Fault.RPC_ERROR),
        (reply(401), Fault.UNAUTHORIZED),
        (reply(403), Fault.REFUSED),
        (reply(429), Fault.RATE_LIMITED),
        (reply(503), Fault.SERVER_ERROR),
    ],
)
async def test_the_older_way_is_tried_only_where_the_server_does_not_know_the_new(
    discover, outcome
):
    """Fails if an older server is given up, or one that refuses us is asked a second time."""
    older = ("2025-11-25", "2025-06-18")
    async with McpServer(versions=older, instead={"server/discover": discover}) as server:
        try:
            got = (await connect(server)).version
        except OutsideError as e:
            got = e.fault
        assert got == outcome
        assert ("initialize" in server.methods()) is (outcome in older)


async def test_a_refused_sign_in_carries_what_the_server_asks_for():
    """Fails if the address of the sign-in, which only the refusal names, is lost."""
    challenge = 'Bearer resource_metadata="https://tools.example.com/.well-known/x"'
    refused = reply(401, {"www-authenticate": challenge})
    async with McpServer(instead={"server/discover": refused}) as server:
        with pytest.raises(OutsideError) as failed:
            await connect(server, token=None)
        assert failed.value.challenge == challenge
        assert "authorization" not in server.seen[0].headers


@pytest.mark.parametrize(
    ("count", "page_size", "expected"),
    [(7, 3, 7), (200, 10, 200), (201, 100, Fault.TOO_MANY_TOOLS), (21, 1, Fault.TOO_MANY_TOOLS)],
)
async def test_every_page_of_tools_is_read_up_to_the_limit(count, page_size, expected):
    """Fails if a page is dropped, or a list without an end is read on or cut in silence."""
    tools = [tool(f"tool_{n}") for n in range(count)]
    async with McpServer(tools, page_size=page_size) as server:
        session = await connect(server)
        if isinstance(expected, int):
            listed = await session.list_tools(deadline=30)
            assert [t.name for t in listed.tools] == [t["name"] for t in tools]
        else:
            with pytest.raises(OutsideError) as failed:
                await session.list_tools(deadline=30)
            assert failed.value.fault == expected
        assert server.methods().count("tools/list") <= 20


def marked(name: object, kind: object = "string") -> dict:
    return {"type": kind, "x-mcp-header": name}


@pytest.mark.parametrize(
    ("properties", "is_kept"),
    [
        ({"a": marked("Region")}, True),
        ({"a": marked("Region", ["string", "null"])}, True),
        ({"a": {"type": "object", "properties": {"b": marked("Region")}}}, True),
        ({"x-mcp-header": TEXT}, True),
        ({"a": {"type": "object", "default": {"x-mcp-header": ""}}}, True),
        ({"a": marked("")}, False),
        ({"a": marked("Re gion")}, False),
        ({"a": marked("Region\r\nX-Other")}, False),
        ({"a": marked(7)}, False),
        ({"a": marked("Region", "number")}, False),
        ({"a": marked("Region", [{}])}, False),
        ({"a": marked("Region"), "b": marked("region")}, False),
        ({"a": {"type": "array", "items": marked("Region")}}, False),
        ({"a": {"anyOf": [marked("Region")]}}, False),
    ],
)
async def test_a_tool_with_an_invalid_header_mark_is_left_out(properties, is_kept):
    """Fails if a tool that marks an argument against the protocol's rules can be called, or
    takes the good tools of the list with it."""
    async with McpServer([tool("marked", **properties), tool("plain")]) as server:
        listed = await (await connect(server)).list_tools(deadline=30)
        assert [t.name for t in listed.tools] == (["marked"] if is_kept else []) + ["plain"]
        assert listed.left_out == (() if is_kept else ("marked",))


@pytest.mark.parametrize(
    ("value", "header"),
    [
        ("us-west1", "us-west1"),
        ("Hello, 世界", "=?base64?SGVsbG8sIOS4lueVjA==?="),
        (" padded ", "=?base64?IHBhZGRlZCA=?="),
        ("line1\nline2", "=?base64?bGluZTEKbGluZTI=?="),
        ("=?base64?literal?=", "=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?="),
        (-7, "-7"),
        (True, "true"),
        (None, None),
    ],
)
async def test_a_marked_argument_is_repeated_in_its_header(value, header):
    """Fails if a value breaks out of its header, or isn't written as the protocol says."""
    async with McpServer([tool(a=marked("Region", ["string", "null"]))]) as server:
        await call(server, {"a": value})
        assert server.seen[-1].headers.get("mcp-param-region") == header
        assert server.carried_out == [("add_note", {"a": value})]


@pytest.mark.parametrize("value", [2**53, 1.5, "\ud800", float("nan"), {"b": SECRET}, object()])
async def test_a_call_that_can_not_be_sent_is_refused_before_anything_is_sent(value):
    """Fails if a call is found impossible only after the caller marked it as sent."""
    async with McpServer([tool(a=marked("Region"))]) as server:
        session = await connect(server)
        [found] = (await session.list_tools(deadline=30)).tools
        before = len(server.seen)
        with pytest.raises(OutsideError) as refused:
            await session.prepare_call(found, {"a": value})
        assert (refused.value.fault, refused.value.sent) == (Fault.NOT_SENDABLE, Sent.NEVER)
        await session.send(await session.prepare_call(found, {"a": "x"}), deadline=30)
        assert len(server.seen) == before + 1


@pytest.mark.parametrize("token", ["", f"{TOKEN}\n", f"{TOKEN}\r\nX: 1", "tökén", "a b"])
async def test_a_token_that_does_not_fit_a_header_is_refused(token):
    """Fails if a token with a line break or odd characters reaches a header."""
    async with McpServer() as server:
        with pytest.raises(OutsideError) as refused:
            await connect(server, token=token)
        assert (refused.value.fault, refused.value.sent) == (Fault.NOT_SENDABLE, Sent.NEVER)
        await connect(server)
        assert server.methods() == ["server/discover"]


def rpc(result: str) -> bytes:
    return b'{"jsonrpc": "2.0", "id": 3, "result": ' + result.encode() + b"}"


def answered(result: str):
    return json_reply(rpc(result))


@pytest.mark.parametrize(
    ("answer", "fault", "sent"),
    [
        (reply(400), Fault.REFUSED, Sent.REFUSED),
        (reply(401), Fault.UNAUTHORIZED, Sent.REFUSED),
        (reply(403), Fault.REFUSED, Sent.REFUSED),
        (reply(404), Fault.REFUSED, Sent.REFUSED),
        (reply(429), Fault.RATE_LIMITED, Sent.REFUSED),
        (reply(409), Fault.REFUSED, Sent.MAYBE),
        (reply(302, {"location": URL}), Fault.REDIRECTED, Sent.MAYBE),
        (reply(500), Fault.SERVER_ERROR, Sent.MAYBE),
        (reply(202), Fault.UNREADABLE, Sent.MAYBE),
        (reply(200, {"content-type": "text/html"}, b"<p>"), Fault.UNREADABLE, Sent.MAYBE),
        (json_reply(b""), Fault.UNREADABLE, Sent.MAYBE),
        (json_reply(b'"\xff"'), Fault.UNREADABLE, Sent.MAYBE),
        (json_reply(b"[" * 200_000 + b"]" * 200_000), Fault.UNREADABLE, Sent.MAYBE),
        (json_reply(b"9" * 5000), Fault.UNREADABLE, Sent.MAYBE),
        (json_reply(rpc("{}").replace(b"3", b"4")), Fault.UNREADABLE, Sent.MAYBE),
        (json_reply(rpc("{}").replace(b"2.0", b"1.0")), Fault.UNREADABLE, Sent.MAYBE),
        (json_reply(rpc('{"content": []}, "error": {"code": 1}')), Fault.UNREADABLE, Sent.MAYBE),
        (json_reply(refusal(-32603).replace(b'"id": 1', b'"id": 3')), Fault.RPC_ERROR, Sent.MAYBE),
        (answered("{}"), Fault.UNREADABLE, Sent.MAYBE),
        (answered('{"content": [{"type": "text"}]}'), Fault.UNREADABLE, Sent.MAYBE),
        (answered('{"content": [], "isError": "no"}'), Fault.UNREADABLE, Sent.MAYBE),
        (answered('{"structuredContent": NaN}'), Fault.UNREADABLE, Sent.MAYBE),
        (answered('{"structuredContent": 1e999}'), Fault.UNREADABLE, Sent.MAYBE),
        (
            answered('{"structuredContent": ' + "[" * 70 + "]" * 70 + "}"),
            Fault.UNREADABLE,
            Sent.MAYBE,
        ),
        (answered('{"content": [], "resultType": "task"}'), Fault.UNREADABLE, Sent.MAYBE),
        (answered('{"resultType": "input_required"}'), Fault.INPUT_REQUIRED, Sent.MAYBE),
        (stream_reply(b""), Fault.UNREADABLE, Sent.MAYBE),
        (
            stream_reply(b"data: " + rpc('{"content": []}') + b"\n"),
            Fault.UNREADABLE,
            Sent.MAYBE,
        ),
        (stream_reply(b"data: x\n\n"), Fault.UNREADABLE, Sent.MAYBE),
        (stream_reply(b":\n\n" * 2001), Fault.TOO_LARGE, Sent.MAYBE),
    ],
)
async def test_a_failed_call_says_what_is_known_about_it_and_is_not_sent_again(answer, fault, sent):
    """Fails if an answer that can't be read passes as a result, a call the server may have
    carried out is reported as refused, or a failed call is sent again."""
    async with McpServer([tool()], instead={"tools/call": answer}) as server:
        with pytest.raises(OutsideError) as failed:
            await call(server)
        assert (failed.value.fault, failed.value.sent) == (fault, sent)
        await connect(server)
        assert server.methods().count("tools/call") == 1


async def test_a_call_whose_answer_is_lost_may_have_been_carried_out():
    """Fails if a call the server carried out counts as not sent, or is made twice."""
    async with McpServer([tool()], loses_answers=True) as server:
        with pytest.raises(OutsideError) as failed:
            await call(server)
        assert (failed.value.fault, failed.value.sent) == (Fault.BROKEN, Sent.MAYBE)
        await connect(server)
        assert server.carried_out == [("add_note", {})]


async def test_a_silent_server_is_given_up_at_the_deadline():
    """Fails if a server that takes the call and never answers holds the caller."""
    async with McpServer([tool()]) as server:
        with loop_clock() as clock:
            server.instead["tools/call"] = silent(clock)
            with pytest.raises(OutsideError) as failed:
                await call(server)
        assert (failed.value.fault, failed.value.sent) == (Fault.TIMEOUT, Sent.MAYBE)


async def test_a_call_that_found_no_server_was_never_sent():
    """Fails if a call to a server that is gone counts as one that may have been carried out."""
    async with McpServer([tool()]) as server:
        session = await connect(server)
        [found] = (await session.list_tools(deadline=30)).tools
        prepared = await session.prepare_call(found, {})
    with pytest.raises(OutsideError) as failed:
        await session.send(prepared, deadline=30)
    assert (failed.value.fault, failed.value.sent) == (Fault.UNREACHABLE, Sent.NEVER)


async def test_a_tools_own_error_and_odd_characters_are_an_answer():
    """Fails if a tool's own error raises, or text comes back that the database can't store."""
    result = r'{"isError": true, "content": [{"type": "text", "text": "a\u0000b\ud800c 😀"}]}'
    answers = {"tools/call": answered(result)}
    async with McpServer([tool()], instead=answers) as server:
        answer = await call(server)
        assert answer.is_error
        assert answer.content == ({"type": "text", "text": "a\ufffdb\ufffdc 😀"},)


async def test_a_line_break_split_between_two_pieces_ends_one_line():
    """Fails if an answer that arrives in pieces is cut where a line break falls apart."""
    pieces = [
        b'data: {"jsonrpc": "2.0", "id": 3,\r',
        b'\ndata: "result": {"content": []}}\r\n\r\n',
    ]
    body = b"".join(b"%x\r\n%b\r\n" % (len(piece), piece) for piece in pieces) + b"0\r\n\r\n"
    head = b"HTTP/1.1 200 X\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked"
    answers = {"tools/call": raw(head + b"\r\n\r\n" + body)}
    async with McpServer([tool()], instead=answers) as server:
        assert (await call(server)).content == ()


@pytest.mark.parametrize(
    "answer",
    [
        json_reply(f'{{"{SECRET}": "{TOKEN}'.encode()),
        json_reply(refusal(-32602, seen=TOKEN), 400),
        reply(302, {"location": f"https://x.example.com/{TOKEN}"}),
        reply(401, {"www-authenticate": TOKEN}),
        reply(200, {"content-length": TOKEN}),
    ],
)
async def test_no_failure_repeats_a_secret(answer, caplog):
    """Fails if the token, an argument, the address's path or the server's words stand in an
    error, in what it was raised from, in a repr or in a log line."""
    caplog.set_level(logging.DEBUG)
    async with McpServer([tool(a=TEXT)], instead={"tools/call": answer}) as server:
        session = await connect(server, f"{URL}/{SECRET}")
        [found] = (await session.list_tools(deadline=30)).tools
        prepared = await session.prepare_call(found, {"a": SECRET})
        with pytest.raises(OutsideError) as failed:
            await session.send(prepared, deadline=30)
    error = failed.value
    assert (error.__cause__, error.__context__) == (None, None)
    shown = [str(error), repr(error), repr(session), repr(prepared), caplog.text]
    shown += traceback.TracebackException.from_exception(error).format_exception_only()
    assert not [text for text in shown if TOKEN in text or SECRET in text]


async def test_calls_per_minute_are_limited_for_one_tenant_and_server():
    """Fails if one tenant can flood a server, or its limit stops another tenant or lasts
    longer than it takes to refill."""
    now = 0.0
    address = Address.parse(URL)
    async with McpServer() as server:
        client = McpClient(server.http(), clock=lambda: now)
        opened = 0
        with pytest.raises(OutsideError) as refused:
            for _ in range(TAKES_PER_MINUTE + 1):
                await client.open("T1", address, None, deadline=30)
                opened += 1
        assert (refused.value.fault, refused.value.sent) == (Fault.TOO_MANY_CALLS, Sent.NEVER)
        assert len(server.seen) == opened
        await client.open("T2", address, None, deadline=30)
        now = 1.0
        await client.open("T1", address, None, deadline=30)


async def test_each_page_of_tools_counts_for_the_limit():
    """Fails if one session can ask for the tools as often as it likes, or a list of many pages
    counts once."""
    async with McpServer([tool(f"t{i}") for i in range(20)], page_size=1) as server:
        client = McpClient(server.http(), clock=lambda: 0.0)
        session = await client.open("T1", Address.parse(URL), None, deadline=30)
        with pytest.raises(OutsideError) as refused:
            for _ in range(TAKES_PER_MINUTE):
                await session.list_tools(deadline=30)
    assert (refused.value.fault, refused.value.sent) == (Fault.TOO_MANY_CALLS, Sent.NEVER)
    # Half the limit is saved up, and opening took one of it.
    assert server.methods().count("tools/list") == TAKES_PER_MINUTE // 2 - 1
