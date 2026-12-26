"""Which addresses of a customer's server we connect to, and what one request may cost us."""

import asyncio
import socket

import pytest

from agentos.connectors.outside_http import (
    Address,
    Fault,
    OutsideError,
    OutsideHttp,
    Request,
    Sent,
    may_connect,
    whole,
)
from tests.helpers.mcp_server import (
    HOST,
    URL,
    McpServer,
    cut_off,
    endless,
    json_reply,
    loop_clock,
    reply,
    trusting_tls,
)

PING = b'{"method": "ping", "id": 1, "params": {}}'


async def post_to(http: OutsideHttp, address: Address, seconds: float = 30) -> tuple[int, bytes]:
    async def read(head, chunks):
        return head.status, await whole(chunks)

    until = asyncio.get_running_loop().time() + seconds
    return await http.exchange(Request("POST", address, (), PING), read, until=until)


async def post(http: OutsideHttp, url: str = URL, seconds: float = 30) -> tuple[int, bytes]:
    return await post_to(http, Address.parse(url), seconds)


@pytest.mark.parametrize(
    ("text", "accepted"),
    [
        (URL, URL),
        ("https://Tools.Example.com:443", "https://tools.example.com/"),
        ("https://tools.example.com/a/b?key=1", "https://tools.example.com/a/b?key=1"),
        ("http://tools.example.com/mcp", None),
        ("https://tools.example.com:8443/mcp", None),
        ("https://tools.example.com:99999/mcp", None),
        ("https://user@tools.example.com/mcp", None),
        ("https://user:pw@tools.example.com/mcp", None),
        ("https://tools.example.com\\@10.0.0.1/mcp", None),
        ("https://tools.example.com/mcp#part", None),
        ("https://tools.example.com/a b", None),
        ("https://tools.example.com/a\r\nX-Header: 1", None),
        ("https://tools.example.com./mcp", None),
        ("https://localhost/mcp", None),
        ("https://93.184.216.34/mcp", None),
        ("https://[2606:4700::1111]/mcp", None),
        ("https://[::1/mcp", None),
        ("https://2130706433/mcp", None),
        ("https://127.1/mcp", None),
        ("https://0x7f.0.0.0x1/mcp", None),
        ("https://127\u30020\u30020\u30021/mcp", None),
        ("https:///mcp", None),
        ("https://" + "a." * 1100 + "com/", None),
    ],
)
def test_only_an_https_address_of_a_named_host_is_taken(text, accepted):
    """Fails if an address with a port, a user name, another scheme or an IP address in any
    spelling is taken, or a good one is refused or changed."""
    try:
        got = Address.parse(text).url
    except OutsideError as e:
        assert (e.fault, e.sent) == (Fault.BAD_ADDRESS, Sent.NEVER)
        got = None
    assert got == accepted


@pytest.mark.parametrize(
    ("address", "allowed"),
    [
        ("93.184.216.34", True),
        ("2606:4700:4700::1111", True),
        ("2001:4860:4860::8888", True),
        ("127.0.0.1", False),
        ("0.0.0.0", False),
        ("10.1.2.3", False),
        ("172.16.0.1", False),
        ("192.168.1.1", False),
        ("100.64.0.1", False),
        ("100.100.100.200", False),  # Alibaba's metadata
        ("169.254.169.254", False),
        ("192.0.0.192", False),  # Oracle's metadata
        ("168.63.129.16", False),
        ("192.88.99.1", False),
        ("198.18.0.1", False),
        ("203.0.113.5", False),
        ("224.0.0.1", False),
        ("239.1.1.1", False),
        ("240.0.0.1", False),
        ("255.255.255.255", False),
        ("::", False),
        ("::1", False),
        ("::7f00:1", False),
        ("::ffff:93.184.216.34", False),
        ("::ffff:169.254.169.254", False),
        ("::ffff:0:7f00:1", False),
        ("64:ff9b::a9fe:a9fe", False),
        ("64:ff9b:1::a9fe:a9fe", False),
        ("2002:a9fe:a9fe::1", False),
        ("2001:0:7f00:1::1", False),
        ("2001:db8::1", False),
        ("3fff::1", False),
        ("2600::5efe:a00:1", False),
        ("2600::200:5efe:a00:1", False),
        ("fd00:ec2::254", False),
        ("fe80::1%en0", False),
        ("fec0::1", False),
        ("ff02::1", False),
        ("ff0e::1", False),
    ],
)
def test_only_a_public_address_may_be_connected_to(address, allowed):
    """Fails if a private, local, metadata, multicast or tunnelled address may be reached, or a
    public one may not."""
    assert may_connect(address) is allowed


async def test_one_address_that_is_not_public_refuses_the_host():
    """Fails if a host is connected to when only some of its addresses are public."""
    async with McpServer(instead={"ping": json_reply(b"{}")}) as server:

        async def resolve(host, port):
            return [("127.0.0.1", server.port), ("10.0.0.1", server.port)]

        http = OutsideHttp(resolve, lambda ip: ip == "127.0.0.1", trusting_tls())
        with pytest.raises(OutsideError) as refused:
            await post(http)
        assert (refused.value.fault, refused.value.sent) == (Fault.NOT_PUBLIC, Sent.NEVER)
        assert await post(server.http()) == (200, b"{}")
        assert len(server.seen) == 1


async def test_the_host_is_looked_up_once_and_the_checked_address_is_used():
    """Fails if a second lookup can lead the connection elsewhere than the check looked."""
    async with McpServer(instead={"ping": json_reply(b"{}")}) as server:
        async with McpServer() as dead:
            nobody = dead.port
        answers = [[("127.0.0.1", nobody), ("127.0.0.1", server.port)], [("10.0.0.1", 443)]]

        async def resolve(host, port):
            assert (host, port) == (HOST, 443)
            return answers.pop(0)

        http = OutsideHttp(resolve, lambda ip: ip == "127.0.0.1", trusting_tls())
        assert await post(http) == (200, b"{}")
        assert server.seen[0].headers["host"] == HOST
        assert answers == [[("10.0.0.1", 443)]]


async def test_the_real_lookup_and_rule_keep_a_name_of_this_machine_out():
    """Fails if the client as it runs in production connects to a name that leads inside."""
    with pytest.raises(OutsideError) as refused:
        await post_to(OutsideHttp(), Address("localhost", "/"))
    assert (refused.value.fault, refused.value.sent) == (Fault.NOT_PUBLIC, Sent.NEVER)


async def test_a_failed_lookup_is_a_fixed_code_without_what_the_system_said():
    """Fails if a name that leads nowhere raises the system's own error, or drags it along."""

    async def resolve(host, port):
        raise socket.gaierror(8, f"no such host {host}")

    with pytest.raises(OutsideError) as failed:
        await post(OutsideHttp(resolve))
    assert (failed.value.fault, failed.value.sent) == (Fault.UNREACHABLE, Sent.NEVER)
    assert (failed.value.__cause__, failed.value.__context__) == (None, None)


async def test_a_server_that_can_not_prove_its_name_gets_nothing():
    """Fails if a request is sent to a server whose certificate is for another host."""
    async with McpServer(instead={"ping": json_reply(b"{}")}) as server:
        with pytest.raises(OutsideError) as refused:
            await post(server.http(), "https://other.example.com/mcp")
        assert (refused.value.fault, refused.value.sent) == (Fault.UNREACHABLE, Sent.NEVER)
        assert await post(server.http()) == (200, b"{}")
        assert len(server.seen) == 1


async def test_a_server_that_does_not_finish_connecting_is_given_ten_seconds():
    """Fails if a server that takes the connection and says nothing holds it for as long as
    the whole operation may take, or passes as one that may have got the request."""
    with loop_clock() as clock:

        async def accept(reader, writer):
            clock.advance(11)
            await reader.read()
            await reader.read()
            writer.close()

        server = await asyncio.start_server(accept, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]

        async def resolve(host, _):
            return [("127.0.0.1", port)]

        http = OutsideHttp(resolve, lambda ip: True, trusting_tls())
        with pytest.raises(OutsideError) as late:
            await post(http, seconds=1000)
        server.close()
    assert (late.value.fault, late.value.sent) == (Fault.TIMEOUT, Sent.NEVER)


HEAD = b"HTTP/1.1 200 X\r\ncontent-type: application/json\r\n"


@pytest.mark.parametrize(
    ("answer", "fault"),
    [
        (json_reply(b" " * 2**20), Fault.TOO_LARGE),
        (endless(HEAD + b"\r\n", b" " * 2**16), Fault.TOO_LARGE),
        (endless(HEAD + b"transfer-encoding: chunked\r\n\r\n", b"1\r\n \r\n"), Fault.TOO_LARGE),
        (endless(b"", b"HTTP/1.1 103 Early Hints\r\nlink: x\r\n\r\n"), Fault.TOO_LARGE),
        (endless(b"HTTP/1.1 200 X\r\n", b"x-more: 1\r\n"), Fault.BROKEN),
        (json_reply(b"{}", content_encoding="gzip"), Fault.COMPRESSED),
        (cut_off(), Fault.BROKEN),
        (reply(200, {"content-length": "nonsense"}), Fault.BROKEN),
    ],
)
async def test_an_answer_that_costs_too_much_or_breaks_off_is_a_fixed_code(answer, fault):
    """Fails if an answer can use up memory or time, or one that is cut off passes as whole."""
    async with McpServer(instead={"ping": answer}) as server:
        with pytest.raises(OutsideError) as failed:
            await post(server.http())
        assert (failed.value.fault, failed.value.sent) == (fault, Sent.MAYBE)


@pytest.mark.parametrize(
    ("location", "moved_to"),
    [
        ("https://new.example.com/mcp", "https://new.example.com/mcp"),
        ("/v2/mcp", f"https://{HOST}/v2/mcp"),
        ("https://169.254.169.254/latest", None),
        ("http://new.example.com/mcp", None),
        ("https://[bad", None),
    ],
)
async def test_a_redirect_is_not_followed_and_names_the_address_to_paste(location, moved_to):
    """Fails if a redirect is followed, or the refusal offers an address we would not take."""
    async with McpServer(instead={"ping": reply(307, {"location": location})}) as server:
        with pytest.raises(OutsideError) as moved:
            await post(server.http())
        assert moved.value.fault == Fault.REDIRECTED
        assert (moved.value.moved_to and moved.value.moved_to.url) == moved_to
        server.instead["ping"] = json_reply(b"{}")
        await post(server.http())
        assert (len(server.seen), server.lookups) == (2, [HOST, HOST])


async def test_nothing_of_one_request_shows_in_the_next(monkeypatch):
    """Fails if a cookie is kept, or a proxy set for the process sees the request."""
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:9")
    async with McpServer(instead={"ping": json_reply(b"{}", set_cookie="sid=a")}) as server:
        http = server.http()
        assert await post(http) == await post(http) == (200, b"{}")
        first, second = server.seen
        assert "cookie" not in second.headers
        assert first.headers == second.headers
        assert first.headers["accept-encoding"] == "identity"
