"""The web processes' access log, as a real uvicorn server writes it."""

import logging

import httpx
import pytest
import uvicorn

from agentos import control_api
from agentos.gateway import app as gateway


def gateway_app():
    return gateway.create_app(None, None, None, None, None)


def console_app():
    return control_api.create_app(None, None, control_api.LocalOperator("U0123ABCDEF"))


@pytest.mark.parametrize("build", [gateway_app, console_app], ids=["gateway", "console"])
async def test_the_access_log_keeps_the_path_and_drops_the_query(build, caplog):
    """Fails if a sign-in callback's one-time code or state reaches the access log."""
    caplog.set_level(logging.INFO, logger="uvicorn.access")
    config = uvicorn.Config(build(), host="127.0.0.1", port=0, lifespan="off", log_config=None)
    config.load()
    server = uvicorn.Server(config)
    server.lifespan = config.lifespan_class(config)
    await server.startup()
    try:
        port = server.servers[0].sockets[0].getsockname()[1]
        async with httpx.AsyncClient(trust_env=False) as client:
            response = await client.get(
                f"http://127.0.0.1:{port}/auth/slack/callback?code=one-time-code&state=s1"
            )
    finally:
        await server.shutdown()

    [line] = [r.getMessage() for r in caplog.records if r.name == "uvicorn.access"]
    request = f' - "GET /auth/slack/callback HTTP/1.1" {response.status_code}'
    assert line.endswith(request), line
    assert "one-time-code" not in line
