"""Finding out where one signs in for a system a customer names."""

import asyncio

import pytest

from agentos.connectors import outside_sign_in
from agentos.connectors.outside_http import Address
from agentos.connectors.outside_sign_in import SignInError, Unusable
from tests.helpers.mcp_server import HOST, SIGN_IN_HOST, URL
from tests.helpers.sign_in_site import ISSUER, RESOURCE_DOCUMENT, SignInSite


async def find(site: SignInSite, url: str = URL):
    return await outside_sign_in.find_sign_in(
        site.http(),
        Address.parse(url),
        site.challenge,
        until=asyncio.get_running_loop().time() + 30,
    )


NOT_SUPPORTED, ONLY_A_KEY = Unusable.NOT_SUPPORTED, Unusable.ONLY_A_KEY


@pytest.mark.parametrize(
    ("which", "change", "reason"),
    [
        ("resource", None, ONLY_A_KEY),
        ("resource", {"authorization_servers": []}, ONLY_A_KEY),
        ("resource", {"resource": f"https://{HOST}/other"}, NOT_SUPPORTED),
        ("resource", {"resource": f"{URL}/below"}, NOT_SUPPORTED),
        ("resource", {"resource": URL[:-1]}, NOT_SUPPORTED),
        ("resource", {"resource": f"http://{HOST}"}, NOT_SUPPORTED),
        ("resource", {"resource": f"https://{HOST}/../mcp"}, NOT_SUPPORTED),
        ("resource", {"resource": f"https://evil.{HOST}"}, NOT_SUPPORTED),
        ("resource", {"authorization_servers": [f"http://{SIGN_IN_HOST}"]}, NOT_SUPPORTED),
        ("server", None, NOT_SUPPORTED),
        ("server", {"issuer": "https://sign-in.example.net"}, NOT_SUPPORTED),
        ("server", {"code_challenge_methods_supported": ["plain"]}, NOT_SUPPORTED),
        ("server", {"code_challenge_methods_supported": None}, NOT_SUPPORTED),
        ("server", {"authorization_endpoint": f"http://{SIGN_IN_HOST}/a"}, NOT_SUPPORTED),
        ("server", {"authorization_endpoint": "javascript:alert(1)"}, NOT_SUPPORTED),
        ("server", {"token_endpoint": f"http://{SIGN_IN_HOST}/t"}, NOT_SUPPORTED),
        ("server", {"token_endpoint": None}, NOT_SUPPORTED),
        ("server", {"revocation_endpoint": f"{ISSUER}:8443/r"}, NOT_SUPPORTED),
    ],
)
async def test_a_sign_in_that_breaks_a_rule_is_not_used(which, change, reason):
    """Fails if a sign-in for another address, of another server than it says it is, without
    protection of the code, or at an address that is not https is offered to the admin."""
    async with SignInSite() as site:
        site.challenge = "Bearer"
        described = getattr(site, which)
        setattr(site, which, None if change is None else {**described, **change})
        with pytest.raises(SignInError) as refused:
            await find(site)
    assert refused.value.reason is reason


@pytest.mark.parametrize(
    ("challenge", "scopes", "offered", "asked"),
    [
        (None, None, None, None),
        (
            'Bearer error="x", scope="notes:read notes:write"',
            ["all"],
            None,
            "notes:read notes:write",
        ),
        ("Bearer", ["notes:read"], ["notes:read", "admin"], "notes:read"),
        ("Bearer", ["notes:read"], ["offline_access"], "notes:read offline_access"),
        ('Bearer scope="a&b=c"', None, None, "a&b=c"),
        ('Bearer scope="a\\\\b"', ["all"], None, None),
    ],
)
async def test_an_admin_is_asked_for_what_the_system_needs(challenge, scopes, offered, asked):
    """Fails if the sign-in asks for more than the system says it needs, or leaves out what
    keeps the agents signed in."""
    async with SignInSite() as site:
        site.challenge = challenge
        site.resource["scopes_supported"] = scopes
        site.server["scopes_supported"] = offered
        assert (await find(site)).scope == asked


@pytest.mark.parametrize("described", [f"https://{HOST}", f"https://{HOST}/"])
async def test_a_system_may_describe_its_whole_host(described):
    """Fails if a system that describes its host, not its exact address, can't be connected, or
    the sign-in is asked for something else than the system described."""
    async with SignInSite() as site:
        site.resource["resource"] = described
        assert (await find(site)).resource == described


async def test_the_place_a_system_names_is_the_only_one_looked_at():
    """Fails if a system that names a place without a description of its sign-in is connected
    by a description found somewhere else."""
    async with SignInSite() as site:
        assert (await find(site)).issuer == ISSUER
        site.challenge = f'Bearer resource_metadata="{RESOURCE_DOCUMENT}/elsewhere"'
        with pytest.raises(SignInError):
            await find(site)
