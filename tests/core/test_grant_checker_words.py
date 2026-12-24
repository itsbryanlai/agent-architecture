"""What a grant problem says to people, and what it logs."""

from types import SimpleNamespace

import httpx
from notion_client.errors import APIResponseError

from agentos.config import NotionPageGrant
from agentos.connectors.notion import FakeNotionAPI
from agentos.grant_checker import NotionGrantChecker
from tests.conftest import TENANT

PAGE = "1" * 32


class Refusing(FakeNotionAPI):
    async def retrieve_page(self, page_id):
        raise APIResponseError("object_not_found", 404, "gone", httpx.Headers(), "", None, None)


VERSION = SimpleNamespace(
    grants=SimpleNamespace(
        notion_databases=[], notion_pages=[NotionPageGrant(id=PAGE, name="Handbook")]
    )
)


async def test_a_grant_problem_names_no_exception_class_but_the_log_does(caplog):
    """Fails if an exception class name is shown to people, or is lost from the log."""
    [report] = await NotionGrantChecker(lambda _tenant: Refusing()).check(TENANT, VERSION)

    problem = (
        "page 'Handbook' cannot be read: open the page in Notion and check that this app is "
        "under ••• > Connections"
    )
    assert report.problems == [problem]
    assert f"tenant_id={TENANT}" in caplog.text
    assert "error_type=APIResponseError" in caplog.text
