import re

import pytest

from agentos import ids
from agentos.connectors.manifest import is_custom_action


def test_ids_format():
    assert ids.conversation_id("acme", "C123", "1700000000.000100") == (
        "acme:conv:C123:1700000000.000100"
    )
    assert ids.task_id("acme", "6f1c") == "acme:task:6f1c"


def test_an_import_audit_key_names_the_tenant_and_the_agent():
    assert ids.audit_import_key("acme", "it-helper") == "acme:audit:import:it-helper"
    assert ids.audit_import_key("globex", "it-helper") != ids.audit_import_key("acme", "it-helper")


@pytest.mark.parametrize("tenant", ["acme", "t", "a-tenant-id-longer-than-googles-class"])
def test_a_drive_account_id_fits_googles_account_id_class(tenant):
    """Fails if a tenant's Drive account ID falls outside Google's 6-30 character class."""
    assert re.fullmatch(r"[a-z][-a-z0-9]{4,28}[a-z0-9]", ids.drive_account_id(tenant))


@pytest.mark.parametrize(
    ("tool", "cleaned"),
    [
        ("search-issues", "search-issues"),
        ("search issues (v2)", "search_issues_v2"),
        ("search issues v2", "search_issues_v2"),
        ("suche_in_übersicht", "suche_in__bersicht"),
        ("検索", "tool"),
        ("a" * 300, "a" * 44),
    ],
)
def test_a_custom_action_name_is_one_a_model_service_and_a_definition_take(tool, cleaned):
    """Fails if a server's tool name makes a name that a model service or a definition refuses,
    or that cannot be read."""
    name = ids.custom_action_name("custom:ab12cd34ef", tool)

    assert re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name)
    assert is_custom_action(name)
    assert name.startswith(f"x_ab12cd34ef_{cleaned}_")


def test_tools_that_clean_to_the_same_name_stay_apart():
    """Fails if two tools of one system become the same action."""
    names = {ids.custom_action_name("custom:ab12cd34ef", t) for t in ("get x", "get_x", "get(x)")}

    assert len(names) == 3
