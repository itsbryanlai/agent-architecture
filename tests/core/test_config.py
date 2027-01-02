import copy
from pathlib import Path

import pytest

from agentos.config import (
    LEGACY_ACTIONS,
    ConfigError,
    agent_definition,
    effective_actions,
    load_agents_config,
    parse_agent,
    parse_agents_config,
)
from tests.conftest import agents_dict


def test_config_rejects_missing_property_mapping():
    raw = agents_dict()
    db = raw["agents"]["it-helper"]["grants"]["notion"]["databases"][0]
    del db["properties"]["request_id"]
    with pytest.raises(ConfigError) as exc:
        parse_agents_config(raw)
    message = str(exc.value)
    assert "it-helper" in message
    assert "request_id" in message


def test_admins_default_to_none_and_are_read_in_order():
    assert parse_agents_config(agents_dict()).admins == ()
    raw = agents_dict()
    raw["admins"] = ["U_B", "U_A"]
    assert parse_agents_config(raw).admins == ("U_B", "U_A")
    raw["admins"] = []
    assert parse_agents_config(raw).admins == ()


@pytest.mark.parametrize(
    ("admins", "fragment"),
    [
        ("U_A", "list"),
        ({"U_A": 1}, "list"),
        ([""], "non-empty"),
        (["  "], "non-empty"),
        ([" U_A"], "non-empty"),
        ([7], "non-empty"),
        ([None], "non-empty"),
        (["U_A", "U_B", "U_A"], "more than once"),
    ],
)
def test_bad_admins_are_rejected_with_the_tenant_named(admins, fragment):
    raw = agents_dict()
    raw["admins"] = admins
    with pytest.raises(ConfigError) as exc:
        parse_agents_config(raw)
    assert "acme" in str(exc.value)
    assert fragment in str(exc.value)


# --- agent IDs and the strictness of a definition -------------------------------------------


def block() -> dict:
    """A valid definition, as the database stores it (no version)."""
    definition = copy.deepcopy(agents_dict()["agents"]["it-helper"])
    del definition["version"]
    return definition


@pytest.mark.parametrize(
    ("agent_id", "ok"),
    [
        ("it-helper", True),
        ("a1", True),
        ("a" + "b" * 39, True),
        ("a", False),
        ("a" * 41, False),
        ("1helper", False),
        ("-helper", False),
        ("It-helper", False),
        ("it_helper", False),
        ("a/b", False),
        ("a:b", False),
        ("a b", False),
        ("it-hеlper", False),  # the e is Cyrillic
        ("ab\n", False),
        ("", False),
    ],
    ids=repr,
)
def test_an_agent_id_outside_the_pattern_is_refused(agent_id: str, ok: bool):
    """Fails if an ID the console cannot route, that looks like another, or that has a colon is
    accepted, or if a plain one is refused."""
    if ok:
        assert parse_agent(agent_id, block(), 1).agent_id == agent_id
    else:
        with pytest.raises(ConfigError, match="agent ID"):
            parse_agent(agent_id, block(), 1)


def _set(path: str, value):
    """A change to a definition: set the dotted ``path`` (a list index is a number)."""

    def apply(definition: dict) -> None:
        *parents, last = path.split(".")
        node = definition
        for key in parents:
            node = node[int(key)] if isinstance(node, list) else node[key]
        if isinstance(node, list):
            node[int(last)] = value
        else:
            node[last] = value

    return apply


def _drop(path: str):
    def apply(definition: dict) -> None:
        *parents, last = path.split(".")
        node = definition
        for key in parents:
            node = node[int(key)] if isinstance(node, list) else node[key]
        del node[last]

    return apply


def _drive_grant_id(value):
    """A definition whose one Drive folder grant carries ``value`` as its ID."""

    def apply(definition: dict) -> None:
        definition["grants"]["drive"] = {"folders": [{"id": value, "name": "Team folder"}]}

    return apply


def _drive_sheet(**overrides):
    """A definition whose one Drive sheet grant carries the given fields."""

    def apply(definition: dict) -> None:
        sheet = {"id": "drive-sheet-0001", "name": "Roster", "tab": "Q1"}
        sheet.update(overrides)
        definition["grants"]["drive"] = {"sheets": [sheet]}

    return apply


def _drive_template(**overrides):
    """A definition whose one Drive template grant carries the given fields."""

    def apply(definition: dict) -> None:
        template = {
            "id": "drive-template-0001",
            "name": "Offer template",
            "folder_id": "drive-tmpl-folder-0001",
        }
        template.update(overrides)
        definition["grants"]["drive"] = {"templates": [template]}

    return apply


def _drive_section(**overrides):
    """A definition whose one Drive section grant carries the given fields."""

    def apply(definition: dict) -> None:
        section = {
            "id": "drive-section-0001",
            "name": "VPN guide",
            "doc_id": "drive-section-0001",
            "heading": "Status",
        }
        section.update(overrides)
        definition["grants"]["drive"] = {"sections": [section]}

    return apply


def _calendar(*more, **overrides):
    """A definition with a calendar grant that carries the given fields, and ``more`` grants."""

    def apply(definition: dict) -> None:
        calendar = {"id": "team@acme.test", "name": "Team"} | overrides
        definition["grants"]["calendar"] = {"calendars": [calendar, *more]}

    return apply


DB = "grants.notion.databases.0"
BAD_DEFINITIONS = [
    # An unknown key at the top, inside a grant, and three levels down.
    (_set("audiance", {"dm": "everyone"}), "unknown field 'audiance'"),
    (_set("grants.notion.tables", []), "grants.notion: unknown field 'tables'"),
    (_set(f"{DB}.properties.titel", "Name"), "unknown field 'titel'"),
    (_set(f"{DB}.colour", "red"), "unknown field 'colour'"),
    (_set("follow_up.poll_every", 5), "follow_up: unknown field 'poll_every'"),
    (_set("approval.expire", 5), "approval: unknown field 'expire'"),
    # The wrong type: a bool for an int, text for a number or a list, a number for text.
    (_set("max_steps", True), "'max_steps' must be a whole number"),
    (_set("max_steps", "6"), "'max_steps' must be a whole number"),
    (_set("max_steps", 6.0), "'max_steps' must be a whole number"),
    (_set("follow_up.stale_after_days", True), "'stale_after_days' must be a whole number"),
    (_set(f"{DB}.properties.done_values", "Done"), "'done_values' must be a list"),
    (_set("specialists", "other-agent"), "'specialists' must be a list"),
    (_set("name", 7), "'name' must be non-empty text"),
    (_set("description", ["a"]), "'description' must be text"),
    (_set("grants.notion.databases", {"id": "x"}), "expected a list"),
    (_set("grants", []), "grants: expected a mapping"),
    # Out of range.
    (_set("max_steps", 0), "from 1 to 50"),
    (_set("max_steps", 51), "from 1 to 50"),
    (_set("follow_up.poll_interval_minutes", 0), "'poll_interval_minutes' must be"),
    (_set("follow_up.stale_after_days", 100000), "'stale_after_days' must be"),
    (_set("approval.expires_after_hours", -1), "'expires_after_hours' must be"),
    (_set("approval.approvers", ["U_DANA"]), "'approvers' must map an action"),
    (_set("approval.approvers", {"delete_all": "U_DANA"}), "'delete_all' is not a change"),
    (_set("approval.approvers", {"search_items": "U_DANA"}), "'search_items' is not a change"),
    (_set("approval.approvers", {"*": "C_HELP"}), "'C_HELP' is not a Slack user ID"),
    (_set("approval.approvers", {"*": ""}), "'' is not a Slack user ID"),
    (_set("approval.approvers", {"*": ["U_DANA"]}), "is not a Slack user ID"),
    (_set("follow_up.nudge", "yes"), "'nudge' must be true or false"),
    (_set("follow_up.max_nudges", True), "'max_nudges' must be a whole number"),
    (_set("follow_up.max_nudges", 11), "'max_nudges' must be"),
    (_set(f"{DB}.properties.assignee", 7), "'assignee' must be non-empty text"),
    (_drop("max_steps"), "missing required field 'max_steps'"),
    # A Drive grant ID is the connector's bare-ID shape: no query injection, no short ID.
    (_drive_grant_id("x' or '1'='1"), "'id' must be a Drive ID"),
    (_drive_grant_id("folder 1"), "'id' must be a Drive ID"),
    (_drive_grant_id("short"), "'id' must be a Drive ID"),
    (_drive_grant_id("a" * 129), "'id' must be a Drive ID"),
    # A sheet grant names a tab; its columns are a bounded list of non-empty names.
    (_drive_sheet(tab=""), "missing required field 'tab'"),
    (_drive_sheet(id="short"), "'id' must be a Drive ID"),
    (_drive_sheet(columns="name,role"), "'columns' must be a list"),
    (_drive_sheet(columns=["name", ""]), "'columns' must be a list of non-empty"),
    (_drive_sheet(columns=["c"] * 51), "at most 50 columns"),
    (_drive_sheet(columns=["c" * 201]), "at most 200 characters"),
    (_drive_sheet(colours=["name"]), "unknown field 'colours'"),
    # A template grant names a destination folder; its blanks are a bounded list of names.
    (_drive_template(folder_id="short"), "'folder_id' must be a Drive ID"),
    (_drive_template(folder_id=""), "missing required field 'folder_id'"),
    (_drive_template(blanks="name,role"), "'blanks' must be a list"),
    (_drive_template(blanks=["name", ""]), "'blanks' must be a list of non-empty"),
    (_drive_template(blanks=["b"] * 51), "at most 50 blanks"),
    (_drive_template(blanks=["b" * 201]), "at most 200 characters"),
    (_drive_template(drive_id="short"), "'drive_id' must be a Drive ID"),
    (_drive_template(colours=["name"]), "unknown field 'colours'"),
    # A section grant's doc_id is the same Doc as its id: the write names the granted Doc.
    (_drive_section(doc_id="drive-other-0001"), "'doc_id' must be the same Doc as 'id'"),
    # A calendar grant's ID is an address in small letters: it is sent to Google in a URL.
    (_calendar(id="primary"), "'id' must be the calendar's address"),
    (_calendar(id="Team@acme.test"), "'id' must be the calendar's address"),
    (_calendar(id="team@acme.test/../x"), "'id' must be the calendar's address"),
    (_calendar(time_zone="Berlin; now"), "'time_zone' must be a time zone's name"),
    (_calendar(colour="red"), "unknown field 'colour'"),
    (_calendar({"id": "team@acme.test", "name": "Again"}), "granted more than once"),
]


@pytest.mark.parametrize(
    ("change", "fragment"), BAD_DEFINITIONS, ids=lambda v: None if callable(v) else str(v)[:40]
)
def test_a_definition_with_a_stray_key_a_wrong_type_or_a_number_out_of_range_is_refused(
    change, fragment: str
):
    """Fails if a misspelt key reads as 'not set', a bool or a string passes as a number or a
    list, or a number outside its bounds is accepted, or the error does not say where."""
    definition = block()
    change(definition)
    with pytest.raises(ConfigError) as raised:
        parse_agent("it-helper", definition, 1)
    assert fragment in str(raised.value)
    assert "it-helper" in str(raised.value)


def test_an_actions_own_approver_wins_and_nobody_named_leaves_no_trace():
    """Fails if the approver of every change is asked for an action that names its own, or a
    definition without approvers carries the field, which an earlier release refuses."""
    named = block()
    named["approval"] = {"approvers": {"*": "U_DANA", "add_comment": "S_LEADS"}}
    agent = parse_agent("it-helper", named, 1)
    assert agent.approval.approver("create_item") == "U_DANA"
    assert agent.approval.approver("add_comment") == "S_LEADS"
    assert parse_agent("it-helper", agent_definition(agent), 1) == agent

    named["approval"]["approvers"] = {}
    nobody = parse_agent("it-helper", named, 1)
    assert nobody.approval.approver("create_item") == ""
    assert "approvers" not in agent_definition(nobody)["approval"]


def test_the_shipped_agent_files_still_parse():
    """Fails if a tracked agent file would be refused by the strict definition rules."""
    for name in ("agents.yaml", "agents.example.yaml"):
        path = Path(__file__).resolve().parents[2] / "config" / name
        if path.exists():
            assert load_agents_config(path).agents


def _helper(**over) -> dict:
    return {**agents_dict()["agents"]["it-helper"], **over}


@pytest.mark.parametrize("limit", [1, 10])
def test_max_writes_per_turn_round_trips(limit):
    """Fails if the write limit is lost between the definition and the agent."""
    agent = parse_agent("it-helper", _helper(max_writes_per_turn=limit), 1)

    assert agent.max_writes_per_turn == limit
    assert agent_definition(agent)["max_writes_per_turn"] == limit
    assert parse_agent("it-helper", agent_definition(agent), 1) == agent


@pytest.mark.parametrize("bad", [0, 11, -1, 2.5, "3", True, [2]], ids=repr)
def test_max_writes_per_turn_outside_one_to_ten_is_refused(bad):
    """Fails if a limit that is no whole number from 1 to 10 is accepted."""
    with pytest.raises(ConfigError, match="max_writes_per_turn"):
        parse_agent("it-helper", _helper(max_writes_per_turn=bad), 1)


def test_the_assignee_and_nudge_fields_round_trip():
    """Fails if the assignee mapping or the nudge policy is lost between the definition and the agent."""
    definition = block()
    db = definition["grants"]["notion"]["databases"][0]
    db["properties"]["assignee"] = "Assignee"
    db["property_ids"]["assignee"] = "asg1"
    definition["follow_up"] = {**definition["follow_up"], "nudge": False, "max_nudges": 5}

    agent = parse_agent("it-helper", definition, 1)

    grant = agent.grants.notion_databases[0]
    assert (grant.assignee_prop, grant.assignee_prop_id) == ("Assignee", "asg1")
    assert (agent.follow_up.nudge, agent.follow_up.max_nudges) == (False, 5)
    assert parse_agent("it-helper", agent_definition(agent), 1) == agent


@pytest.mark.parametrize(
    ("actions", "strict", "refusal", "kept"),
    [
        (["my_tasks"], True, "is not an action", None),
        (["no_such_action"], True, "is not an action", None),
        (["append_row", "append_row"], True, "more than once", None),
        ("append_row", True, "must be a list", None),
        (["create_item", "append_row"], True, None, {"create_item", "append_row"}),
        ([], True, None, set()),
        (["create_item", "no_such_action"], False, None, {"create_item"}),
    ],
    ids=[
        "not selectable",
        "unknown",
        "repeated",
        "not a list",
        "valid",
        "empty",
        "stored, lenient",
    ],
)
def test_an_actions_list_is_checked_and_a_stored_one_ignores_an_unknown_name(
    actions, strict, refusal, kept
):
    """Fails if an unknown, non-selectable or repeated action is accepted on a write, a valid
    list is refused or lost on the way to the definition, a stored version with a name no
    manifest knows stops loading, or a missing key reads as 'no actions'."""
    if refusal is not None:
        with pytest.raises(ConfigError, match=refusal):
            parse_agent("it-helper", _helper(actions=actions), 1, strict=strict)
        return
    agent = parse_agent("it-helper", _helper(actions=actions), 1, strict=strict)
    assert agent.actions == kept
    assert parse_agent("it-helper", agent_definition(agent), 1) == agent
    legacy = parse_agent("it-helper", _helper(), 1)
    assert legacy.actions is None and "actions" not in agent_definition(legacy)
    assert effective_actions(legacy) == LEGACY_ACTIONS
