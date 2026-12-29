"""Which agents an agent may ask, and what its definition holds of them."""

import pytest

from agentos.config import ConfigError, agent_definition, parse_agent, parse_agents_config
from agentos.partners import why_not
from tests.conftest import agents_dict
from tests.helpers.partners import OPEN, agent_block, handbook

GUESTS = OPEN | {"guests": True}
FEW = {"dm": {"user_groups": ["S0123ABCD"]}}
CHANNEL = {"channels": ["C_IT"]}
LIMITED = "Handbook can't be asked: that takes an agent set to answer everybody by direct message."
NO_GUESTS = "Handbook doesn't answer guests, and Desk does, so it can't be asked."


@pytest.mark.parametrize(
    ("asking", "asked", "said"),
    [
        (OPEN, OPEN, ""),
        (None, OPEN, ""),
        (FEW, OPEN, ""),
        (CHANNEL, OPEN, ""),
        (OPEN, OPEN | CHANNEL, ""),
        (OPEN, None, LIMITED),
        (None, None, LIMITED),
        (OPEN, FEW, LIMITED),
        (FEW, FEW, LIMITED),
        (OPEN, CHANNEL, LIMITED),
        (CHANNEL, CHANNEL, LIMITED),
        (GUESTS, OPEN, NO_GUESTS),
        (CHANNEL | {"guests": True}, OPEN, NO_GUESTS),
        (GUESTS, GUESTS, ""),
        (OPEN, GUESTS, ""),
        (GUESTS, FEW | {"guests": True}, LIMITED),
    ],
)
def test_an_agent_is_asked_only_where_everybody_who_asks_could_ask_it(asking, asked, said):
    """Fails if somebody could get through one agent the answers of another they may not use
    themselves, or an agent open to all of them can't be asked."""
    config = parse_agents_config(agents_dict())
    desk = parse_agent("desk", agent_block("Desk", audience=asking), 1)
    published = {"handbook": parse_agent("handbook", handbook(audience=asked), 1), "desk": desk}

    assert why_not(desk, "handbook", config, published) == said


@pytest.mark.parametrize(
    ("published", "said"),
    [
        ({}, "There is no agent 'handbook' that is on and can be asked."),
        (
            {"handbook": parse_agent("handbook", agent_block("Handbook"), 1)},
            "Handbook doesn't say what it is for, so it can't be asked.",
        ),
    ],
    ids=["not on", "no description"],
)
def test_an_agent_that_is_not_on_or_says_nothing_of_itself_is_not_asked(published, said):
    """Fails if an agent that nobody turned on, or that nobody can know the use of, is asked."""
    config = parse_agents_config(agents_dict())
    desk = parse_agent("desk", agent_block("Desk"), 1)

    assert why_not(desk, "handbook", config, published) == said


@pytest.mark.parametrize(
    ("partners", "said"),
    [
        (["aa", "bb", "cc", "dd", "ee"], None),
        (["aa", "bb", "cc", "dd", "ee", "ff"], "at most 5"),
        (["aa", "aa"], "more than once"),
        (["desk"], "can't ask itself"),
        (["Not an ID"], "Not an ID"),
        ("handbook", "partners"),
    ],
)
def test_the_agents_a_definition_names_are_checked(partners, said):
    """Fails if a definition with too many, repeated or malformed agents, or itself, is read, or
    one it may hold is lost when it is written again."""
    block = agent_block("Desk", partners=partners)
    if said is None:
        assert agent_definition(parse_agent("desk", block, 1))["partners"] == partners
    else:
        with pytest.raises(ConfigError, match=said):
            parse_agent("desk", block, 1)


def test_the_agents_file_can_not_let_an_agent_ask():
    """Fails if the file, which is published with no review, gives an agent this access."""
    raw = agents_dict()
    raw["agents"]["it-helper"]["partners"] = ["handbook"]

    with pytest.raises(ConfigError, match="in the console"):
        parse_agents_config(raw)
