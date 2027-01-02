"""Which signals make a finding that is listed, and in which order."""

from datetime import UTC, datetime, timedelta

import pytest

from agentos.findings import FIXED, NOT_A_PROBLEM, Mark, Signal, Signals, open_findings

CLOSED_AT = datetime(2026, 12, 14, tzinfo=UTC)


def signals(kind: str, subject: str, count: int, at: datetime) -> list[Signal]:
    return [Signal(kind, subject, f"{at}:{n}", at, 1) for n in range(count)]


@pytest.mark.parametrize(
    ("before", "after", "mark", "listed"),
    [
        (4, 0, Mark(), []),
        (5, 0, Mark(), [5]),
        (5, 4, Mark(closed_why=FIXED, closed_count=5, closed_at=CLOSED_AT), []),
        (5, 5, Mark(closed_why=FIXED, closed_count=5, closed_at=CLOSED_AT), [5]),
        (5, 4, Mark(closed_why=NOT_A_PROBLEM, closed_count=5, closed_at=CLOSED_AT), []),
        (5, 5, Mark(closed_why=NOT_A_PROBLEM, closed_count=5, closed_at=CLOSED_AT), [10]),
        (5, 0, Mark(told_count=5, told_at=CLOSED_AT), [5]),
    ],
    ids=[
        "too few",
        "enough",
        "fixed and rare since",
        "fixed and back",
        "no problem",
        "no problem but doubled",
        "told stays listed",
    ],
)
def test_a_finding_is_listed_while_it_is_frequent_and_not_closed(before, after, mark, listed):
    """Fails if the page lists something rare or closed, or hides what came back."""
    day = timedelta(days=1)
    items = signals("no_answer", "", before, CLOSED_AT - day)
    items += signals("no_answer", "", after, CLOSED_AT + day)

    found = open_findings(Signals(tuple(items)), {("no_answer", ""): mark})

    assert [f.count for f in found] == listed


def test_an_edited_card_comes_first_and_then_the_most_frequent():
    """Fails if a frequent failure hides the finding that already holds the right answer."""
    items = signals("voted_down", "", 6, CLOSED_AT) + signals("no_answer", "", 9, CLOSED_AT)
    items += signals("card_edited", "create_item:title", 5, CLOSED_AT)

    found = open_findings(Signals(tuple(items)), {})

    assert [f.kind for f in found] == ["card_edited", "no_answer", "voted_down"]
