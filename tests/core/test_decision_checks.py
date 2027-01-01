"""A check on an example, without I/O: its links, its score, why a document was missed, and when a
result no longer counts."""

import pytest

from agentos import decision_checks as checks
from agentos import rollout_store as rows
from agentos.decision_checks import (
    CaseOutcome,
    DecisionCase,
    DecisionRun,
    ExpectedPlace,
    is_old,
    place_of_link,
    score,
    text_sha256,
    why_missed,
)
from agentos.rollout_activities import MOVED, NOT_GRANTED, SOURCE_OFF
from agentos.rollout_store import ListRead, RolloutPage

ITEM, LIST = "a" * 32, "b" * 32
DASHED = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
FILE = "1AbC_def-GHI234567"
GOOGLE = "https://docs.google.com"


@pytest.mark.parametrize(
    ("link", "key", "list_id"),
    [
        (f"https://www.notion.so/acme/Launch-plan-{ITEM}", f"notion:{ITEM}", ""),
        (f"  https://acme.notion.site/{DASHED}#{LIST} ", f"notion:{ITEM}", ""),
        (f"https://www.notion.so/acme/{LIST}?v={'c' * 32}&p={ITEM}&pm=s", f"notion:{ITEM}", LIST),
        (f"https://www.notion.so/acme/{LIST}?v={'c' * 32}", None, ""),
        (f"{GOOGLE}/document/d/{FILE}/edit#heading=h.1", f"drive:{FILE}", ""),
        (f"docs.google.com/document/u/0/d/{FILE}/edit", f"drive:{FILE}", ""),
        (f"{GOOGLE}/a/acme.test/spreadsheets/d/{FILE}/edit?gid=0", f"drive:{FILE}", ""),
        (f"https://drive.google.com/open?id={FILE}", f"drive:{FILE}", ""),
        (f"https://drive.google.com/drive/u/0/folders/{FILE}", None, ""),
        (f"{GOOGLE}/document/d/e/2PACX-1vAbCdEf/pub", None, ""),
        (f"https://notion.so.evil.test/{ITEM}", None, ""),
        (f"javascript://www.notion.so/{ITEM}", None, ""),
        (ITEM, None, ""),
        ("the launch plan", None, ""),
        ("https://[", None, ""),
        ("", None, ""),
    ],
)
def test_a_link_names_the_document_it_opens(link, key, list_id):
    """Fails if an item opened in a list counts as the list, an account number or an anchor hides
    the document, or something that is no document is taken for one."""
    place = place_of_link(link)

    assert (place and place.key) == key
    assert place is None or place.list_id == list_id


def places(count: int) -> list[ExpectedPlace]:
    return [ExpectedPlace("notion", str(n), "") for n in range(count)]


def outcome(*listed: object, code: str = checks.CHECKED, **more) -> CaseOutcome:
    return CaseOutcome(
        text_sha256("d"), code, listed=tuple(f"notion:{name}" for name in listed), **more
    )


@pytest.mark.parametrize(
    ("expected", "result", "counts", "verdict"),
    [
        (10, outcome(*range(9)), (9, 1, 0), checks.PASSED),
        (9, outcome(*range(8)), (8, 1, 0), checks.NOT_PASSED),
        (4, outcome(*range(4), "x"), (4, 0, 1), checks.PASSED),
        (3, outcome(*range(3), "x"), (3, 0, 1), checks.NOT_PASSED),
        (1, outcome(not_judged=("notion:0",)), (0, 1, 0), checks.NOT_PASSED),
        (1, outcome(0, cut=("cap",)), (1, 0, 0), checks.UNFINISHED),
        (1, outcome(code=checks.UNCLEAR), (0, 1, 0), ""),
    ],
    ids=["9 of 10", "8 of 9", "1 in 5", "1 in 4", "nobody judged it", "cut", "no search"],
)
def test_a_score_passes_at_nine_in_ten_found_and_one_in_five_others(
    expected, result, counts, verdict
):
    """Fails if a border moves, a document nobody judged counts as found, or a search that was
    cut short passes."""
    scored = score(places(expected), result)

    assert (len(scored.found), len(scored.missed), len(scored.also)) == counts
    assert scored.verdict == verdict


def page(state: str, reason: str = "") -> RolloutPage:
    return RolloutPage("notion", ITEM, state=state, reason=reason)


WHOLE = {LIST: ListRead("read", rows=5)}
LONG = {LIST: ListRead("read", rows=900, beyond=700)}
UNREAD = {LIST: ListRead("off", SOURCE_OFF)}


@pytest.mark.parametrize(
    ("row", "verdicts", "more", "reason"),
    [
        (page(rows.UNOPENED, MOVED), (), {}, MOVED),
        (page(rows.NOT_SEARCHED, SOURCE_OFF), (), {}, SOURCE_OFF),
        (page(rows.NO_MATCH), (), {}, checks.VALUE_GONE),
        (page(rows.SEARCHED), (), {}, checks.VALUE_GONE),
        (page(rows.JUDGED), ("leave",), {}, checks.LEFT),
        (page(rows.JUDGED), ("leave", "not_judged"), {}, checks.NOBODY_JUDGED),
        (page(rows.TO_JUDGE), (), {}, checks.NOBODY_JUDGED),
        (page(rows.JUDGED), (), {"may_read": False}, NOT_GRANTED),
        (page(rows.PAST_LIMIT), (), {}, checks.NOT_REACHED),
        (page(rows.TO_OPEN), (), {}, checks.NOT_REACHED),
        (page(rows.TO_SEARCH), (), {}, checks.NOT_REACHED),
        (None, (), {"indexed": True}, checks.NO_MATCH),
        (None, (), {"source_off": True}, SOURCE_OFF),
        (None, (), {"lists": WHOLE, "list_id": LIST}, checks.LIST_READ),
        (None, (), {"lists": UNREAD, "list_id": LIST}, checks.NOT_READ),
        (None, (), {"lists": LONG}, checks.MAYBE_IN_LIST),
        (None, (), {"lists": WHOLE}, checks.NOT_READ),
        (None, (), {}, checks.NOT_READ),
    ],
)
def test_a_missed_document_says_why_from_the_records(row, verdicts, more, reason):
    """Fails if a creator is told something else than what became of the document."""
    place = ExpectedPlace("notion", ITEM, "", more.pop("list_id", ""))

    assert why_missed(place, row, verdicts, **more) == reason
    assert checks.MISSED_TEXT[reason]


@pytest.mark.parametrize(
    ("decision", "expected", "definition", "result", "old"),
    [
        ("d", 1, "same", outcome(0), False),
        ("d", 1, "same", outcome(missed={"notion:0": "left"}), False),
        ("d", 1, "changed", outcome(0), True),
        ("other words", 1, "same", outcome(0), True),
        ("d", 2, "same", outcome(0), True),
        ("d", 1, "same", outcome(code=checks.UNCLEAR), False),
        ("d", 1, "changed", None, False),
    ],
    ids=["listed", "missed", "draft", "words", "a new place", "unclear", "never checked"],
)
def test_a_result_is_old_when_what_it_was_for_changed(decision, expected, definition, result, old):
    """Fails if an admin is shown a score for another draft, text or list of places as if it
    were for this one, or is warned of a change that never was."""
    case = DecisionCase("t", "aa", 1, "c1", decision, tuple(places(expected)))
    results = {} if result is None else {"c1": result}
    run = DecisionRun("t", "r", "aa", 1, "u", "same", ("c1",), results=results)

    assert is_old(case, run, definition) is old
