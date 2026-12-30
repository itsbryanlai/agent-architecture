import unicodedata

import pytest

from agentos.finding_match import find, old_value

MARCH_7 = old_value("7 March", "2026-03-07")
NO_YEAR = old_value("7 March")
MONTH_FIRST = old_value("3/7", "2026-03-07")
OPEN_ORDER = old_value("3/7")
MARCH_25 = old_value("25 March")
FRIDAY = old_value("next Friday", "2026-03-07", ["7 maart"])
PRICE = old_value("$49")
PLAIN_49 = old_value("49")
TEN_THOUSAND = old_value("10,000")
DAYS_30 = old_value("30 days")
MILLIONS = old_value("1.5 million")


@pytest.mark.parametrize(
    ("value", "text", "found", "strength"),
    [
        # Dates: ISO, numeric, names, lists and ranges
        (NO_YEAR, "Kickoff: 2026-03-07T10:00:00.000+01:00", "2026-03-07", "exact"),
        (MARCH_7, "Kickoff: 2026-03-07T10:00:00.000+01:00", "2026-03-07", "exact"),
        (MARCH_7, "2026-03-07 to 2026-03-14", "2026-03-07", "exact"),
        (MARCH_7, "notes_20260307.pdf", "20260307", "exact"),
        (MARCH_7, "2026. 3. 7.", "2026. 3. 7", "exact"),
        (NO_YEAR, "Termin 7.3.2026", "7.3.2026", "exact"),
        (MARCH_7, "Termin 07.03.2026", "07.03.2026", "exact"),
        (MARCH_7, "Termin 7. 3. 2026", "7. 3. 2026", "exact"),
        (MARCH_7, "am 7.3. geht es los", "7.3.", "exact"),
        (MARCH_7, "am 7.3 geht es los", "7.3", "weak"),
        (MARCH_7, "7.-14.3.2026", "7.-14.3.2026", "exact"),
        (MARCH_7, "Due 7/3", "7/3", "exact"),
        (MARCH_7, "Due 3/7/2026", "3/7/2026", "other_order"),
        (MARCH_7, "26.03.07", "26.03.07", "other_order"),
        (MONTH_FIRST, "Due 3/7", "3/7", "exact"),
        (MONTH_FIRST, "Due 7/3", "7/3", "other_order"),
        (OPEN_ORDER, "Due March 7", "March 7", "other_order"),
        (MARCH_25, "Due 3/25", "3/25", "exact"),
        (MARCH_7, "Launch week 7-14 March", "7-14 March", "exact"),
        (MARCH_7, "open 7–9 March", "7–9 March", "exact"),
        (MARCH_7, "March 5-7", "March 5-7", "exact"),
        (MARCH_7, "7 and 8 March", "7 and 8 March", "exact"),
        (MARCH_7, "March 5, 6 and 7, 2026", "March 5, 6 and 7, 2026", "exact"),
        (MARCH_7, "7-Mar-26", "7-Mar-26", "exact"),
        (MARCH_7, "MARCH 7TH", "MARCH 7TH", "exact"),
        (MARCH_7, "the 7th of March, 2026", "7th of March, 2026", "exact"),
        (MARCH_7, "Q | 7\u00a0March | x", "7\u00a0March", "exact"),
        (MARCH_7, "Room 12 March 7", "March 7", "weak"),
        (MARCH_7, "vom 7. bis 14. März", "7. bis 14. März", "exact"),
        (MARCH_7, "du 7 au 14 mars", "7 au 14 mars", "exact"),
        (MARCH_7, "el 7 de marzo de 2026", "7 de marzo de 2026", "exact"),
        (MARCH_7, "출시일은 3월 7일에 시작", "3월 7일", "exact"),
        (old_value("1月7日"), "发布日期是1月7日开始", "1月7日", "exact"),
        (NO_YEAR, "7 March 2019", "7 March 2019", "exact"),
        (FRIDAY, "due next friday", "next friday", "exact"),
        (FRIDAY, "op 7 maart", "7 maart", "exact"),
        (FRIDAY, "on 7 March", "7 March", "exact"),
        # Numbers
        (PRICE, "Price: $49.00 a month", "$49.00", "exact"),
        (PRICE, "Price: 49 USD", "49 USD", "exact"),
        (PRICE, "Price | 49 |", "49", "weak"),
        (old_value("$49/month"), "$49 a month", "$49", "exact"),
        (old_value("forty-nine dollars", None, ["$49"]), "now $49", "$49", "exact"),
        (PLAIN_49, "Price: 49.0", "49.0", "exact"),
        (PLAIN_49, "weighs 49kg", "49", "weak"),
        (PLAIN_49, "49 500", "49", "weak"),
        (TEN_THOUSAND, "Budget: 10000", "10000", "exact"),
        (TEN_THOUSAND, "Budget: 10.000,00", "10.000,00", "exact"),
        (TEN_THOUSAND, "Budget: 10 000", "10 000", "exact"),
        (TEN_THOUSAND, "Budget: 10'000", "10'000", "exact"),
        (old_value("$10,000"), "budget of $10k", "$10k", "exact"),
        (MILLIONS, "1.500.000", "1.500.000", "exact"),
        (MILLIONS, "$1.5M", "1.5M", "exact"),
        (old_value("5万"), "预算5万元", "5万", "exact"),
        (DAYS_30, "a 30-day trial", "30-day", "exact"),
        (DAYS_30, "30-60 days", "30", "weak"),
        (DAYS_30, "30 working days", "30", "weak"),
        (old_value("10,000 users"), "10000 users", "10000 users", "exact"),
        # Names
        (old_value("Anna"), "Annas Team", "Anna", "weak"),
        (old_value("O'Brien"), "Owner: O’Brien", "O’Brien", "exact"),
        (old_value("김민수"), "담당자는 김민수가 맡는다", "김민수", "exact"),
        (old_value("민수"), "담당자는 김민수가 맡는다", "민수", "weak"),
        (old_value("민수"), "담당자는 민수가 맡는다", "민수", "exact"),
        (old_value("Beijing", None, ["北京"]), "在北京市", "北京", "exact"),
        (old_value("New York"), "New\n  York", "New\n  York", "exact"),
        (old_value("AI"), "the AI team", "AI", "exact"),
    ],
)
def test_the_value_is_found_however_it_is_written(value, text, found, strength):
    """Fails if an ordinary spelling is missed, or shown with other words or another strength."""
    assert [(text[h.start : h.end], h.strength) for h in find(value, text)] == [(found, strength)]


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (MARCH_7, "17 March"),
        (MARCH_7, "7 March 2019"),
        (MARCH_7, "7 March - 14 March 2019"),
        (MARCH_7, "2019年3月7日"),
        (FRIDAY, "7 maart 2019"),
        (MARCH_7, "1 March 7 April"),
        (MARCH_7, "March 5, 7 April"),
        (MARCH_7, "in March 7,500 people came"),
        (MARCH_7, "7 marks"),
        (MARCH_7, "takes 3-7 days"),
        (MARCH_7, "version 7.3 and 1.7.3"),
        (old_value("10 March"), "5 March 10:00"),
        (old_value("1月7日"), "发布日期是11月7日"),
        (PLAIN_49, "49,000 users"),
        (PLAIN_49, "49 000 users"),
        (PLAIN_49, "149, 0.49, 49.5, 49k, 49½ and 10:49"),
        (PRICE, "49 €, $49k and 49 people"),
        (DAYS_30, "30 March, 30 minutes and 30 people"),
        (old_value("5万"), "预算15万元"),
        (old_value("Anna"), "Joanna and Annabelle"),
        (old_value("Version 2"), "Version 2.1 and Version 21"),
    ],
)
def test_another_value_is_not_found(value, text):
    """Fails if a different date, number or name counts as the old value."""
    assert find(value, text) == []


@pytest.mark.parametrize(
    ("raw", "text", "soft_edges", "span"),
    [
        ("Zoë", "ﬁne: " + unicodedata.normalize("NFD", "Zoë") + " K.", [], (5, 9)),
        ("김민수", unicodedata.normalize("NFD", "김민수") + "가", [], (0, 8)),
        ("10,000", "\u200b… １０，０００ x", [], (3, 9)),
        ("7 March", "x  7 \t March", [], (3, 12)),
        ("7 March", "open 7 Marchand more", [12], (5, 12)),
        ("7 March", "room 17 March", [6], (6, 13)),
        ("49", "4900 users", [2], (0, 2)),
        ("New York", "in NewYork", [6], (3, 10)),
        ("7 March", "on 7 March", [6], (3, 10)),
    ],
)
def test_a_hit_points_at_the_original_words(raw, text, soft_edges, span):
    """Fails if a position is one of the normalised text, or a cut hides a value or doubles it."""
    assert [(h.start, h.end) for h in find(old_value(raw), text, soft_edges)] == [span]


@pytest.mark.parametrize(
    ("raw", "given_date", "spellings", "text", "found"),
    [
        ("7 March", "2026-03-08", ["8 March", "March", "2026"], "8 March 2026, 9 March", []),
        ("7 March", "2026-13-45", [None, 5, ""], "7 March", ["7 March"]),
        ("next Friday", "2026-02-30", None, "30 Feb, next Friday", ["next Friday"]),
        ("$49", "2026-03-07", ["$59", "the old price"], "$59 7 March, old price", []),
        ("Anna", None, ["An", "x" * 5000, "Anne"], "An Anne", ["Anne"]),
        ("Bangkok", None, ["กท", "北a", "京"], "กท 北a 京", []),
        ("March 2026", "2026-03-01", [], "1 March, March 2026", ["March 2026"]),
    ],
)
def test_what_a_model_gave_wrong_is_dropped(raw, given_date, spellings, text, found):
    """Fails if a date or spelling that is broken, too short or for another value is searched."""
    hits = find(old_value(raw, given_date, spellings), text)
    assert [text[h.start : h.end] for h in hits] == found


@pytest.mark.parametrize("raw", [None, 7, "", " - ", "x" * 5000])
def test_nothing_to_look_for_is_no_value(raw):
    """Fails if an empty or unusable old value raises, or becomes a value that hits everywhere."""
    assert old_value(raw, None, ["ignored"]) is None
