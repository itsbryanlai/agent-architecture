"""Finds an old value (a date, a number or a name) in text, however people write it.

Pure and synchronous: no I/O. The old value comes from people and from a model and the text from
documents, so nothing here raises on what they hold: what cannot be used is dropped. Every pattern
is bounded, so the time grows with the length of the text whatever the text is.
"""

import re
import unicodedata
from bisect import bisect_right
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal
from enum import StrEnum

MAX_SPELLING = 300
MAX_SPELLINGS = 20
MIN_SPELLING = 3
SHORT_ENDING = 3
# Text on each side of a doubtful edge that is looked at again: longer than any match.
_NEAR_EDGE = MAX_SPELLING + 100


class Strength(StrEnum):
    EXACT = "exact"
    WEAK = "weak"  # the value with a short ending, or in a form that can mean something else
    OTHER_ORDER = "other_order"  # a date that is the value only with day and month swapped


_RANK = {Strength.EXACT: 0, Strength.WEAK: 1, Strength.OTHER_ORDER: 2}


@dataclass(frozen=True)
class Hit:
    """`text[start:end]` are the words as the document has them."""

    start: int
    end: int
    strength: Strength


@dataclass(frozen=True)
class DateValue:
    day: int
    month: int
    year: int | None = None
    month_first: bool = False  # the people who wrote the value write 3/7 for 7 March
    guessed: bool = False  # written as 3/7 and nothing says which number is the day


@dataclass(frozen=True)
class NumberValue:
    amounts: frozenset[Decimal]  # more than one when the separator leaves it open: 1.234
    unit: str | None = None  # a key of `_UNITS`, or the word itself


@dataclass(frozen=True)
class OldValue:
    """Built by `old_value` only. `words` are folded; with a date or number they are what it cannot
    express, such as "next Friday" or a month name in another language."""

    core: DateValue | NumberValue | None
    words: tuple[str, ...]


# --- One form of the text, with the way back to the original ---------------------------------

_SAME = {c: "'" for c in "‘’‚‛′ʼʻ`´"} | {c: '"' for c in "“”„‟″«»"}
_SAME |= {c: "-" for c in "‐‑‒–—―−⁃"} | {"〜": "~"}
_KEPT = ("<super>", "<sub>", "<fraction>", "<circle>")  # a footnote mark is not part of a number
_MAX_MARKS = 30  # marks on one letter; more is no writing, and sorting them would be slow


@dataclass(frozen=True)
class _Folded:
    text: str
    starts: list[int]
    ends: list[int]

    def hit(self, start: int, end: int, strength: Strength) -> Hit:
        return Hit(self.starts[start], self.ends[end - 1], strength)


def _joins_previous(c: str) -> bool:
    return (
        unicodedata.category(c)[0] == "M"
        or "\u1160" <= c <= "\u11ff"  # the later parts of a decomposed Hangul syllable
        or c in "\uff9e\uff9f"  # half-width kana voice marks
    )


def _fold_cluster(cluster: str) -> str:
    if cluster.isdecimal():
        return "".join(str(unicodedata.decimal(c)) for c in cluster)
    if unicodedata.decomposition(cluster[0]).startswith(_KEPT):
        return cluster
    folded = unicodedata.normalize("NFKC", cluster)
    folded = unicodedata.normalize("NFKC", folded.casefold()).replace("i\u0307", "i")
    return "".join(
        _SAME.get(c, c) for c in folded if unicodedata.category(c) != "Cf" and not _is_selector(c)
    )


def _is_selector(c: str) -> bool:
    return "\ufe00" <= c <= "\ufe0f"


def _fold(text: str) -> _Folded:
    """NFKC, case folding, one form of quotes and dashes; white space as one space or line break."""
    out: list[str] = []
    starts: list[int] = []
    ends: list[int] = []
    known: dict[str, str] = {}
    i, size = 0, len(text)
    while i < size:
        start, c = i, text[i]
        i += 1
        if c.isspace():
            while i < size and text[i].isspace():
                i += 1
            folded = "\n" if "\n" in text[start:i] or "\r" in text[start:i] else " "
        elif c.isascii() and (i == size or text[i].isascii()):
            folded = "'" if c == "`" else c.lower()
        else:
            while i < size and i - start <= _MAX_MARKS and _joins_previous(text[i]):
                i += 1
            cluster = text[start:i]
            if cluster not in known:
                known[cluster] = _fold_cluster(cluster)
            folded = known[cluster]
        for f in folded:
            out.append(f)
            starts.append(start)
            ends.append(i)
    return _Folded("".join(out), starts, ends)


# --- Edges -----------------------------------------------------------------------------------

# Scripts written without spaces, and Hangul, where particles follow the word directly.
_UNSPACED = (
    "\u0e00-\u0eff\u1000-\u109f\u1100-\u11ff\u1780-\u17ff\u3005-\u3007\u3040-\u30ff\u3100-\u318f"
    "\u31f0-\u31ff\u3400-\u4dbf\u4e00-\u9fff\uac00-\ud7ff\uf900-\ufaff\U00020000-\U0003ffff"
)
_LETTER = r"[^\W\d_]"
_SPACED_LETTER = rf"(?![{_UNSPACED}]){_LETTER}"
_unspaced = re.compile(f"[{_UNSPACED}]").match
_hangul = re.compile("[\uac00-\ud7a3]").match
# Two characters are a whole name in Chinese, Japanese and Korean.
_short_name = re.compile(
    "[\u3005-\u3007\u3040-\u30ff\u31f0-\u31ff\u3400-\u4dbf\u4e00-\u9fff\uac00-\ud7a3"
    "\uf900-\ufaff\U00020000-\U0003ffff]{2}"
).fullmatch


def _digit(c: str) -> bool:
    return "0" <= c <= "9"  # false for "", which stands for the start or end of the text


def _letter(c: str) -> bool:
    return c != "" and (c.isalpha() or unicodedata.category(c)[0] == "M")


def _spaced_letter(c: str) -> bool:
    return _letter(c) and not _unspaced(c)


def _touch(a: str, b: str) -> bool:
    """Two letters that would make one word."""
    return _spaced_letter(a) and _spaced_letter(b)


def _short_ending(text: str, at: int) -> bool:
    return not all(_letter(c) for c in text[at : at + SHORT_ENDING + 1].ljust(SHORT_ENDING + 1))


def _word_edges(text: str, start: int, end: int) -> Strength | None:
    first, last = text[start], text[end - 1]
    before, after = text[start - 1 : start], text[end : end + 1]
    if _digit(first) and (
        _digit(before) or (before in (".", ",") and _digit(text[max(start - 2, 0) : start - 1]))
    ):
        return None
    if _digit(last) and (
        _digit(after) or (after in (".", ",") and _digit(text[end + 1 : end + 2]))
    ):
        return None
    if _touch(before, first):
        return None
    if _touch(last, after):
        return Strength.WEAK if _short_ending(text, end) else None
    if (_letter(last) and _digit(after)) or (_digit(last) and _spaced_letter(after)):
        return Strength.WEAK
    if _hangul(before) and _hangul(first):
        return Strength.WEAK  # can be the end of a longer name: 민수 in 김민수
    return Strength.EXACT


# --- Dates -----------------------------------------------------------------------------------

_MONTH_NAMES = (
    "january jan januar jänner jaenner janvier janv enero ene",
    "february feb febr februar feber février fevrier févr fevr fév fev febrero",
    "march mar märz maerz mär mrz mars marzo",
    "april apr avril avr abril abr",
    "may mai mayo",
    "june jun juni juin junio",
    "july jul juli juillet juil julio",
    "august aug août aout agosto ago",
    "september sept sep septembre septiembre setiembre",
    "october oct oktober okt octobre octubre",
    "november nov novembre noviembre",
    "december dec dezember dez décembre decembre déc diciembre dic",
)
_MONTHS = {name: n for n, names in enumerate(_MONTH_NAMES, 1) for name in names.split()}
_WEEKDAY_NAMES = (
    "monday mon tuesday tue tues wednesday wed thursday thu thur thurs friday fri saturday sat "
    "sunday sun montag dienstag mittwoch donnerstag freitag samstag sonnabend sonntag mo di mi do "
    "fr sa so lundi mardi mercredi jeudi vendredi samedi dimanche lunes martes miércoles miercoles "
    "jueves viernes sábado sabado domingo"
)
_WEEKDAYS = _WEEKDAY_NAMES.split()


def _any(words: Iterable[str]) -> str:
    return "(?:" + "|".join(sorted(words, key=len, reverse=True)) + ")"


_MON = rf"{_any(_MONTHS)}(?!{_SPACED_LETTER})"
_YEAR = r"(?:19|20)[0-9]{2}(?![0-9])"
_DAY = r"(?<![0-9])[0-9]{1,2}(?![0-9])"
_ORDINAL = r"(?:(?:st|nd|rd|th|er|[ºª°])(?![a-z]))?"
_LINK_NAMES = "and or to through thru until till und oder bis et ou au à y o al a"
_LINK = _any(_LINK_NAMES.split())  # between two days, or two dates
_BETWEEN = rf"(?: ?[,~&+/-] ?(?:{_LINK} )?| {_LINK} )(?:the )?"
_DAYS = rf"{_DAY}{_ORDINAL}\.?(?:{_BETWEEN}{_DAY}{_ORDINAL}\.?){{0,7}}"
_MONTH_FIRST = (
    rf"(?:(?P<year_before>(?<![0-9]){_YEAR})[ ,./-]{{1,2}})?"
    rf"(?<!{_SPACED_LETTER})(?P<month_a>{_MON})\.?[\s/-]? ?(?:the )?(?P<days_a>{_DAYS})"
)
_NAMED = re.compile(
    rf"(?<![0-9][.:])(?P<days_b>{_DAYS})\s?(?:(?:of|de)\s|[/-] ?)?(?P<month_b>{_MON})"
    rf"|{_MONTH_FIRST}"
)
_named_month_first = re.compile(_MONTH_FIRST).match
_one_day = re.compile(rf"[0-9]{{1,2}}{_ORDINAL}")
_month_follows = re.compile(rf"\.? ?(?:(?:of|de) |[/-] ?)?{_MON}").match
_year_after = re.compile(
    rf"\.?(?: ?[,./-] ?| )?(?:(?:de|del|of) )?(?P<long>{_YEAR})"
    r"|\.? ?'(?P<short>[0-9]{2})(?![0-9])|(?P<joint>[./-])(?P<joined>[0-9]{2})(?![0-9])"
).match
# After a day: a time, a decimal, thousands or a percentage, so the number was no day.
_no_day = re.compile(r"[.:][0-9]|,[0-9]{3}(?![0-9])| ?%").match

_ISO = re.compile(
    r"(?<![0-9])(?P<y>(?:19|20)[0-9]{2})(?:(?P<sep>[./-]) ?(?P<m>[0-9]{1,2})(?P=sep) ?"
    r"(?P<d>[0-9]{1,2})|(?P<m2>[0-9]{2})(?P<d2>[0-9]{2}))(?![0-9])"
)
_EAST_ASIAN = re.compile(
    r"(?:(?P<y>(?<![0-9])[0-9]{4}) ?[年년] ?)?(?<![0-9])(?P<m>[0-9]{1,2}) ?[月월] ?"
    r"(?P<days>[0-9]{1,2} ?[日号號일]?(?: ?[-~、,・和及と至到/] ?[0-9]{1,2} ?[日号號일]?){0,7})"
    r"(?<=[日号號일])"
)
_NUMERIC = re.compile(
    r"(?<![0-9])(?<![0-9][.,:])(?:(?P<from>[0-9]{1,2})(?:-|\. ?(?:[-/&]|und|bis) ?))?"
    r"(?:(?P<a>[0-9]{1,2}) ?(?P<sep>[./]) ?(?P<b>[0-9]{1,2}) ?(?P=sep) ?(?P<y>"
    + _YEAR
    + r")|(?P<a2>[0-9]{1,2})(?P<sep2>[./-])(?P<b2>[0-9]{1,2})(?![0-9])"
    r"(?:(?P=sep2)(?P<y2>" + _YEAR + r"|[0-9]{2}(?![0-9])))?)"
)
_to_day = re.compile(r" ?- ?([0-9]{1,2})(?![0-9]|[./:-][0-9])").match
_link_only = re.compile(rf"\.? ?(?:[-~]|{_LINK}) ?(?:the )?").fullmatch
_no_date_before = re.compile(r"(?:[$€£¥#]|\bv|\bversion) ?$").search
_no_date_after = re.compile(r" ?[%$€£¥]").match


class _Style(StrEnum):
    CLEAR = "clear"  # a month name, or the year first
    DOTTED = "dotted"  # day first by custom
    PLAIN = "plain"  # 3/7 or 3-7: either order


@dataclass(frozen=True)
class _Written:
    """A date as the text has it. For all-number dates `day` is the first number."""

    start: int
    end: int
    day: int
    month: int
    year: int | None
    style: _Style
    doubtful: bool = False


def _is_date(day: int, month: int) -> bool:
    if not 1 <= month <= 12:
        return False
    return 1 <= day <= (29 if month == 2 else 30 if month in (4, 6, 9, 11) else 31)


def _named_dates(text: str) -> Iterator[_Written]:
    at = 0
    while m := _NAMED.search(text, at):
        at = m.end()
        if m["month_b"]:
            month = _MONTHS[m["month_b"]]
            days = [d.span() for d in _one_day.finditer(text, *m.span("days_b"))]
            joint = text[days[-1][1] : m.start("month_b")].strip()
            end, year = _read_year(text, m.end(), joint)
            for start, _ in days:
                yield _Written(start, end, _number(text, start), month, year, _Style.CLEAR)
            other = None if year else _named_month_first(text, m.start("month_b"))
            if other:  # "Room 12 March 7": the month can belong to either number
                start, stop = _one_day.match(text, other.start("days_a")).span()
                if not (_no_day(text, stop) or _month_follows(text, stop)):
                    day = _number(text, start)
                    yield _Written(other.start(), stop, day, month, None, _Style.CLEAR, True)
            at = end
            continue
        days = [d.span() for d in _one_day.finditer(text, *m.span("days_a"))]
        if len(days) > 1 and _month_follows(text, days[-1][1]):
            at = days.pop()[0]  # "March 5, 7 April"
        usable = next((n for n, (_, e) in enumerate(days) if _no_day(text, e)), len(days))
        if usable < len(days):
            at = max(m.end("month_a"), days[usable][0])
            days = days[:usable]
        if not days:
            continue
        joint = text[m.end("month_a") : days[0][0]].strip()
        end, year = _read_year(text, days[-1][1], joint)
        at = max(at, end)
        year = year or (int(m["year_before"]) if m["year_before"] else None)
        for n, (start, stop) in enumerate(days):
            stop = end if n == len(days) - 1 else stop
            month = _MONTHS[m["month_a"]]
            yield _Written(m.start(), stop, _number(text, start), month, year, _Style.CLEAR)


def _number(text: str, at: int) -> int:
    return int(text[at : at + 2]) if _digit(text[at + 1 : at + 2]) else int(text[at])


def _read_year(text: str, at: int, joint: str) -> tuple[int, int | None]:
    """A year of two digits only as '26, or joined as the month is: 7-Mar-26."""
    m = _year_after(text, at)
    if m and m["long"]:
        return m.end(), int(m["long"])
    if m and m["short"]:
        return m.end(), 2000 + int(m["short"])
    if m and joint and m["joint"] == joint[-1]:
        return m.end(), 2000 + int(m["joined"])
    return at, None


def _numeric_dates(text: str) -> Iterator[_Written]:
    for m in _NUMERIC.finditer(text):
        a, b = m["a"] or m["a2"], m["b"] or m["b2"]
        sep, written = m["sep"] or m["sep2"], m["y"] or m["y2"]
        start, end = m.start("a") if m["a"] else m.start("a2"), m.end()
        before = text[max(m.start() - 2, 0) : m.start()]
        if (len(before) == 2 and _digit(before[0]) and before[1] == sep) or (
            text[end : end + 1] in (".", sep) and _digit(text[end + 1 : end + 2])
        ):
            continue  # part of a longer number, such as a version or an address
        year = int(written) + (2000 if len(written) == 2 else 0) if written else None
        style = _Style.DOTTED if sep == "." else _Style.PLAIN
        doubtful = False
        if not year:
            if sep == "/":
                if (a, b) == ("24", "7"):
                    continue
            elif sep == "-":
                doubtful = not (len(a) == len(b) == 2 and "0" in (a[0], b[0]))
            elif text[end : end + 1] == ".":
                end += 1
            elif _no_date_before(text[max(start - 10, 0) : start]) or _no_date_after(text, end):
                continue
            else:
                doubtful = a[0] != "0"
        found = _Written(start, end, int(a), int(b), year, style, doubtful)
        yield found
        if m["from"] and not (sep == "-" and not year):
            yield replace(found, start=m.start("from"), day=int(m["from"]))
        until = _to_day(text, end) if sep == "/" and not year else None
        if until:  # 3/5-7: the month first
            yield replace(found, end=until.end(), month=int(until[1]))


def _written_dates(text: str) -> list[_Written]:
    found = [*_named_dates(text), *_numeric_dates(text)]
    for m in _ISO.finditer(text):
        month, day = int(m["m"] or m["m2"]), int(m["d"] or m["d2"])
        found.append(_Written(m.start(), m.end(), day, month, int(m["y"]), _Style.CLEAR))
    for m in _EAST_ASIAN.finditer(text):
        year = int(m["y"]) if m["y"] else None
        for d in re.finditer(r"([0-9]{1,2})(?: ?[日号號일])?", m["days"]):
            end = m.start("days") + d.end()
            found.append(_Written(m.start(), end, int(d[1]), int(m["m"]), year, _Style.CLEAR))
    found.sort(key=lambda w: (w.start, w.end))
    # "7 March - 14 March 2019": the year is written once, for both.
    for n in range(len(found) - 2, -1, -1):
        this, then = found[n], found[n + 1]
        if this.year is None and then.year and then.start - this.end in range(1, 16):
            rising = (this.month, this.day) <= (then.month, then.day)
            if rising and _link_only(text, this.end, then.start):
                found[n] = replace(this, year=then.year)
    return found


def _date_strength(value: DateValue, w: _Written) -> Strength | None:
    wanted = (value.day, value.month)
    as_written, swapped = (w.day, w.month), (w.month, w.day)
    if w.style is not _Style.CLEAR and value.year and w.year and w.year != value.year:
        # 26.3.7: the year first, in two digits
        year_first = (w.year - 2000, w.month, w.day + 2000) == (value.day, value.month, value.year)
        return Strength.OTHER_ORDER if year_first else None
    if value.year and w.year and w.year != value.year:
        return None
    if w.style is _Style.CLEAR:
        if wanted == as_written and not value.guessed:
            return Strength.WEAK if w.doubtful else Strength.EXACT
        return Strength.OTHER_ORDER if value.guessed and wanted in (as_written, swapped) else None
    likely, other = as_written, swapped
    if value.month_first and w.style is _Style.PLAIN:
        likely, other = other, likely
    if wanted == likely or (wanted == other and not _is_date(*likely)):
        return Strength.WEAK if w.doubtful else Strength.EXACT
    return Strength.OTHER_ORDER if wanted == other and not w.doubtful else None


# --- Numbers ---------------------------------------------------------------------------------

_CURRENCY_NAMES = {
    "$": "$ usd dollar dollars dólar dólares 달러 美元 ドル",
    "€": "€ eur euro euros 유로 欧元 ユーロ",
    "£": "£ gbp pound pounds",
    "¥": "¥ jpy cny rmb yen yuan 円 元 圓",
    "₩": "₩ krw won 원",
    "₹": "₹ inr rupee rupees rs",
    "chf": "chf franken",
    "kr": "kr sek nok dkk",
    "zł": "zł pln",
    "cad": "cad",
    "aud": "aud",
    "nzd": "nzd",
    "sgd": "sgd",
    "hkd": "hkd",
    "brl": "brl",
}
_OTHER_NAMES = {
    "%": "% percent pct prozent",
    "second": "s sec secs second seconds sekunde sekunden seconde secondes segundo segundos 秒 초",
    "minute": "min mins minute minutes minuten minuto minutos 分钟 分 분",
    "hour": "h hr hrs hour hours stunde stunden std heure heures hora horas 小时 時間 시간",
    "day": "d day days tag tage tagen jour jours día días dia dias 天 日 일",
    "week": "week weeks wk wks woche wochen semaine semaines semana semanas 周 週間 주",
    "month": "month months monat monate monaten mois mes meses 个月 か月 ヶ月 개월",
    "year": "year years yr yrs jahr jahre jahren ans année années año años 年 년",
    "kb": "kb",
    "mb": "mb",
    "gb": "gb",
    "tb": "tb",
    "mg": "mg",
    "g": "g",
    "kg": "kg kilo kilos",
    "t": "t",
    "lb": "lb lbs",
    "oz": "oz",
    "mm": "mm",
    "cm": "cm",
    "m": "m",
    "km": "km",
    "mile": "mi mile miles",
    "ft": "ft feet",
    "ml": "ml",
    "l": "l",
    "°c": "°c",
    "°f": "°f",
}
_CURRENCIES = {name: unit for unit, names in _CURRENCY_NAMES.items() for name in names.split()}
_UNITS = _CURRENCIES | {n: unit for unit, names in _OTHER_NAMES.items() for n in names.split()}
_TIMES = {
    "k": 10**3,
    "tsd": 10**3,
    "thousand": 10**3,
    "tausend": 10**3,
    "m": 10**6,
    "mn": 10**6,
    "mio": 10**6,
    "million": 10**6,
    "millions": 10**6,
    "millionen": 10**6,
    "millón": 10**6,
    "millones": 10**6,
    "b": 10**9,
    "bn": 10**9,
    "billion": 10**9,
    "billions": 10**9,
    "mrd": 10**9,
    "milliarde": 10**9,
    "milliarden": 10**9,
    "milliard": 10**9,
    "milliards": 10**9,
}
_EAST_ASIAN_TIMES = {
    "千": 10**3, "천": 10**3, "万": 10**4, "萬": 10**4, "만": 10**4,
    "億": 10**8, "亿": 10**8, "억": 10**8,
}  # fmt: skip

_DIGITS = re.compile(r"(?<![\w.)\]])\.[0-9]+|[0-9]+(?:[.,'][0-9]+)*")
_SPACED_DIGITS = re.compile(
    r"(?<![0-9])(?<![0-9][.,'])[0-9]{1,3}(?: [0-9]{3})+(?![0-9])(?:[.,][0-9]{1,2}(?![0-9]))?"
)
_grouped = re.compile(r"[1-9][0-9]{0,2}(?:([.,' ])[0-9]{3})(?:\1[0-9]{3})*").fullmatch
_grouped_indian = re.compile(r"[1-9][0-9]?(?:,[0-9]{2})+,[0-9]{3}").fullmatch
_times_after = re.compile(rf"( ?)({_any(_TIMES)})(?!{_LETTER})").match
_word_after = re.compile(r"(?:[.,]-)?([ -]?)([^\W\d_]{1,30}|%|°[cf]|[$€£¥₩₹])").match
_currency_before = re.compile(r"([^\W\d_]{2,8}|[$€£¥₩₹]) ?-?$").search
_link_to_number = re.compile(rf" ?(?:[-~/]|{_LINK}) ?[$€£¥₩₹]?[0-9]").match
_second_word = re.compile(rf"[ -]{_LETTER}{{1,30}}[ -]({_LETTER}{{1,30}})").match
_RATE = r" ?(?:/|(?:per|a|an|each|pro|im|par|por|al)(?![^\W\d_]))"  # $49 a month
_rate_after = re.compile(_RATE).match
_only_a_rate = re.compile(_RATE + ".{0,40}").fullmatch
_LONGEST_NUMBER = 40


@dataclass(frozen=True)
class _Unit:
    name: str  # a key of the tables, or the word itself
    known: bool
    at: int  # where the words with the number begin or end


@dataclass(frozen=True)
class _Amount:
    """A number as the text has it, with what stands right before and after it."""

    start: int
    end: int
    amounts: frozenset[Decimal]
    before: _Unit | None
    after: _Unit | None
    negative: bool
    part: bool  # one group of what can also be a longer number: 49 of "49 500"
    glued: bool  # a letter touches it: 49th, A49


def _readings(written: str) -> frozenset[Decimal]:
    """The values a written number can have: 10,000 is ten thousand, 1.234 can be either."""
    if len(written) > _LONGEST_NUMBER:
        return frozenset()
    if written.isdigit():
        return frozenset({Decimal(written)})
    whole = re.sub(r"[.,' ]", "", written)
    if m := _grouped(written):
        found = {Decimal(whole)}
        if m[1] == "." and written.count(".") == 1 and not written.endswith("000"):
            found.add(Decimal(written))
        return frozenset(found)
    if _grouped_indian(written):
        return frozenset({Decimal(whole)})
    head, sep, tail = re.fullmatch(r"(.*)([.,' ])([0-9]+)", written).groups()
    if sep not in ".," or sep in head or not (head.isdigit() or not head or _grouped(head)):
        return frozenset()  # 1.7.3, a list, a height
    return frozenset({Decimal(f"{re.sub(r"[.,' ]", '', head) or 0}.{tail}")})


def _known_unit(word: str) -> tuple[str, int] | None:
    """The unit a word names and its length; without spaces only the beginning counts."""
    if word in _UNITS:
        return _UNITS[word], len(word)
    if _unspaced(word):
        for size in (3, 2, 1):
            if word[:size] in _UNITS:
                return _UNITS[word[:size]], size
    return None


def _written_amounts(text: str) -> Iterator[_Amount]:
    spaced = [m.span() for m in _SPACED_DIGITS.finditer(text)]
    begins = [s for s, _ in spaced]
    for start, end in spaced:
        yield from _amount(text, start, end, part=False)
    for m in _DIGITS.finditer(text):
        n = bisect_right(begins, m.start()) - 1
        part = n >= 0 and m.end() <= spaced[n][1]
        around = text[max(m.start() - 1, 0) : m.end() + 2]
        if part and " 0" in around:
            continue  # 49 of "49 000"
        yield from _amount(text, m.start(), m.end(), part=part)


def _amount(text: str, start: int, end: int, *, part: bool) -> Iterator[_Amount]:
    """One reading, or two for 10m, which is metres or millions."""
    amounts = _readings(text[start:end])
    before, after = text[max(start - 2, 0) : start], text[end : end + 2]
    if not amounts or re.fullmatch(r"[0-9]:", before) or re.fullmatch(r":[0-9]", after):
        return  # no number, or a time
    if after and unicodedata.decomposition(after[0]).startswith("<fraction>"):
        return
    if before[-1:] in _EAST_ASIAN_TIMES:
        return  # the second half of 1万5千
    sign = before[-1:] == "-" and not before[:-1].strip()
    money = None
    look_from = max(start - 10, 0)
    m = _currency_before(text[look_from:start])
    if m and m[1] in _CURRENCIES:
        money = _Unit(_CURRENCIES[m[1]], True, look_from + m.start())
        sign = sign or before[-1:] == "-"
    base = _Amount(start, end, amounts, money, None, sign, part, glued=False)
    if after[:1] in _EAST_ASIAN_TIMES:
        if not _digit(after[1:]):
            yield _with_unit(text, _times(base, _EAST_ASIAN_TIMES[after[0]], end + 1))
        return
    m = _times_after(text, end)
    if m and not (len(m[2]) == 1 and m[1]):
        yield _with_unit(text, _times(base, _TIMES[m[2]], m.end()))
        if m[2] != "m" or money:
            return
    yield _with_unit(text, base)


def _times(w: _Amount, by: int, end: int) -> _Amount:
    return replace(w, amounts=frozenset(a * by for a in w.amounts), end=end)


def _with_unit(text: str, w: _Amount) -> _Amount:
    unit = None
    if m := _word_after(text, w.end):
        known = _known_unit(m[2])
        unit = (
            _Unit(known[0], True, m.start(2) + known[1]) if known else _Unit(m[2], False, m.end())
        )
    glued = _spaced_letter(text[w.end : w.end + 1]) or (
        not w.before and _spaced_letter(text[w.start - 1 : w.start])
    )
    return replace(w, after=unit, glued=glued)


def _same_word(unit: str, word: str) -> Strength | None:
    if unit == word or (_unspaced(unit) and word.startswith(unit)):
        return Strength.EXACT
    short, long = sorted((unit, word), key=len)
    if not long.startswith(short) or len(long) - len(short) > SHORT_ENDING:
        return None
    return Strength.EXACT if long[len(short) :] == "s" else Strength.WEAK


def _number_hit(
    value: NumberValue, text: str, w: _Amount, in_date: bool
) -> tuple[int, int, Strength] | None:
    signed = -1 if w.negative else 1
    same = {a * signed for a in w.amounts} & value.amounts
    if not same and not (w.negative and w.amounts & value.amounts):
        return None
    strength = Strength.EXACT if same and not w.part else Strength.WEAK
    if value.unit is None:
        return w.start, w.end, Strength.WEAK if w.glued or in_date else strength
    if w.before and w.before.name == value.unit:
        return w.before.at, w.end, strength
    if w.after:
        alike = (
            (Strength.EXACT if w.after.name == value.unit else None)
            if w.after.known
            else _same_word(value.unit, w.after.name)
        )
        if alike:
            return w.start, w.after.at, max(alike, strength, key=_RANK.get)
    # The number without the unit: a table column, a range, "30 working days".
    if w.before or in_date or w.glued or (w.after and w.after.known):
        return None
    if w.after and not (_link_to_number(text, w.end) or _rate_after(text, w.end)):
        second = _second_word(text, w.end)
        known = _known_unit(second[1]) if second else None
        if (known[0] if known else second and second[1]) != value.unit:
            return None
    return w.start, w.end, Strength.WEAK


# --- The old value ---------------------------------------------------------------------------

_BESIDE_A_DATE = re.compile(
    rf"(?:[\s,.()]|t?[0-9]{{1,2}}(?::[0-9]{{2}}){{1,2}}(?:\.[0-9]+)?(?:z|[+-][0-9]{{2}}:?[0-9]{{2}})?"
    rf"|{_any([*_WEEKDAYS, 'on', 'the', 'at', 'am', 'pm', 'um', 'uhr', 'le', 'el', 'den', 'der'])}"
    rf"(?!{_LETTER}))*+"
).fullmatch
_ONLY_PART_OF_A_DATE = re.compile(
    rf"(?:[\s,.]|(?:{_any([*_WEEKDAYS, *_MONTHS])})(?!{_LETTER})|{_YEAR})*+"
).fullmatch
_NO_DAY = re.compile(rf"(?:{_MON}|{_YEAR}|[ ,./-])+").fullmatch  # "March 2026" is not one day
_GIVEN_DATE = re.compile(r"(?:([0-9]{4})-|--)?([0-9]{2})-([0-9]{2})(?:[T ].*)?", re.DOTALL)


def old_value(raw: object, given_date: object = None, spellings: object = ()) -> OldValue | None:
    """The old value from what people wrote, the date (ISO) and the spellings a model gave for it.

    What people wrote wins over the model. None when there is nothing to look for."""
    words = _clean(raw)
    if words is None:
        return None
    others = [
        s
        for s in map(_clean, _strings(spellings)[:200])
        if s and (len(s) >= MIN_SPELLING or _short_name(s))
    ]
    no_day = _NO_DAY(words)
    core = _date_value(words, None if no_day else _given(given_date)) or _number_value(words)
    if core is None and not no_day:
        core = next(filter(None, map(_date_value, others)), None)
    if core is None and not re.search("[0-9]", words):
        core = next(filter(None, map(_number_value, others)), None)
    kept: list[str] = []
    for spelling in [words, *others]:
        if spelling not in kept and not _covered(core, spelling, is_raw=spelling == words):
            kept.append(spelling)
    return OldValue(core, tuple(kept[:MAX_SPELLINGS]))


def _strings(spellings: object) -> list[object]:
    return list(spellings) if isinstance(spellings, (list, tuple, set, frozenset)) else []


def _clean(raw: object) -> str | None:
    if not isinstance(raw, str) or len(raw) > 4 * MAX_SPELLING:
        return None
    text = _fold(raw).text.replace("\n", " ").strip(" \"'")
    if len(text) > MAX_SPELLING:
        return None
    if not re.fullmatch(r".*[0-9]\.[0-9]{1,2}\.", text):  # the last dot of 7.3. is part of it
        text = text.rstrip(".,;: ")
    says_something = any(
        c.isalnum() or unicodedata.category(c) in ("Sc", "So") or c == "%" for c in text
    )
    return text if says_something else None


def _given(raw: object) -> DateValue | None:
    raw = raw.isoformat() if isinstance(raw, date) else raw
    m = _GIVEN_DATE.fullmatch(raw.strip()) if isinstance(raw, str) and raw.isascii() else None
    if not m or not _is_date(int(m[3]), int(m[2])):
        return None
    return DateValue(int(m[3]), int(m[2]), int(m[1]) if m[1] else None)


def _date_value(words: str, given: DateValue | None = None) -> DateValue | None:
    found = _written_dates(words)
    if given:
        fits = [(w, _date_strength(replace(given, year=None), w)) for w in found]
        for w, strength in fits:
            if strength:
                month_first = w.style is _Style.PLAIN and (w.month, w.day) == (
                    given.day,
                    given.month,
                )
                year = w.year or given.year
                return replace(given, year=year, month_first=month_first and w.day != w.month)
    alone = [w for w in found if _BESIDE_A_DATE(words[: w.start] + " " + words[w.end :])]
    for w in alone:
        if w.doubtful:
            continue
        if _is_date(w.day, w.month):
            guessed = w.style is _Style.PLAIN and w.day != w.month and _is_date(w.month, w.day)
            return DateValue(w.day, w.month, w.year, guessed=guessed)
        if w.style is not _Style.CLEAR and _is_date(w.month, w.day):
            return DateValue(w.month, w.day, w.year, month_first=True)
    if given and all(w.doubtful for w in found) and not _number_value(words):
        return given
    return None


def _number_value(words: str) -> NumberValue | None:
    for w in _written_amounts(words):
        sign = -1 if w.negative else 1
        amounts = frozenset(a * sign for a in w.amounts)
        lead = words[: w.before.at if w.before else w.start]
        if w.part or lead not in ("", "-"):
            continue
        if w.before:
            tail = words[w.end :]
            if (
                not tail
                or _only_a_rate(tail)
                or (w.after and w.after.at == len(words) and w.after.known)
            ):
                return NumberValue(amounts, w.before.name)
        elif not words[w.end :]:
            return NumberValue(amounts)
        elif w.after:
            tail = words[w.after.at :]
            if not tail or (w.after.known and _only_a_rate(tail)):
                return NumberValue(amounts, w.after.name)
    return None


def _covered(core: DateValue | NumberValue | None, spelling: str, *, is_raw: bool) -> bool:
    """The date or number finds it already, or it says another one, or only a part of it."""
    if isinstance(core, DateValue):
        if _date_value(spelling) or any(_date_strength(core, w) for w in _written_dates(spelling)):
            return True
        return not is_raw and bool(_ONLY_PART_OF_A_DATE(spelling))
    if isinstance(core, NumberValue):
        return _number_value(spelling) is not None
    return False


# --- Finding ---------------------------------------------------------------------------------


def find(value: OldValue, text: str, soft_edges: Iterable[int] = ()) -> list[Hit]:
    """Where `text` has the value, in order and without overlaps.

    `soft_edges` are positions where the text was cut, so a word may end there or go on."""
    hits = _find(value, text)
    for cut in sorted({p for p in soft_edges if 0 < p < len(text)}):
        # Once more as if a line ended there: the pass above read the two sides as one.
        begin = max(cut - _NEAR_EDGE, 0)
        near = text[begin:cut] + "\n" + text[cut : cut + _NEAR_EDGE]
        for hit in _find(value, near):
            start = begin + hit.start - (begin + hit.start > cut)
            end = begin + hit.end - (begin + hit.end > cut)
            if start <= cut <= end:
                hits.append(Hit(start, end, hit.strength))
    kept: list[Hit] = []
    for hit in sorted(hits, key=lambda h: (h.start, h.end)):
        if not kept or hit.start >= kept[-1].end:
            kept.append(hit)
        elif _worth(hit) > _worth(kept[-1]):
            kept[-1] = hit
    return kept


def _worth(hit: Hit) -> tuple[int, int]:
    return -_RANK[hit.strength], hit.end - hit.start


def _find(value: OldValue, text: str) -> list[Hit]:
    folded = _fold(text)
    hits: list[Hit] = []
    core = value.core
    dates = _written_dates(folded.text) if core else []
    if isinstance(core, DateValue):
        for w in dates:
            if strength := _date_strength(core, w):
                hits.append(folded.hit(w.start, w.end, strength))
    elif isinstance(core, NumberValue):
        clear = [w for w in dates if w.style is _Style.CLEAR]
        begins = [w.start for w in clear]
        for w in _written_amounts(folded.text):
            n = bisect_right(begins, w.start) - 1
            in_date = n >= 0 and w.end <= clear[n].end and w.end - w.start < 4
            if found := _number_hit(core, folded.text, w, in_date):
                hits.append(folded.hit(*found))
    flat = folded.text.replace("\n", " ")
    for spelling in value.words:
        at = flat.find(spelling)
        while at >= 0:
            end = at + len(spelling)
            strength = _word_edges(flat, at, end)
            if strength and not _in_another_year(core, flat, end):
                hits.append(folded.hit(at, end, strength))
                at = flat.find(spelling, end)
            else:
                at = flat.find(spelling, at + 1)
    return hits


def _in_another_year(core: DateValue | NumberValue | None, text: str, end: int) -> bool:
    if not isinstance(core, DateValue) or not core.year:
        return False
    _, year = _read_year(text, end, "")
    return year is not None and year != core.year
