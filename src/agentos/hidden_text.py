"""Characters a person cannot see but a model reads, shown as visible codes.

Text an approver relies on is written by someone else. A zero-width, direction-changing,
control or Unicode tag character in it reaches the model and leaves nothing on the page, so
``mark_hidden`` writes each as its code, ``[U+200B]``. So is a space of an unusual width, which
can pass for an ordinary one. What ordinary writing needs stays as it is: line breaks, tabs and
no-break spaces, joiners and variation selectors inside an emoji, the three flags spelled with
tags, a byte order mark at the start, and one joiner, direction mark, variation selector, soft
hyphen or wide space where the script or the word calls for it. The same characters after one
letter each, several in a row, spell something out and are shown.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Callable, Iterable
from typing import Any

# Controls (but tab and line feed), format characters, blank letters and fillers, spaces of an
# unusual width, variation selectors, tags, surrogates and private use. A code point is listed
# whether or not this Python's Unicode version knows it.
_SUSPECT = re.compile(
    "["
    "\x00-\x08\x0b-\x1f\x7f-\x9f\u00ad\u034f\u061c\u115f\u1160\u1680\u17b4\u17b5\u180b-\u180f"
    "\u2000-\u200f\u2028-\u202e\u205f-\u206f\u2800\u3000\u3164\ud800-\udfff\ue000-\uf8ff"
    "\ufe00-\ufe0f\ufeff\uffa0\ufff0-\ufffc\ufffe\uffff"
    "\U00013430-\U0001345f\U00016fe4\U0001bca0-\U0001bca3\U0001d159\U0001d173-\U0001d17a"
    "\U000e0000-\U000e0fff\U000f0000-\U0010ffff"
    "]+"
)
_ZWSP, _ZWNJ, _ZWJ = "\u200b", "\u200c", "\u200d"
_BOM, _SOFT_HYPHEN, _WIDE_SPACE = "\ufeff", "\u00ad", "\u3000"
_DIRECTION_MARKS = ("\u200e", "\u200f", "\u061c")
_TEXT_STYLE, _EMOJI_STYLE = "\ufe0e", "\ufe0f"
_KEYCAP = "\u20e3"
_BLACK_FLAG = "\U0001f3f4"
# England, Scotland and Wales: the only flags spelled with tag characters.
_TAG_FLAGS = frozenset(
    "".join(chr(0xE0000 + ord(c)) for c in region) + "\U000e007f"
    for region in ("gbeng", "gbsct", "gbwls")
)
# Scripts whose letters take a joiner: Arabic (Persian, Urdu), Syriac, N'Ko, the Indic
# scripts, Myanmar, Khmer and Mongolian.
_JOINING = re.compile(
    "[\u0620-\u06ff\u0710-\u07ff\u0840-\u08ff\u0900-\u0dff\u1000-\u109f\u1780-\u17d3"
    "\u1820-\u18aa\ufb50-\ufdff\ufe70-\ufefc]"
)
# Scripts written without spaces, where a zero-width space marks a word's end.
_UNSPACED = re.compile("[\u0e01-\u0eff\u1000-\u109f\u1780-\u17d3]")

_KANJI = re.compile("[\u3400-\u9fff\uf900-\ufaff\U00020000-\U0003ffff]")
# Where the wide space is the ordinary one: kanji, kana, their punctuation and wide forms.
_WIDE = re.compile("[\u3001-\u30ff\u3400-\u9fff\uf900-\ufaff\uff01-\uff9f\U00020000-\U0003ffff]")
# This many single letters in a row, each followed by one of these characters, are no writing.
_SPELLED_OUT = 3
# How far from a direction mark its right-to-left letter may be.
_NEARBY = 12


def _is_emoji(char: str) -> bool:
    if not char:
        return False
    return (
        "\U0001f000" <= char <= "\U0001faff"
        or char in "\u203c\u2049\u2139\u3030\u303d"
        or (char >= "\u00a9" and unicodedata.category(char) in ("So", "Sm"))
    )


def _is_ordinary(text: str, start: int, end: int) -> bool:
    """Whether the run of suspect characters ``text[start:end]`` is part of ordinary writing."""
    run = text[start:end]
    before, after = text[start - 1 : start], text[end : end + 1]
    if run == "\r":
        return after == "\n"
    if run in (_EMOJI_STYLE, _TEXT_STYLE):
        return _is_emoji(before) or (before in tuple("0123456789#*") and after == _KEYCAP)
    if run in (_ZWJ, _EMOJI_STYLE + _ZWJ) and _is_emoji(before) and _is_emoji(after):
        return True
    if before == _BLACK_FLAG and run in _TAG_FLAGS:
        return True
    if run == _BOM:
        return start == 0
    if set(run) == {_WIDE_SPACE}:
        return bool(_WIDE.match(before) or _WIDE.match(after))
    if len(run) > 1 or _spelled_out(text, start):
        return False
    if run in _DIRECTION_MARKS:
        sides = reversed(text[max(0, start - _NEARBY) : start]), text[end : end + _NEARBY]
        return any(_meets_right_to_left(side) for side in sides)
    return _fits(before, run, after)


def _may_stay(text: str, start: int, end: int, strict: bool) -> bool:
    """``_is_ordinary``; of that, ``strict`` lets only an emoji keep its colour selector."""
    if strict and text[start:end] != _EMOJI_STYLE:
        return False
    return _is_ordinary(text, start, end)


def _fits(before: str, char: str, after: str) -> bool:
    """Whether the script, or the word, around ``char`` uses it."""
    if char in (_ZWJ, _ZWNJ):
        return bool(_JOINING.match(before))
    if char == _ZWSP:
        return bool(
            (_UNSPACED.match(before) and (_UNSPACED.match(after) or after.isalnum()))
            or (before.isalnum() and _UNSPACED.match(after))
        )
    if char == _SOFT_HYPHEN:
        return before.isalpha() and after.isalpha()
    if "\ufe00" <= char <= "\ufe0f" or "\U000e0100" <= char <= "\U000e01ef":
        return bool(_KANJI.match(before))
    return False


def _meets_right_to_left(chars: Iterable[str]) -> bool:
    """Whether the first letter in ``chars`` is a right-to-left one, looking past spaces,
    punctuation, digits and vowel signs."""
    for char in chars:
        if char.isalpha():
            return unicodedata.bidirectional(char) in ("R", "AL")
        if char == "\n" or unicodedata.category(char)[0] == "C":
            return False
    return False


def _spelled_out(text: str, at: int) -> bool:
    """Whether the suspect character at ``at`` is one of several with a single letter between."""

    def beside(step: int) -> int:
        count, here = 0, at + step
        while count < _SPELLED_OUT and 0 < here < len(text) and _SUSPECT.match(text[here]):
            if _SUSPECT.match(text[here - 1]):
                break
            count, here = count + 1, here + step
        return count

    return 1 + beside(-2) + beside(2) >= _SPELLED_OUT


def read_as(label: str) -> str:
    """``label`` as a person reads it: case and surrounding or repeated spaces don't count."""
    return " ".join(unicodedata.normalize("NFC", label).casefold().split())


def mark_hidden(text: str, wrap: Callable[[str], str] = str, strict: bool = False) -> str:
    """``text`` with each run of hidden characters written as ``[U+200B]`` codes. ``wrap``
    is given the codes of one run, for a page that sets them apart. ``strict`` shows what
    ``holds_hidden`` counts."""
    if strict:
        text = text.replace("\r\n", "\n")

    def codes(match: re.Match[str]) -> str:
        if _may_stay(text, match.start(), match.end(), strict):
            return match.group()
        return wrap("".join(f"[U+{ord(c):04X}]" for c in match.group()))

    return _SUSPECT.sub(codes, text)


def has_hidden(value: Any) -> bool:
    """Whether any text in ``value`` (text, or lists and mappings of it) hides a character."""
    if isinstance(value, str):
        return any(not _is_ordinary(value, *m.span()) for m in _SUSPECT.finditer(value))
    if isinstance(value, dict):
        return any(has_hidden(v) for v in value.values())
    if isinstance(value, list | tuple):
        return any(has_hidden(v) for v in value)
    return False


def without_hidden(text: str) -> str:
    """``text`` with every such character taken out, the ones ordinary writing needs too."""
    return _SUSPECT.sub("", text)


def holds_hidden(value: Any) -> bool:
    """The strict form of ``has_hidden``, for text only a machine wrote and nobody needs: such
    a character counts wherever it stands, in the names of a mapping too. Only a line may end
    in CR LF, and an emoji have its colour selector."""
    if isinstance(value, str):
        text = value.replace("\r\n", "\n")
        return any(not _may_stay(text, *m.span(), True) for m in _SUSPECT.finditer(text))
    if isinstance(value, dict):
        return any(holds_hidden(k) or holds_hidden(v) for k, v in value.items())
    if isinstance(value, list | tuple):
        return any(holds_hidden(v) for v in value)
    return False
