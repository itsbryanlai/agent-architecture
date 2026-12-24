"""Characters a person cannot see but a model reads, shown as visible codes.

Text an approver relies on is written by someone else. A zero-width, direction-changing,
control or Unicode tag character in it reaches the model and leaves nothing on the page, so
``mark_hidden`` writes each as its code, ``[U+200B]``. What ordinary writing needs stays as it
is: line breaks and tabs, joiners and variation selectors inside an emoji, the three flags
spelled with tags, and one joiner after a letter of a script that uses joiners.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Callable
from typing import Any

# Controls (but tab and line feed), format characters, blank letters and fillers, variation
# selectors, tags, surrogates and private use. A code point is listed whether or not this
# Python's Unicode version knows it.
_SUSPECT = re.compile(
    "["
    "\x00-\x08\x0b-\x1f\x7f-\x9f\u00ad\u034f\u061c\u115f\u1160\u17b4\u17b5\u180b-\u180f"
    "\u200b-\u200f\u2028-\u202e\u2060-\u206f\u2800\u3164\ud800-\udfff\ue000-\uf8ff"
    "\ufe00-\ufe0f\ufeff\uffa0\ufff0-\ufffb\ufffe\uffff"
    "\U00013430-\U0001345f\U0001bca0-\U0001bca3\U0001d173-\U0001d17a"
    "\U000e0000-\U000e0fff\U000f0000-\U0010ffff"
    "]+"
)
_ZWSP, _ZWNJ, _ZWJ = "\u200b", "\u200c", "\u200d"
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


def _is_emoji(char: str) -> bool:
    if not char:
        return False
    return (
        "\U0001f000" <= char <= "\U0001faff"
        or char in "\u203c\u2049\u3030"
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
    if run in (_ZWJ, _ZWNJ):
        return bool(_JOINING.match(before))
    if run == _ZWSP:
        return bool(_UNSPACED.match(before) and _UNSPACED.match(after))
    return before == _BLACK_FLAG and run in _TAG_FLAGS


def mark_hidden(text: str, wrap: Callable[[str], str] = str) -> str:
    """``text`` with each run of hidden characters written as ``[U+200B]`` codes. ``wrap``
    is given the codes of one run, for a page that sets them apart."""

    def codes(match: re.Match[str]) -> str:
        if _is_ordinary(text, match.start(), match.end()):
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
