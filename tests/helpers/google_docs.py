"""A small Google Doc for tests of the real Docs client: it serves ``documents.get`` in the
inline suggestions view and applies the ``batchUpdate`` requests the client really sent, one
after the other. It is written from Google's rules and shares no code with the product or its
fake, so an index the client gets wrong shows as text changed in the wrong place."""

from __future__ import annotations

import itertools
from dataclasses import dataclass, replace

OURS, COLLEAGUE = "suggest.ours", "suggest.colleague"


class Refused(Exception):
    """Google answers the whole batch with a 400."""


@dataclass(frozen=True)
class Unit:
    """One index of the Doc: half of a UTF-16 pair or a character, an element that is not
    text, or the opening of a table, a row or a cell."""

    value: str | dict = ""
    opens: str = ""
    cell: tuple = ()
    style: str = "NORMAL_TEXT"
    bold: bool = False
    inserted: str = ""
    deleted: bool = False


def _units(text: str, **fields) -> list[Unit]:
    raw = text.encode("utf-16-le")
    chars = [raw[i : i + 2].decode("utf-16-le", "surrogatepass") for i in range(0, len(raw), 2)]
    return [Unit(char, **fields) for char in chars]


def _text(units) -> str:
    joined = "".join(u.value for u in units if isinstance(u.value, str))
    return joined.encode("utf-16-le", "surrogatepass").decode("utf-16-le")


class GoogleDoc:
    """``body`` lists the Doc's blocks: a string is a paragraph (``# `` makes it a heading,
    ``* `` bold), a list is a paragraph of strings, elements such as ``{"person": {}}`` and
    ``{"pending": "text"}`` (text a colleague suggests), and ``{"rows": [[...]]}`` is a table."""

    def __init__(self, *body):
        self.revision = 1
        self.batches: list[dict] = []
        self.units = [Unit(opens="section")]
        for number, block in enumerate(body):
            if isinstance(block, dict):
                self.units.append(Unit(opens="table", cell=(number,)))
                for r, row in enumerate(block["rows"]):
                    self.units.append(Unit(opens="row", cell=(number, r)))
                    for c, cell in enumerate(row):
                        key = (number, r, c)
                        self.units.append(Unit(opens="cell", cell=key))
                        self._paragraph(cell, key)
            else:
                self._paragraph(block, ())

    def _paragraph(self, pieces, cell: tuple) -> None:
        pieces = [pieces] if isinstance(pieces, str) else list(pieces)
        style, bold = "NORMAL_TEXT", False
        if isinstance(pieces[0], str) and pieces[0][:2] in ("# ", "* "):
            style, bold = ("HEADING_1", False) if pieces[0][0] == "#" else (style, True)
            pieces[0] = pieces[0][2:]
        look = {"cell": cell, "style": style, "bold": bold}
        for piece in [*pieces, "\n"]:
            if isinstance(piece, str):
                self.units += _units(piece, **look)
            elif "pending" in piece:
                self.units += _units(piece["pending"], **look, inserted=COLLEAGUE)
            else:
                self.units.append(Unit(piece, **look))

    # --- what Google does with a request

    def apply(self, body: dict) -> dict:
        control = body["writeControl"]
        if control["requiredRevisionId"] != f"rev-{self.revision}":
            raise Refused("the revision moved")
        self.batches.append(body)
        suggest = control.get("writeMode") == "SUGGEST"
        before = self.units
        try:
            for request in body["requests"]:
                [(kind, arguments)] = request.items()
                if kind == "insertText":
                    self._insert(arguments["location"]["index"], arguments["text"], suggest)
                    continue
                span = arguments["range"]
                start, end = span["startIndex"], span["endIndex"]
                if not 0 < start < end <= len(self.units):
                    raise Refused("a range outside the body")
                if kind == "deleteContentRange":
                    self._delete(start, end, suggest)
                elif kind == "updateTextStyle":
                    bold = arguments["textStyle"]["bold"]
                    self._restyle(start, end, bold=bold)
                elif kind == "updateParagraphStyle":
                    while self.units[end - 1].value != "\n":
                        end += 1
                    self._restyle(start, end, style=arguments["paragraphStyle"]["namedStyleType"])
        except Refused:
            self.units = before
            raise
        self.revision += 1
        saved = {"createdSuggestionIds": [OURS], "commentUpdateState": "ALL_SAVED"}
        return {"suggestionResponses": [saved]} if suggest else {}

    def _insert(self, index: int, text: str, suggest: bool) -> None:
        if not 0 < index < len(self.units) or self.units[index].opens:
            raise Refused("text goes inside a paragraph")
        at, before = self.units[index], self.units[index - 1]
        starts = before.opens or before.value == "\n"
        ends = next(u for u in self.units[index:] if u.value == "\n")
        look = {"cell": at.cell, "style": ends.style, "bold": (at if starts else before).bold}
        new = _units(text, **look, inserted=OURS if suggest else "")
        self.units = [*self.units[:index], *new, *self.units[index:]]

    def _delete(self, start: int, end: int, suggest: bool) -> None:
        gone = self.units[start:end]
        if any(u.opens for u in gone) or len({u.cell for u in gone}) > 1:
            raise Refused("a range over the edge of a table or a cell")
        after = self.units[end] if end < len(self.units) else None
        if gone[-1].value == "\n" and (after is None or after.opens):
            raise Refused("the last line break of a body, of a cell or before a table")
        kept = [replace(u, deleted=True) for u in gone] if suggest else []
        self.units = [*self.units[:start], *kept, *self.units[end:]]

    def _restyle(self, start: int, end: int, **look) -> None:
        styled = [replace(u, **look) for u in self.units[start:end]]
        self.units = [*self.units[:start], *styled, *self.units[end:]]

    # --- what a reader gets

    def get(self) -> dict:
        """The Doc as ``documents.get`` serves it with ``SUGGESTIONS_INLINE``."""
        content = [{"endIndex": 1, "sectionBreak": {}}]
        rest = list(enumerate(self.units))[1:]
        for table, group in itertools.groupby(rest, key=lambda one: one[1].cell[:1]):
            units = list(group)
            content += [self._table(units)] if table else self._paragraphs(units)
        return {
            "documentId": "f1",
            "title": "Guide",
            "revisionId": f"rev-{self.revision}",
            "suggestionsViewMode": "SUGGESTIONS_INLINE",
            "body": {"content": content},
        }

    def _table(self, units: list) -> dict:
        rows = []
        for _, row in itertools.groupby(units[1:], key=lambda one: one[1].cell[1]):
            row = list(row)
            cells = []
            for _, cell in itertools.groupby(row[1:], key=lambda one: one[1].cell):
                cell = list(cell)
                cells.append({**_range(cell), "content": self._paragraphs(cell[1:])})
            rows.append({**_range(row), "tableCells": cells})
        return {**_range(units), "table": {"tableRows": rows}}

    def _paragraphs(self, units: list) -> list[dict]:
        found, line = [], []
        for one in units:
            line.append(one)
            if one[1].value != "\n":
                continue
            elements = []
            for look, run in itertools.groupby(
                line,
                key=lambda o: (o[1].inserted, o[1].deleted, o[1].bold, isinstance(o[1].value, str)),
            ):
                run = list(run)
                if not look[3]:
                    elements += [{**_range([o]), **o[1].value} for o in run]
                    continue
                text = {"content": _text(u for _, u in run), "textStyle": {"bold": look[2]}}
                if look[0]:
                    text["suggestedInsertionIds"] = [look[0]]
                if look[1]:
                    text["suggestedDeletionIds"] = [OURS]
                elements.append({**_range(run), "textRun": text})
            style = {"namedStyleType": one[1].style}
            paragraph = {"elements": elements, "paragraphStyle": style}
            found.append({**_range(line), "paragraph": paragraph})
            line = []
        return found

    def lines(self) -> list:
        """The Doc once its owner accepted our suggestion and rejected the colleague's, written
        as ``body`` is: an element shows as ``<its kind>``, a horizontal line as ``---``."""
        kept = [u for u in self.units[1:] if not u.deleted and u.inserted != COLLEAGUE]
        found: list = []
        for table, group in itertools.groupby(kept, key=lambda u: u.cell[:1]):
            if not table:
                found += _shown(group)
                continue
            rows: dict = {}
            for unit in group:
                if len(unit.cell) == 3 and not unit.opens:
                    rows.setdefault(unit.cell[1], {}).setdefault(unit.cell[2], []).append(unit)
            found.append([["\n".join(_shown(c)) for c in row.values()] for row in rows.values()])
        return found


def _range(units: list) -> dict:
    return {"startIndex": units[0][0], "endIndex": units[-1][0] + 1}


def _shown(kept) -> list[str]:
    found, line = [], []
    for unit in kept:
        if unit.value != "\n":
            line.append(unit)
            continue
        text = ""
        for is_text, run in itertools.groupby(line, key=lambda u: isinstance(u.value, str)):
            units = list(run)
            text += _text(units) if is_text else "".join(f"<{next(iter(u.value))}>" for u in units)
        look = "# " if unit.style != "NORMAL_TEXT" else "* " if line and line[0].bold else ""
        found.append("---" if text == "<horizontalRule>" else look + text)
        line = []
    return found
