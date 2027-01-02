"""The text of a Google Slides deck: what one read of it holds, and one change to it.

An element is a text box, a shape or one cell of a table. Its text is kept as Google returns it,
because a change is recognised by comparing the whole text of its element.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field

# The file type of a deck, where a file can be a Doc (which names none) or a deck.
SLIDES = "slides"
# Stands for a slide number or another text Google works out itself: it can't be replaced.
AUTO_TEXT = "\ufffc"


@dataclass(frozen=True)
class SlideElement:
    """``id`` is Google's; a table cell's is its table's with the row and column behind it."""

    id: str
    text: str = field(repr=False)


@dataclass(frozen=True)
class Slide:
    id: str
    elements: tuple[SlideElement, ...] = ()

    def text_of(self, element_id: str) -> str | None:
        return next((e.text for e in self.elements if e.id == element_id), None)

    def count(self, words: str) -> int:
        """How often ``words`` are on the slide, those that overlap each other included."""
        return sum(e.text.startswith(words, at) for e in self.elements for at in range(len(e.text)))


@dataclass(frozen=True)
class DeckRead:
    revision_id: str
    slides: tuple[Slide, ...] = ()

    def slide(self, slide_id: str) -> Slide | None:
        return next((s for s in self.slides if s.id == slide_id), None)


def _text(body: dict) -> str:
    parts = []
    for piece in body.get("textElements", []):
        if "textRun" in piece:
            parts.append(piece["textRun"].get("content", ""))
        elif "autoText" in piece:
            parts.append(AUTO_TEXT)
    return "".join(parts)


def _texts(elements: list[dict]) -> Iterator[SlideElement]:
    """Every text of these page elements, those inside a group included, in Google's order."""
    for element in elements:
        element_id = element.get("objectId", "")
        if "elementGroup" in element:
            yield from _texts(element["elementGroup"].get("children", []))
        elif "table" in element:
            for r, row in enumerate(element["table"].get("tableRows", [])):
                for c, cell in enumerate(row.get("tableCells", [])):
                    yield SlideElement(f"{element_id}/{r}/{c}", _text(cell.get("text", {})))
        elif "shape" in element:
            yield SlideElement(element_id, _text(element["shape"].get("text", {})))


def parse_slides(body: dict) -> tuple[Slide, ...]:
    return tuple(
        Slide(
            page["objectId"],
            tuple(e for e in _texts(page.get("pageElements", [])) if e.text.strip()),
        )
        for page in body.get("slides", [])
    )


def _word_art(elements: list[dict]) -> Iterator[str]:
    for element in elements:
        if "elementGroup" in element:
            yield from _word_art(element["elementGroup"].get("children", []))
        elif "wordArt" in element:
            yield element["wordArt"].get("renderedText", "")


def deck_template_text(body: dict) -> str:
    """The text of every part of a deck a person can put a ``{{blank}}`` in: slides, their notes,
    layouts and masters, word art too. Google may not reach all of them when it fills the copy,
    and a deck with a blank left is not done."""
    slides = body.get("slides", [])
    notes = [s.get("slideProperties", {}).get("notesPage", {}) for s in slides]
    pages = [*slides, *notes, *body.get("layouts", []), *body.get("masters", [])]
    texts = []
    for page in pages:
        elements = page.get("pageElements", [])
        texts += [e.text for e in _texts(elements)]
        texts += _word_art(elements)
    return "\n".join(texts)
