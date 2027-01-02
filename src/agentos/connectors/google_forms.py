"""A Google Form and the answers people gave, as Google returns them."""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime

# The address of a form open for editing. ``/d/e/`` is what people who answer get: another ID,
# which Google's API doesn't take.
_EDIT_LINK = re.compile(r"/forms/(?:u/\d+/)?d/(?!e/)([A-Za-z0-9_-]{10,128})")
_ANSWER_LINK = re.compile(r"/forms/(?:u/\d+/)?d/e/|//forms\.gle/")
FORM_ID = re.compile(r"[A-Za-z0-9_-]{10,128}")


@dataclass(frozen=True)
class GoogleForm:
    """``questions`` are what each question's ID asks, in the form's order. One row of a grid is
    a question of its own to Google, and here it carries the grid's title too."""

    id: str
    title: str = field(repr=False)
    questions: dict[str, str] = field(default_factory=dict, repr=False)


@dataclass(frozen=True)
class FormAnswer:
    """What one person sent. ``values`` are their answers by question ID; an uploaded file is
    there by its name only."""

    id: str
    sent_at: datetime
    email: str = field(default="", repr=False)
    values: dict[str, tuple[str, ...]] = field(default_factory=dict, repr=False)


@dataclass(frozen=True)
class FormAnswers:
    """The answers of a form, the newest first. Not ``complete``: there are more than were read,
    and Google promises no order, so newer ones may be missing."""

    form: GoogleForm
    answers: tuple[FormAnswer, ...]
    complete: bool = True


def is_answer_link(ref: str) -> bool:
    return _ANSWER_LINK.search(ref) is not None


def form_id(ref: str) -> str | None:
    """The form that a pasted link or ID names. None for anything else, a link for people who
    answer included."""
    ref = ref.strip()
    if found := _EDIT_LINK.search(ref):
        return found[1]
    return ref if FORM_ID.fullmatch(ref) else None


def _questions(items: list[dict]) -> Iterator[tuple[str, str]]:
    for item in items:
        title = item.get("title", "")
        if "questionItem" in item:
            yield item["questionItem"]["question"]["questionId"], title
        for question in item.get("questionGroupItem", {}).get("questions", []):
            row = question.get("rowQuestion", {}).get("title", "")
            yield question["questionId"], ": ".join(part for part in (title, row) if part)


def parse_form(body: dict) -> GoogleForm:
    info = body.get("info", {})
    # A form nobody titled has only the name of its file.
    title = info.get("title") or info.get("documentTitle") or ""
    return GoogleForm(body["formId"], title, dict(_questions(body.get("items", []))))


def _values(answer: dict) -> tuple[str, ...]:
    texts = [a.get("value", "") for a in answer.get("textAnswers", {}).get("answers", [])]
    files = answer.get("fileUploadAnswers", {}).get("answers", [])
    return tuple(texts + [f.get("fileName", "") for f in files])


def parse_answer(body: dict) -> FormAnswer:
    sent = body.get("lastSubmittedTime") or body["createTime"]
    return FormAnswer(
        body["responseId"],
        datetime.fromisoformat(sent).astimezone(UTC),
        body.get("respondentEmail", ""),
        {key: _values(answer) for key, answer in body.get("answers", {}).items()},
    )
