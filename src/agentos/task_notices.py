"""The lines a task posts in its conversation's thread, written in one place.

A line names what the task is about (the title the requester approved, a Notion item's title),
so it holds content. A task made now keeps that content out of Temporal history: the workflow
names the kind of line and the ``post_task_notice`` activity writes it from the stored draft.
A task recorded before that wrote the line in the workflow; it calls ``notice_text`` too, so
the two say the same words.
"""

from __future__ import annotations

import re

from agentos.config import is_user_group
from agentos.models import MOVE_EVENT, REPLACE_SLIDE_TEXT
from agentos.slack_format import escape_slack

# Notice kinds. The ones with a stored item (a filed item the watch follows) read it from the
# write's result; the others read the draft.
CARRY_ON_FAILED = "carry_on_failed"
REMINDER = "reminder"
FAILED_CREATE = "failed_create"
FILED = "filed"
STOPPED_WATCH = "stopped_watch"
STOPPED_UNREADABLE = "stopped_unreadable"
DONE = "done"
STALE = "stale"
FAILED_COMMENT = "failed_comment"
NOT_CONFIRMED_COMMENT = "not_confirmed_comment"
COMMENTED = "commented"
COMMENTED_NO_APPROVAL = "commented_no_approval"
# The append write's lines (D-48): a row appended to a granted Sheet, no watch afterwards.
APPENDED = "appended"
FAILED_APPEND = "failed_append"
NOT_CONFIRMED_APPEND = "not_confirmed_append"
# The create-from-template write's lines (D-49): a Doc copied into a shared-drive folder,
# no watch afterwards.
CREATED = "created"
FAILED_CREATE_DOC = "failed_create_doc"
NOT_CONFIRMED_CREATE_DOC = "not_confirmed_create_doc"
# The section-replace write's lines (D-50): a headed section of a granted Doc replaced,
# no watch afterwards.
REPLACED = "replaced"
FAILED_REPLACE_SECTION = "failed_replace_section"
NOT_CONFIRMED_REPLACE_SECTION = "not_confirmed_replace_section"
# The suggested-edit write's lines (D-54): a tracked change put in a granted Doc for its owner
# to accept or reject, no watch afterwards.
SUGGESTED = "suggested"
SUGGESTED_NO_APPROVAL = "suggested_no_approval"
# The moved-Doc line for a suggestion that ran with no card (nobody approved a draft).
DOC_MOVED_NO_APPROVAL_TEXT = (
    "The document changed after the suggestion was drafted. "
    "Ask again to draft it from the current text."
)
SUGGEST_ALREADY_ACCEPTED = "suggest_already_accepted"
FAILED_SUGGEST_EDIT = "failed_suggest_edit"
NOT_CONFIRMED_SUGGEST_EDIT = "not_confirmed_suggest_edit"
# Suggested edits anywhere in a Doc (D-62); a failure uses the suggested edit's lines above.
SUGGESTED_IN_DOC = "suggested_in_doc"
SUGGEST_IN_DOC_ALREADY_ACCEPTED = "suggest_in_doc_already_accepted"
# The lines of a change to a calendar, whichever it is: ``notice_text`` takes the kind of task.
EVENT_WRITTEN = "event_written"
EVENT_SINCE_DELETED = "event_since_deleted"
FAILED_EVENT = "failed_event"
NOT_CONFIRMED_EVENT = "not_confirmed_event"
# How a change in a system of the tenant's own ended (``custom_writes.outcome_text``), and the
# line of one that was stopped before anything was tried: its thread is told too.
CALL_ENDED = "call_ended"
CALL_STOPPED = "call_stopped"
# The fixed line a card shows when a write is stopped before it runs; a policy write
# has no card, so the line goes to the thread as it is.
STOPPED_COMMENT = "stopped_comment"
NUDGED = "nudged"
NUDGE_COMMENTED = "nudge_commented"
NUDGE_NO_DM = "nudge_no_dm"
NUDGE_DM_NOT_CONFIRMED = "nudge_dm_not_confirmed"
NUDGE_SELF = "nudge_self"
NUDGE_PREPARE_FAILED = "nudge_prepare_failed"

# A second person must approve: whom the request waits for, and how that ended without a write.
WAITING_FOR_APPROVER = "waiting_for_approver"
DECLINED_BY_APPROVER = "declined_by_approver"
EXPIRED_AT_APPROVER = "expired_at_approver"
# A change nobody asked for (``agentos.proposals.notice``): stopped, waiting for a
# connection, or nobody can tell whether it was made.
PROPOSAL_STOPPED = "proposal_stopped"
PROPOSAL_WAITS = "proposal_waits"
PROPOSAL_UNSURE = "proposal_unsure"

# Once a write had started, a later line cannot say what happened to it.
MAY_BE_WRITTEN = "an earlier attempt may already have been written"
_NO_CHANGE_CLAIMS = re.compile(
    r"[;,]?\s*(?:so )?nothing was (?:changed|written)\.?|\s*(?:please )?ask (?:me )?again[^.]*\.",
    re.IGNORECASE,
)


def after_write_started(line: str) -> str:
    """``line`` without "nothing was changed" or "ask again", and saying to check first."""
    kept = _NO_CHANGE_CLAIMS.sub("", line).rstrip(" .,;")
    return f"{kept}. Please check first: {MAY_BE_WRITTEN}."


def _event_line(kind: str, name: str, reason: str, url: str, guests: int, moved: bool) -> str:
    do, done = ("move", "moved") if moved else ("create", "created")
    if kind == FAILED_EVENT:
        return f"I couldn't {do} the event '{name}': {reason}"
    if kind == NOT_CONFIRMED_EVENT:
        return (
            f"I couldn't confirm whether the event '{name}' was {done}. "
            "Please check the calendar before you ask again."
        )
    if kind == EVENT_SINCE_DELETED:
        return f"The event '{name}' was {done} and has since been deleted."
    link = f" ({url})" if url else ""
    told = ""
    if guests:
        told = f" Google emails its {guests} guest{'' if guests == 1 else 's'}."
    return f"{done.capitalize()} the event '{name}'{link}.{told}"


# Kinds about the item a create made, not about the draft.
ITEM_NOTICES = (FILED, STOPPED_WATCH, STOPPED_UNREADABLE, DONE, STALE, CREATED)


def subject(tool_name: str, payload: dict) -> str:
    """The short name of what a task is about, for card and thread lines."""
    if tool_name in (
        "add_comment",
        "append_row",
        "nudge",
        "replace_section",
        "suggest_doc_edit",
        REPLACE_SLIDE_TEXT,
    ):
        return payload.get("item_title") or payload.get("item") or ""
    return payload.get("title", "")


def notice_text(
    kind: str,
    *,
    subject: str = "",
    reason: str = "",
    url: str = "",
    status: str = "",
    requester: str = "",
    days: int = 0,
    write_started: bool = False,
    count: int = 0,
    approver: str = "",
    task_kind: str = "",
    deck: bool = False,
) -> str:
    """The thread line for ``kind``. ``subject`` is the draft's or item's title, unescaped.
    ``count`` is how many edits a suggestion has, or how many guests an event.
    ``approver`` is the Slack ID of who must approve, or of who declined. ``deck`` says that
    what is created is a deck, not a Doc."""
    name = escape_slack(subject)
    check_first = f" Please check first: {MAY_BE_WRITTEN}." if write_started else ""
    if kind == WAITING_FOR_APPROVER:
        # A group is not mentioned here: that would page all of it, and each has a card.
        who = "someone in the approver group" if is_user_group(approver) else f"<@{approver}>"
        return f"You submitted '{name}'. Now {who} must approve it."
    if kind == DECLINED_BY_APPROVER:
        why = f": {escape_slack(reason)}" if reason else "."
        return f"<@{approver}> declined '{name}'{why}{check_first}"
    if kind == EXPIRED_AT_APPROVER:
        return (
            f"The request '{name}' expired: the second approval didn't come in time.{check_first}"
        )
    if kind == CARRY_ON_FAILED:
        line = (
            f"I couldn't carry on with '{name}': "
            "something went wrong on my side. Please ask me again."
        )
        return after_write_started(line) if write_started else line
    if kind == REMINDER:
        return (
            f"Reminder: <@{requester}>, the request "
            f"'{name}' is waiting for your approval in your DMs."
        )
    if kind == FAILED_CREATE:
        return f"I couldn't file '{name}': {escape_slack(reason)}"
    if kind == FILED:
        link = f" ({url})" if url else ""
        return f"Filed: {name}{link}. I'll tell you here when it's done."
    if kind == STOPPED_WATCH:
        return f"I've stopped watching '{name}'."
    if kind == STOPPED_UNREADABLE:
        return (
            f"I've stopped watching '{name}': I can no longer "
            "read it. It may have been deleted or moved out of the databases "
            "I can access."
        )
    if kind == DONE:
        return f"Your request '{name}' was marked {escape_slack(status)}."
    if kind == STALE:
        return f"No movement on '{name}' in {days} days."
    if kind == FAILED_COMMENT:
        return f"I couldn't comment on '{name}': {escape_slack(reason)}"
    if kind == NOT_CONFIRMED_COMMENT:
        return f"I couldn't confirm whether the comment was posted; please check {url}"
    if kind == COMMENTED:
        return f"Commented on {name} ({url})."
    if kind == COMMENTED_NO_APPROVAL:
        return f"Commented on '{name}' ({url}) (no approval needed: your admin's setting)."
    if kind == APPENDED:
        return f"Appended a row to {name} ({url})."
    if kind == FAILED_APPEND:
        return f"I couldn't append a row to '{name}': {escape_slack(reason)}"
    if kind == NOT_CONFIRMED_APPEND:
        return f"I couldn't confirm whether the row was appended; please check {url}"
    if kind == CREATED:
        return f"Created {name} ({url})."
    if kind == FAILED_CREATE_DOC:
        return f"I couldn't create '{name}': {escape_slack(reason)}"
    if kind == NOT_CONFIRMED_CREATE_DOC:
        return f"I couldn't confirm whether the {'deck' if deck else 'Doc'} was created; please check {url}"
    if task_kind == REPLACE_SLIDE_TEXT and kind == REPLACED:
        return f"Changed the text on a slide of {name} ({url})."
    if task_kind == REPLACE_SLIDE_TEXT and kind == FAILED_REPLACE_SECTION:
        return f"I couldn't change the slide in '{name}': {escape_slack(reason)}"
    if task_kind == REPLACE_SLIDE_TEXT and kind == NOT_CONFIRMED_REPLACE_SECTION:
        return f"I couldn't confirm whether the slide was changed; please check {url}"
    if kind == REPLACED:
        return f"Replaced a section of {name} ({url})."
    if kind == FAILED_REPLACE_SECTION:
        return f"I couldn't replace the section in '{name}': {escape_slack(reason)}"
    if kind == NOT_CONFIRMED_REPLACE_SECTION:
        return f"I couldn't confirm whether the section was replaced; please check {url}"
    if kind == SUGGESTED:
        return (
            f"Suggested an edit to a section of {name}. Its owner accepts or rejects "
            f"it in the Doc ({url})."
        )
    if kind == SUGGESTED_NO_APPROVAL:
        return (
            f"Suggested an edit to a section of {name} without an approval card, as your "
            f"admin set. Its owner accepts or rejects it in the Doc ({url})."
        )
    if kind == SUGGEST_ALREADY_ACCEPTED:
        return f"The section of {name} already reads as approved, so nothing is left to suggest ({url})."
    if kind == SUGGESTED_IN_DOC:
        word = "edit" if count == 1 else "edits"
        return (
            f"Suggested your {word} in {name}. Its owner accepts or rejects "
            f"{'it' if count == 1 else 'them'} in the Doc ({url})."
        )
    if kind == SUGGEST_IN_DOC_ALREADY_ACCEPTED:
        return f"{name} already has these changes, so nothing is left to suggest ({url})."
    if kind == FAILED_SUGGEST_EDIT:
        return f"I couldn't suggest an edit in '{name}': {escape_slack(reason)}"
    if kind == NOT_CONFIRMED_SUGGEST_EDIT:
        return f"I couldn't confirm whether the edit was suggested; please check {url}"
    if kind in (EVENT_WRITTEN, EVENT_SINCE_DELETED, FAILED_EVENT, NOT_CONFIRMED_EVENT):
        return _event_line(kind, name, escape_slack(reason), url, count, task_kind == MOVE_EVENT)
    if kind == STOPPED_COMMENT:
        return reason
    if kind == CALL_STOPPED:
        return f"'{name}' was not sent: {escape_slack(reason)}"
    if kind == NUDGED:
        return f"Nudged the assignee about '{name}': commented on the item and sent a DM."
    if kind == NUDGE_COMMENTED:
        return f"Commented on '{name}' as a nudge."
    if kind == NUDGE_NO_DM:
        return f"Commented on '{name}', but I couldn't DM the assignee."
    if kind == NUDGE_DM_NOT_CONFIRMED:
        return f"Commented on '{name}', but I couldn't confirm whether the DM was sent."
    if kind == NUDGE_SELF:
        return f"The assignee of '{name}' is you, so there's nobody to nudge."
    if kind == NUDGE_PREPARE_FAILED:
        return f"I couldn't prepare the nudge for '{name}'."
    raise ValueError(f"unknown notice kind {kind!r}")
