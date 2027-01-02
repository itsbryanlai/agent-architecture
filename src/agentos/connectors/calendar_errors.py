"""How Google Calendar's errors are told apart: the one table every caller uses.

The calendar calls raise ``CalendarError``, never a ``GoogleError``, so an error of a calendar is
never described as one of a Drive file. The status and a 403's reason say whether trying again
can help, as for Drive (``drive_errors``): a 429, a server error or a quota 403 passes on its own.
A free/busy answer that names an error for one calendar is raised as that error: a calendar that
could not be read is never reported as free.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio.exceptions import ApplicationError

from agentos.connectors.base import TRANSIENT, Entry
from agentos.connectors.drive_errors import google_cause
from agentos.connectors.google_calendar import CalendarError
from agentos.connectors.google_iam import DRIVE_DISABLED_REASONS, DRIVE_QUOTA_REASONS

_NOT_AVAILABLE = (
    "That calendar is not available to me right now. It may no longer be shared with my address."
)
_ACCESS_REFUSED = "Google Calendar refused this account's access, so I can't use it right now."
_BAD_REQUEST = "Google Calendar could not process that request."

# What a final refusal reads as; any other 4xx is a request Google could not process.
_FINAL = {401: _ACCESS_REFUSED, 403: _NOT_AVAILABLE, 404: _NOT_AVAILABLE, 410: _NOT_AVAILABLE}


def entry_for(err: BaseException) -> Entry | None:
    """What to do about a calendar error, or None when ``err`` is not one Google answered."""
    if not isinstance(err, CalendarError) or err.status is None:
        return None
    # 409 and 412: somebody else got there first. The caller looks, then decides again.
    if err.status in (408, 409, 412, 429) or err.status >= 500:
        return Entry(True, "")
    if err.status == 403 and err.reason in DRIVE_QUOTA_REASONS:
        return Entry(True, "")
    if err.status == 403 and err.reason in DRIVE_DISABLED_REASONS:
        return Entry(False, _ACCESS_REFUSED)
    return Entry(False, _FINAL.get(err.status, _BAD_REQUEST))


def is_final(err: BaseException) -> bool:
    """True when ``err`` is a calendar error that retrying cannot fix."""
    entry = entry_for(err)
    return entry is not None and not entry.retryable


def is_gone(err: BaseException) -> bool:
    """True when the calendar does not exist, or is not shared with the account, any more."""
    if not isinstance(err, CalendarError):
        return False
    if err.status == 403:
        return err.reason not in DRIVE_QUOTA_REASONS and err.reason not in DRIVE_DISABLED_REASONS
    return err.status in (404, 410)


def retry_failure(err: BaseException) -> ApplicationError | None:
    """The failure to raise for a retryable error that named its own wait, or None."""
    entry = entry_for(err)
    if entry is None or not entry.retryable or err.retry_after is None:
        return None
    return ApplicationError(
        str(err), type=type(err).__name__, next_retry_delay=timedelta(seconds=err.retry_after)
    )


def classify(err: BaseException) -> str:
    """What a calendar error means for the connection."""
    if not isinstance(err, CalendarError):
        return TRANSIENT
    return google_cause(err, entry_for(err))
