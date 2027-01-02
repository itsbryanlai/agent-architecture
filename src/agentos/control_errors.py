"""How the control plane's refusals map to HTTP statuses.

The JSON API and the web pages both turn a ``ControlPlane`` refusal into a
status and show its message, so the mapping lives here once.
"""

from agentos.access_diff import WideningNotAcknowledged
from agentos.agent_store import AgentNotFound, AgentStoreError, DraftChanged, WaitingForApproval
from agentos.audience import AudienceCheckUnavailable, AudienceError
from agentos.audience_pauses import NotPaused
from agentos.budgets import BudgetError, BudgetNotFound, InvalidBudget
from agentos.config import ConfigError
from agentos.connectors.google_calendar import CalendarError
from agentos.connectors.google_iam import GoogleError
from agentos.control import Forbidden
from agentos.custom_systems import SystemGone, SystemRefused
from agentos.grant_checker import GrantCheckUnavailable, GrantProblems
from agentos.grant_picks import GrantNotPicked
from agentos.members import InvalidMember, MemberError, MemberNotFound
from agentos.notion_webhook import WebhookTokenError
from agentos.request_lists import RequestListRefused
from agentos.setup_errors import SetupRefused
from agentos.slack_directory import InvalidSlackSearch
from agentos.switches import InvalidSwitch, SwitchError
from agentos.test_sets import TestSetError

STATUS_BY_ERROR: dict[type[Exception], int] = {
    Forbidden: 403,
    AgentNotFound: 404,
    MemberNotFound: 404,
    InvalidMember: 422,
    InvalidBudget: 422,
    InvalidSlackSearch: 422,
    BudgetNotFound: 404,
    BudgetError: 409,
    InvalidSwitch: 422,
    SwitchError: 409,
    AgentStoreError: 409,
    DraftChanged: 409,
    WaitingForApproval: 409,
    MemberError: 409,
    ConfigError: 422,
    GrantProblems: 409,
    GrantCheckUnavailable: 502,
    GoogleError: 502,
    CalendarError: 502,
    AudienceError: 409,
    AudienceCheckUnavailable: 502,
    NotPaused: 409,
    WebhookTokenError: 409,
    WideningNotAcknowledged: 409,
    GrantNotPicked: 409,
    RequestListRefused: 409,
    TestSetError: 409,
    SetupRefused: 409,
    SystemRefused: 409,
    SystemGone: 404,
}

REFUSALS = tuple(STATUS_BY_ERROR)


def status_of(err: Exception) -> int | None:
    """The status for a refusal the control plane raises, or None for anything else.

    The nearest class in the error's own hierarchy decides, so ``AgentNotFound``
    is a 404 although its parent ``AgentStoreError`` is a 409.
    """
    for cls in type(err).__mro__:
        if cls in STATUS_BY_ERROR:
            return STATUS_BY_ERROR[cls]
    return None


# Behind a CDN or proxy (Cloudflare) an origin's 502 and 504 are replaced by the
# proxy's own error page, so the message is lost. An HTML page says 503 instead.
_PAGE_STATUS = {502: 503, 504: 503}


def page_status(status: int) -> int:
    """The status for a refusal shown as a web page: never 502 or 504."""
    return _PAGE_STATUS.get(status, status)
