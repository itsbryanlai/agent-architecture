"""The web console: server-rendered pages over the control plane, behind Slack sign-in.

Every page action calls the same ``ControlPlane`` method as the JSON API, with the
signed-in user as the actor, so the two share one role layer. This module decides
nothing about who may do what: it hides controls the role cannot use and shows the
control plane's refusal, with the message and status the API maps (``control_errors``),
when a forged request gets past that.

Requests. A page needs a live session whose tenant is the tenant in the path. A user
who has lost every role sees a "no access" page. A form post is accepted only with
the session's CSRF token (the process-wide Origin check is in ``control_api``). The
form body is parsed here, so the app needs no multipart dependency.

Pages are Jinja2 templates with autoescape on: a definition holding markup is shown
as text.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import re
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, urlencode

import yaml
from fastapi import FastAPI
from jinja2 import Environment, FileSystemLoader, StrictUndefined, select_autoescape
from markupsafe import Markup, escape
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from agentos import ids
from agentos.access_diff import (
    FORM_WARNING,
    AccessChanged,
    WideningNotAcknowledged,
    drive_key,
    listed,
    same_name,
)
from agentos.actions_view import (
    action_hints,
    action_sections,
    approver_choices,
    approver_rows,
    list_action_rows,
)
from agentos.activity_view import (
    Namer,
    by_day,
    channels_in,
    describe,
    entries,
    nobody_asked,
    people_in,
)
from agentos.agent_feedback import FEEDBACK_DAYS
from agentos.agent_health import UNAVAILABLE
from agentos.agent_store import (
    DRAFT,
    PENDING,
    PUBLISHED,
    SUPERSEDED,
    AgentNotFound,
    AgentStoreError,
    AgentSummary,
    AgentVersionRecord,
    DraftChanged,
    Replaces,
    VersionChanged,
    WaitingForApproval,
    live_version,
    open_version,
)
from agentos.assistant import ASSISTANT_NAME
from agentos.audience import (
    AudienceError,
    AudienceNotConfirmed,
    TriggerOutsideAudience,
    counted,
)
from agentos.audience_pauses import REASON_TEXT
from agentos.budgets import PLATFORM as PLATFORM_CAP
from agentos.budgets import STOP_REASON as BUDGET_REACHED
from agentos.budgets import TENANT as TENANT_BUDGET
from agentos.budgets import BudgetNotFound, InvalidBudget
from agentos.config import (
    AGENT_ID_PATTERN,
    ASSISTANT_ID,
    DRIVE_ID,
    MAX_PARTNERS,
    SETUP_ID,
    AgentVersion,
    ConfigError,
    effective_actions,
)
from agentos.connectors.google_iam import (
    MIME_DOC,
    MIME_FOLDER,
    MIME_SLIDES,
    TEMPLATE_MIMES,
    DriveItem,
    GoogleError,
)
from agentos.connectors.manifest import ToolSpec, selectable_actions
from agentos.connectors.notion import normalize_id
from agentos.connectors.registry import connector_words
from agentos.control import (
    DECISIONS_OFF,
    ControlPlane,
    DriveLocation,
    Forbidden,
    Principal,
    RoleForbidden,
)
from agentos.control_errors import REFUSALS, page_status, status_of
from agentos.crypto_keys import TenantKeyError
from agentos.decision_check_view import (
    RUN_REFUSED,
    DecisionRefusal,
    check_doubts,
    decision_rows,
)
from agentos.decision_checks import CASES_MAX, LinksRefused
from agentos.drive_connections import USER
from agentos.findings import WINDOW, sentence
from agentos.google_signin import (
    ACCESS_MISSING,
    GOOGLE_CALLBACK_PATH,
    NOT_WORKSPACE,
    AccessMissing,
    GoogleSignInError,
    NotWorkspaceAccount,
)
from agentos.google_signin import (
    authorize_url as google_authorize_url,
)
from agentos.grant_checker import GrantCheckUnavailable, GrantProblems
from agentos.grant_picks import GrantNotPicked
from agentos.hidden_text import has_hidden, mark_hidden, read_as
from agentos.knowledge.reads import CONTENT_FULL_TEXT
from agentos.members import (
    ADMIN,
    CREATOR,
    ROLES,
    InvalidMember,
    MemberError,
    MemberNotFound,
    MemberRecord,
    may_edit_agent,
)
from agentos.notion_picker import (
    NOTION_CALLBACK_PATH,
    Flow,
    NotionPickerError,
)
from agentos.notion_picker import (
    authorize_url as notion_authorize_url,
)
from agentos.own_assistant_auth import OwnAssistantConfig
from agentos.request_lists import (
    NO_COLUMN,
    TITLE_MAX,
    Answers,
    ListPlan,
    RequestListRefused,
    mapping_words,
)
from agentos.sessions import SESSION_LIFETIME, session_hash
from agentos.setup_chat import CardItem
from agentos.setup_tools import SetupTools
from agentos.slack_directory import GROUP, PERSON, SlackMatch, search_key
from agentos.slack_install import (
    INSTALL_CALLBACK_PATH,
    INSTALL_COOKIE,
    INSTALL_COOKIE_SECONDS,
    INSTALL_PATH,
    SlackInstallError,
    grant_from_response,
    new_install_state,
    read_install_cookie,
)
from agentos.slack_install import (
    authorize_url as install_authorize_url,
)
from agentos.slack_names import CHANNEL_ID, PageNames
from agentos.slack_signin import (
    CALLBACK_PATH,
    LOGIN_COOKIE,
    LOGIN_COOKIE_PATH,
    LOGIN_COOKIE_SECONDS,
    RETURN_COOKIE,
    SESSION_COOKIE,
    SlackSignInError,
    authorize_url,
    identity_from_token_response,
    login_cookie_value,
    new_login_values,
    read_login_cookie,
    read_return_cookie,
    read_session_cookie,
    return_cookie_value,
    session_cookie_value,
)
from agentos.switches import CALENDAR, DRIVE
from agentos.test_sets import (
    EXPECT_LABELS,
    FAILED,
    HAND_OFF,
    PASS,
    RUNNING,
    WRITE,
    CaseResult,
    QuestionRefused,
    TestCase,
    TestRun,
    TestSetError,
    case_targets,
)
from agentos.test_sets import REASON_TEXT as CASE_REASON_TEXT
from agentos.tool_names import action_words
from agentos.trigger_view import (
    LOOKS,
    WorkForm,
    WorkRow,
    happens_choices,
    happens_notes,
    may_propose_words,
    skipped_hour,
    source_problem,
    turned_off_here,
    work_row,
    zone_choices,
    zone_problem,
)
from agentos.triggers import MAX_TRIGGERS, WEEK, known_zone
from agentos.usage import NO_TEAM

log = logging.getLogger("agentos.web_ui")

CONSOLE_FORM_PREFIXES = ("/ui/", "/logout")
MAX_FORM_BYTES = 256 * 1024
# A repeated row (route_<channel>=<agent>&) is 16 bytes or more, so this bound does not
# cut off a form that fits the size limit, and it caps the parsing work on the event loop.
MAX_FORM_FIELDS = MAX_FORM_BYTES // 16
AUDIT_PAGE = 50
# What the built-in parts are called on the pages. No agent definition may take their IDs.
BUILT_IN_NAMES = {ASSISTANT_ID: ASSISTANT_NAME, SETUP_ID: "Setup assistant"}
# How many people or agents a page lists before it offers the next ones.
LIST_PAGE = 20
# Turning these off stops a whole organisation, so the form asks for a confirmation.
CONFIRMED_SWITCHES = ("all_agents", "writes")

SKELETON = """\
name: My agent
description: What this agent is for.
system_prompt: |
  You are a helpful agent.
max_steps: 8
actions: []
grants:
  notion:
    databases: []
    pages: []
"""

# What a page may announce after a change. A page is chosen by a fixed key in the
# redirect, never by text in the URL.
NOTICES = {
    "created": "Agent created as a draft.",
    "draft": "New draft created.",
    "saved": "Draft saved.",
    "submitted": "Submitted for approval.",
    "withdrawn": "Withdrawn; the version is a draft again.",
    "rejected": "Rejected; the version is a draft again.",
    "published": "Published.",
    "picked": "Added to this draft.",
    "actions-added": "This draft already had what you chose. The actions you ticked were added.",
    "already-there": "This draft already has what you chose. Nothing changed.",
    "list-created": "Your request list is in Notion, and this draft uses it.",
    "grant-removed": "Removed from this draft. Nothing changed in Notion.",
    "consent-revoked": "Your Notion sign-in is no longer kept. The nightly check will show "
    "your grants as cannot verify.",
    "resumed": "Resumed; the agent answers in that channel again.",
    "member-added": "Added. They can sign in now.",
    "member-role": "Role changed.",
    "member-removed": "Removed. They can't sign in any more.",
    "budget-set": "Budget saved.",
    "budget-removed": "Budget removed.",
    "switch-off": "Turned off. Work already finished is not undone.",
    "switch-on": "Turned back on.",
    "channel-saved": "Saved. Agents follow it within seconds.",
    "routing-saved": "Saved. Agents follow it within seconds.",
    "approval-policy-saved": "Saved. It applies from the next request.",
    "findings-on": "Saved. People get the message about what to fix every week.",
    "findings-off": "Saved. Nobody gets the weekly message. What to fix is still on each "
    "agent's Feedback page.",
    "finding-fixed": "Closed. It is listed again if it keeps going wrong.",
    "finding-not-a-problem": "Closed. It is listed again if it happens twice as often.",
    "notion-connected": "Notion connected.",
    "notion-disconnected": "Notion disconnected.",
    "drive-connected": "Google Drive connected. Share folders and files with the address on this page.",
    "drive-user-connected": "Google Drive connected as the agent's Google account. Share folders "
    "and files with the address on this page; files shared with the built-in address need "
    "sharing again with this one.",
    "drive-disconnected": "Google Drive disconnected. Agents can't read or change anything there.",
    "drive-user-disconnected": "Google Drive disconnected. Agents can't read or change anything there.",
    "calendar-connected": "Google Calendar connected. Share calendars with the address on this page.",
    "calendar-user-connected": "Google Calendar connected as the agent's Google account. Share "
    "calendars with the address on this page; calendars shared with the built-in address need "
    "sharing again with this one.",
    "system-connected": "Connected. Choose what agents may use there.",
    "system-tools-saved": "Saved.",
    "system-tool-allowed": "Allowed. Agents can use it again.",
    "system-tool-off": "Turned off.",
    "system-looked": "This is what the system offers now.",
    "system-renamed": "Saved.",
    "system-disconnected": "Disconnected. Agents can't use that system any more.",
    "calendar-disconnected": "Google Calendar disconnected. Agents can't read or change calendars "
    "any more.",
    "drive-picked": "Google Drive grants added to the draft.",
    "drive-removed": "Google Drive grant removed from the draft.",
    "form-added": "Form added.",
    "form-removed": "Form removed from the draft.",
    "calendar-added": "Calendar added.",
    "calendar-busy-only": "Calendar added. It is shared with the agent for free and busy times only: "
    "the agent sees when it is free, and no titles.",
    "calendar-look-only": "Calendar added. It is shared with the agent only to look. To let it "
    "create or move events, choose “Make changes to events” in Google Calendar.",
    "calendar-removed": "Calendar removed.",
    "actions-saved": "Actions saved.",
    "may-ask-saved": "Saved. It applies once this change is on.",
    "approver-saved": "Saved. It applies once this change is on.",
    "assistant-disconnected": "Disconnected. It can't read or change anything any more.",
    "webhook-confirmed": "Webhook token confirmed. Signed events are accepted.",
    "webhook-cleared": "Webhook token cleared. A new handshake is accepted.",
}

# The same for a step on the test questions. The page opens there and says it there.
TEST_NOTICES = {
    "case-added": "Question added.",
    "case-unset": "Question added. Now choose what the agent should do with it.",
    "case-expect": "Saved what the agent should do.",
    "case-removed": "Question removed.",
    "test-run": "The tests are running. Results appear here, and you get a Slack message when "
    "they finish.",
}

# The same for the decisions a version is checked on.
DECISION_NOTICES = {
    "decision-added": "Decision added.",
    "decision-changed": "Decision saved.",
    "decision-removed": "Decision removed.",
    "place-added": "Added to the places this decision should find.",
    "decision-check": "The run has started. Results appear here, and you get a Slack message when "
    "it finishes.",
}

# The same for work an agent does by itself, on the page of a version and on the agent's.
WORK_NOTICES = {
    "work-added": "Added. It starts once this change is on.",
    "work-removed": "Removed. It stops once this change is on.",
    "work-paused": "Paused. It doesn't run until someone resumes it.",
    "work-resumed": "Resumed.",
}
# The part of the page a step's notice is said in.
NOTICE_PARTS = (
    dict.fromkeys(TEST_NOTICES, "#tests")
    | dict.fromkeys(DECISION_NOTICES, "#decisions")
    | dict.fromkeys(WORK_NOTICES, "#by-itself")
)

# What the version page shows after a refused publish. Like NOTICES, the redirect
# carries a fixed key, never the error text.
REFUSED = {
    "version-changed": "The version changed since you opened it; review it again and publish.",
}

# The notice of a new draft that found one open. It names a person, so the page words it.
ALREADY_OPEN = "already-open"

_TEMPLATES = Path(__file__).parent / "templates"
_STATIC = Path(__file__).parent / "static"
ASSETS = {
    name: ((_STATIC / name).read_bytes(), media_type)
    for name, media_type in (
        ("console.css", "text/css; charset=utf-8"),
        ("console.js", "application/javascript; charset=utf-8"),
    )
}
# In their address, so a page never meets the styles or script of another release.
ASSET_VERSION = hashlib.sha256(b"".join(body for body, _ in ASSETS.values())).hexdigest()[:12]
_env = Environment(
    loader=FileSystemLoader(_TEMPLATES),
    autoescape=select_autoescape(default=True, default_for_string=True),
    undefined=StrictUndefined,
)


def _stamp(value: datetime | None) -> str:
    return "" if value is None else value.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")


def _usd(value: Decimal) -> str:
    """Dollars and cents; under a dollar two more digits, or most calls would read as zero."""
    return _usd2(value) if value >= 1 else f"${value:,.4f}"


def _usd2(value: Decimal) -> str:
    return f"${value:,.2f}"


def _ago(then: datetime, now: datetime) -> str:
    """How long ago in words, in the largest whole unit."""
    minutes = int((now - then).total_seconds() // 60)
    for unit, size in (("day", 24 * 60), ("hour", 60), ("minute", 1)):
        if minutes >= size:
            count = minutes // size
            return f"{count} {unit}{'' if count == 1 else 's'} ago"
    return "just now"


_env.filters["stamp"] = _stamp


def _reveal(value: Any, strict: bool = False) -> Markup:
    """Text someone else wrote, escaped, with hidden characters set apart as their codes."""
    text = mark_hidden(str(value), lambda codes: f"\0{codes}\1", strict)
    # No NUL or SOH is left in the text itself: both are hidden characters.
    marked = str(escape(text)).replace("\0", '<mark title="hidden characters">')
    return Markup(marked.replace("\1", "</mark>"))


_env.filters["reveal"] = _reveal
_env.filters["action_words"] = action_words
_env.filters["notion_id"] = normalize_id
_env.filters["listed"] = listed
_env.filters["capitalize_first"] = lambda text: text[:1].upper() + text[1:]
_env.filters["agent_label"] = lambda agent_id: BUILT_IN_NAMES.get(agent_id, agent_id)
# A one-time token for a form that must not repeat, such as a new draft.
_env.globals["new_token"] = lambda: uuid.uuid4().hex
_env.globals["content_full_text"] = CONTENT_FULL_TEXT
_env.globals["pause_reason"] = lambda code: REASON_TEXT.get(code, code)
_env.globals["asset_version"] = ASSET_VERSION
_env.globals["connector_name"] = lambda tenant_id, name: connector_words(tenant_id, name).label
_env.globals["page_size"] = LIST_PAGE
_env.globals["week"] = WEEK
_env.globals["max_partners"] = MAX_PARTNERS
_env.globals["looks"] = LOOKS
_env.globals["as_is"] = str  # for words the page escapes itself
_env.filters["merge"] = lambda fields, more: {**fields, **more}
_env.filters["day"] = lambda value: _day(value)
_env.filters["initials"] = lambda name: "".join(word[0] for word in name.split()[:2]).upper()
_env.filters["usd"] = _usd
_env.filters["usd2"] = _usd2
_env.filters["state_words"] = lambda status: STATE_WORDS[status]


def recent_months(now: datetime, count: int = 12) -> list[str]:
    """The current UTC month and the ones before it, newest first, as YYYY-MM."""
    now = now.astimezone(UTC)
    index = now.year * 12 + now.month - 1
    return [f"{(i // 12):04d}-{(i % 12) + 1:02d}" for i in range(index, index - count, -1)]


def _feedback_days(raw: str) -> int:
    """The feedback window the query asked for: one of the fixed choices, else the default."""
    return int(raw) if raw.isdigit() and int(raw) in FEEDBACK_DAYS else FEEDBACK_DAYS[0]


# --- definitions as YAML text ----------------------------------------------------------


class _Dumper(yaml.SafeDumper):
    pass


def _str_representer(dumper: yaml.SafeDumper, data: str) -> yaml.ScalarNode:
    style = "|" if "\n" in data else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", data, style=style)


_Dumper.add_representer(str, _str_representer)


def definition_text(definition: dict[str, Any]) -> str:
    return yaml.dump(
        definition, Dumper=_Dumper, sort_keys=False, allow_unicode=True, default_flow_style=False
    )


def parse_definition(text: str) -> dict[str, Any]:
    """The definition a textarea holds. A problem is a ``ConfigError``, like the store's own."""
    try:
        parsed = yaml.safe_load(text)
    except yaml.YAMLError as err:
        mark = getattr(err, "problem_mark", None)
        where = f" at line {mark.line + 1}" if mark is not None else ""
        problem = getattr(err, "problem", None) or "syntax error"
        raise ConfigError(f"the definition is not valid YAML{where}: {problem}") from err
    if not isinstance(parsed, dict):
        raise ConfigError("the definition must be a YAML mapping of fields")
    return parsed


def grant_rows(agent, review, creator_access=None, twins=None) -> list[dict[str, Any]]:
    """The version's grants as table rows: the creator's label and ID, who picked each from
    Notion, the nightly creator-access verdict, and (for an admin, on a draft or pending
    version) the live title and parent. ``twins`` are the grants that share a name (see
    ``same_name``)."""
    live = {}
    if review is not None and review.reports:
        live = {normalize_id(r.database_id): r for r in review.reports}
    picks = {} if review is None else review.picks
    access = {} if creator_access is None else creator_access
    rows = []
    for kind, grant in (
        *(("database", g) for g in agent.grants.notion_databases),
        *(("page", g) for g in agent.grants.notion_pages),
    ):
        key = normalize_id(grant.id)
        rows.append(
            {
                "label": grant.name,
                "kind": kind,
                "id": grant.id,
                "twin": (twins or {}).get((kind, key)),
                "pick": picks.get(key),
                "live": live.get(key),
                "access": access.get(key),
                "words": mapping_words(
                    grant.status_prop,
                    grant.done_values,
                    grant.requested_by_prop,
                    grant.assignee_prop,
                )
                if kind == "database"
                else [],
            }
        )
    return rows


# Reading one list takes a few Notion requests, so a page sets up this many at a time.
LISTS_AT_ONCE = 5
_LIST_ROLES = ("status", "requested_by", "assignee")
_NONE = "none"  # the form's "None of these"; a column's name is sent after "="


@dataclass
class ListSetup:
    """One chosen Notion list on its way into the draft, as the page shows it."""

    database: str
    title: str
    plan: ListPlan | None = None
    error: str | None = None
    # The form fields already answered, carried by the next form.
    answered: list[tuple[str, str]] = field(default_factory=list)


def _list_answers(ctx: Ctx) -> dict[str, str | list[str]]:
    """What a list's form says about its columns. A question left open is left out."""
    answers: dict[str, str | list[str]] = {}
    for role in _LIST_ROLES:
        value = ctx.get(f"role_{role}")
        if value:
            answers[role] = NO_COLUMN if value == _NONE else value.removeprefix("=")
    if finished := ctx.getlist("finished"):
        answers["finished"] = finished
    return answers


def _answer_fields(answers: Answers) -> list[tuple[str, str, str]]:
    """The form fields that say ``answers`` again: the role, the field and its value."""
    fields = []
    for role in _LIST_ROLES:
        if role in answers:
            value = f"={answers[role]}" if answers[role] else _NONE
            fields.append((role, f"role_{role}", value))
    return fields + [("finished", "finished", value) for value in answers.get("finished", ())]


def _list_actions(request: Request, ctx: Ctx) -> list[str] | None:
    """The actions ticked for a list so far, or None before the person was asked."""
    if request.method == "GET":
        carried = request.query_params.get("actions")
        return None if carried is None else _ids(carried)
    return ctx.getlist("action") if ctx.get("list_actions") == "yes" else None


def _ids(raw: str) -> list[str]:
    return [part for part in raw.split(",") if part]


# --- one request -----------------------------------------------------------------------


@dataclass
class Ctx:
    """Who is asking, in which tenant, and what the form (if any) carried."""

    tenant_id: str
    user_id: str
    role: str
    principal: Principal
    csrf: str
    plane: ControlPlane
    config_admins: tuple[str, ...]
    now: datetime
    names: PageNames
    form: dict[str, str] = field(default_factory=dict)
    # The name of each agent this page may show by name, by agent ID.
    agent_names: dict[str, str] = field(default_factory=dict)
    # Whether the page may lead to connecting the person's own AI assistant.
    own_assistant: bool = False

    @property
    def is_admin(self) -> bool:
        return self.role == ADMIN

    def agent(self, agent_id: str) -> str:
        """The agent's name, or its ID while it has none."""
        return BUILT_IN_NAMES.get(agent_id) or self.agent_names.get(agent_id, agent_id)

    def person(self, user_id: str) -> str:
        return self.names.users.get(user_id, user_id)

    async def name_agents(self) -> None:
        self.agent_names = await self.plane.agent_names(self.tenant_id, self.principal)

    def get(self, name: str) -> str:
        return self.form.get(name, "")

    def getlist(self, name: str) -> list[str]:
        """Every value posted under a repeated field (a checkbox per item)."""
        return list(getattr(self.form, "lists", {}).get(name, []))


@dataclass
class Listing:
    """One page of a list, and what was searched for."""

    rows: list[Any]
    query: str
    page: int
    matches: list[Any]  # every row that matches, on every page

    @property
    def total(self) -> int:
        return len(self.matches)

    @property
    def more(self) -> bool:
        return self.page * LIST_PAGE < self.total

    @classmethod
    def of(
        cls, request: Request, ctx: Ctx, rows: list[Any], words: Callable[[Any], str]
    ) -> Listing:
        """The rows whose words hold the page's ``q``, and of those the page asked for."""
        query = _asked(request, ctx, "q")
        wanted = search_key(query)
        found = [row for row in rows if wanted in search_key(words(row))] if wanted else rows
        raw = _asked(request, ctx, "page")
        last = max(1, -(-len(found) // LIST_PAGE))
        page = (
            min(max(int(raw), 1), last) if raw.isascii() and raw.isdigit() and len(raw) < 7 else 1
        )
        start = (page - 1) * LIST_PAGE
        return cls(found[start : start + LIST_PAGE], query, page, found)


# What a version's status is called on the pages, and the tone of its mark.
STATE_WORDS = {
    DRAFT: ("Not on yet", ""),
    PENDING: ("Waiting for approval", "warn"),
    PUBLISHED: ("On", "ok"),
    SUPERSEDED: ("Was on before", ""),
}

# The parts of a version's page a link may lead to.
PARTS = (
    "access",
    "actions",
    "may-ask",
    "instructions",
    "audience",
    "by-itself",
    "tests",
    "definition",
)


@dataclass(frozen=True)
class LiveState:
    """Whether an agent that has a published version answers, in words."""

    words: str
    tone: str = ""
    need: str = ""  # what is wrong, when someone has to act on this agent
    answering: bool = False


def live_state(
    *, off: bool, broken: bool, budget: tuple[str, str] | None, paused: int
) -> LiveState:
    """The state of a published agent, the same on the list and on its page. ``budget`` is
    ``BudgetStops.of``. The organisation's budget and the platform's limit stop every agent, so
    they are no need of one agent: the pages say it once."""
    if off:
        return LiveState("Turned off")
    if broken:
        need = "It can't read something it was given, so it isn't answering."
        return LiveState("Not working", "bad", need)
    if budget is not None:
        scope, reason = budget
        words = "Over budget" if reason == BUDGET_REACHED else "Cost not known"
        need = (
            "It has used up its budget for this month, so it isn't answering."
            if reason == BUDGET_REACHED
            else "Some of its cost this month is not known, so it isn't answering."
        )
        return LiveState(words, "bad", "" if scope in (TENANT_BUDGET, PLATFORM_CAP) else need)
    if paused:
        where = "one channel" if paused == 1 else f"{paused} channels"
        need = f"It stopped answering in {where} until someone confirms who can see it there."
        return LiveState(f"Paused in {where}", "warn", need, answering=True)
    return LiveState("On", "ok", answering=True)


@dataclass(frozen=True)
class AgentRow:
    """An agent in the list: its state, and whether its open version waits for this person's
    approval."""

    agent: AgentSummary
    name: str
    state: LiveState
    review: bool = False

    @property
    def needs_you(self) -> bool:
        return self.review or bool(self.state.need)


@dataclass(frozen=True)
class CaseRow:
    """A test question with its result in the latest run. Either may be missing: a new
    question has no result, and a result outlives a question that was removed."""

    case: TestCase | None
    result: CaseResult | None

    @property
    def case_id(self) -> str:
        return (self.case or self.result).case_id


def case_rows(cases: list[TestCase], run: TestRun | None) -> list[CaseRow]:
    """The questions with their results: those that did not pass first, then as added."""
    results = {} if run is None else {r.case_id: r for r in run.results}
    rows = [CaseRow(c, results.pop(c.case_id, None)) for c in cases]
    rows += [CaseRow(None, result) for result in results.values()]
    return sorted(rows, key=lambda row: row.result is None or row.result.outcome == PASS)


def case_names(agent: AgentVersion, specialists: dict[str, str]) -> dict[str, dict[str, str]]:
    """``case_targets`` with the names a person reads. ``specialists`` are the names of the
    published agents. Targets that read the same carry their ID."""
    named = case_targets(agent)
    named[HAND_OFF] |= specialists
    for names in named.values():
        alike = Counter(read_as(name) for name in names.values())
        for target, name in names.items():
            if alike[read_as(name)] > 1:
                names[target] = f"{name} (ID {target})"
    return named


def case_choices(
    agent: AgentVersion, named: dict[str, dict[str, str]], tools: Mapping[str, ToolSpec]
) -> list[tuple[str, dict[str, str]]]:
    """What a question's one select offers beside "Refuse": groups of form value to name."""
    drafts = any(name in tools and tools[name].is_write for name in effective_actions(agent))
    return [
        (EXPECT_LABELS[expect], {f"{expect}:{target}": name for target, name in names.items()})
        for expect, names in named.items()
        if names and (expect != WRITE or drafts)
    ]


@dataclass(frozen=True)
class CaseRefusal:
    """A refused form of the test questions, and what was typed in it."""

    case_id: str  # "" is the form that adds a question
    choice: str
    question: str = ""
    of_question: bool = False
    text: str = ""


@dataclass(frozen=True)
class Person:
    """Someone with access: a stored role, an admin set outside the console, or both."""

    user_id: str
    configured: bool
    record: MemberRecord | None = None


class Form(dict):
    """The posted fields (the first value of each) and every value of a repeated field."""

    lists: dict[str, list[str]]


_DECK_ACTION = "create_slides_from_template"
_TEMPLATE_GONE = (
    "That template is not an untrashed Google Doc or Google Slides deck the workspace's Drive "
    "account can see."
)


def _is_destination(item: DriveItem) -> bool:
    """A place a templated Doc can be created: a folder inside a shared drive. A folder in
    My Drive cannot hold a new Doc, and a shared drive's root is not offered."""
    return item.kind == "folder" and bool(item.drive_id)


def _is_destination_folder(location: DriveLocation) -> bool:
    """The location read is a live folder inside a shared drive (a drive's own root is not)."""
    file = location.file
    return (
        not location.shared_drive
        and file.mime_type == MIME_FOLDER
        and not file.trashed
        and bool(file.drive_id)
    )


def _bad_ids(*values: str) -> bool:
    """True when any non-empty picker ID is not shaped like a Drive ID: the ID goes into a
    Google path and query, so a crafted one is refused before any Google call."""
    return any(value and not DRIVE_ID.fullmatch(value) for value in values)


_SHA256 = re.compile(r"[0-9a-f]{64}")
# Each picked Sheet costs one Sheets API read on the tab page and one on saving it, and Google
# allows about 60 reads a minute per account: 20 keeps one round under that.
MAX_SHEETS_PER_PICK = 20
_TOO_MANY_SHEETS = (
    f"Pick at most {MAX_SHEETS_PER_PICK} Sheets at a time. Nothing was added. Pick fewer, "
    "add them, then choose from Google Drive again for the rest."
)
_NOT_A_DRIVE_ID = "That is not an item from the Drive list. Choose from Google Drive again."


def _asked(request: Request, ctx: Ctx, name: str) -> str:
    """What a list was searched for, or its page. A form carries them along, so a page shown
    again after a refusal is where the person was."""
    return (request.query_params.get(name) or ctx.get(name)).strip()[:500]


def _query_day(request: Request) -> date | None:
    try:
        return date.fromisoformat(request.query_params.get("day", ""))
    except ValueError:
        return None


def _redirect(url: str) -> RedirectResponse:
    return RedirectResponse(url, status_code=303)


def _forward(url: str, site: str) -> HTMLResponse:
    """Send the browser on to another site after a form POST. A redirect would be a form
    navigation, and browsers check form-action on every hop of it; the refresh is not."""
    return _page("forward.html", url=url, site=site)


def _page(template: str, status: int = 200, **values: Any) -> HTMLResponse:
    values.setdefault("ctx", None)
    values.setdefault("notice", None)
    return HTMLResponse(_env.get_template(template).render(**values), status_code=status)


def wants_fragment(request: Request) -> bool:
    """Whether the page's script asks, for the changed parts of the page only."""
    return request.headers.get("x-fragment") == "yes"


def _message(title: str, text: str, status: int, ctx: Ctx | None = None, back: str | None = None):
    tone = "error" if status >= 400 else "notice"
    return _page("message.html", status, title=title, text=text, tone=tone, back=back, ctx=ctx)


def _cookie_options(secure: bool) -> dict[str, Any]:
    return {"httponly": True, "secure": secure, "samesite": "lax"}


class PageOutOfDate(AgentStoreError):
    """A form that does not say which definition it was made from, such as one loaded
    before the console asked. Nobody changed anything, so nobody is named."""

    def __init__(self) -> None:
        super().__init__("This page is out of date. Copy your text and open the latest.")


class WebUI:
    def __init__(self, app: FastAPI, own_assistant: bool = False):
        # The conversation's pages build on this module.
        from agentos.web_talk import TalkPages, card_ref

        self.app = app
        # Whether the pages lead to connecting a person's own AI assistant.
        self.own_assistant = own_assistant
        self._card_ref = card_ref
        app.add_route("/", self.index, methods=["GET"])
        app.add_route("/login", self.login, methods=["GET"])
        app.add_route(CALLBACK_PATH, self.callback, methods=["GET"])
        app.add_route("/logout", self.logout, methods=["POST"])
        base = "/ui/{tenant_id}"
        agent = base + "/agents/{agent_id}"
        version = agent + "/versions/{version:int}"
        self.route("GET", base, self.tenant_home)
        self.route("GET", base + "/agents", self.agents)
        self.route("POST", base + "/agents", self.add_agent)
        self.route("GET", base + "/new-agent", self.new_agent)
        # Before the page of an agent: "new" is no agent's ID (``ControlPlane.add_agent``).
        self.talk = TalkPages(self)
        self.route("GET", agent, self.agent)
        self.route("GET", agent + "/feedback", self.feedback)
        self.route("POST", agent + "/findings/close", self.close_finding)
        self.route("POST", agent + "/channels/{channel}/resume", self.resume_channel)
        self.route("POST", agent + "/by-itself/{trigger_id}/pause", self.pause_work)
        self.route("POST", agent + "/by-itself/{trigger_id}/resume", self.resume_work)
        self.route("POST", agent + "/drafts", self.new_draft)
        self.route("GET", version, self.version)
        self.route("POST", version + "/edit", self.edit_draft)
        self.route("POST", version + "/actions", self.set_actions)
        self.route("POST", version + "/may-ask", self.set_may_ask)
        self.route("POST", version + "/approvers", self.set_approver)
        self.route("POST", version + "/by-itself", self.add_work)
        self.route("POST", version + "/by-itself/remove", self.remove_work)
        self.route("POST", version + "/check-grants", self.check_grants)
        self.route("POST", version + "/pick/start", self.pick_start)
        self.route("GET", version + "/pick", self.pick_page)
        self.route("POST", version + "/pick/choose", self.pick_choose)
        self.route("POST", version + "/pick/list", self.pick_list)
        self.route("POST", version + "/pick/create", self.pick_create)
        self.route("POST", version + "/pick/revoke", self.pick_revoke)
        self.route("POST", version + "/notion/remove", self.notion_remove)
        self.route("GET", version + "/drive/pick", self.drive_pick_page)
        self.route("POST", version + "/drive/pick/choose", self.drive_pick_choose)
        self.route("GET", version + "/drive/pick/tabs", self.drive_tab_page)
        self.route("POST", version + "/drive/pick/tabs", self.drive_tab_choose)
        self.route("GET", version + "/drive/pick/template", self.drive_template_page)
        self.route("POST", version + "/drive/pick/template", self.drive_template_choose)
        self.route("GET", version + "/drive/pick/section", self.drive_section_page)
        self.route("POST", version + "/drive/pick/section", self.drive_section_choose)
        self.route("POST", version + "/drive/remove", self.drive_remove)
        self.route("POST", version + "/form/add", self.form_add)
        self.route("POST", version + "/form/remove", self.form_remove)
        self.route("POST", version + "/calendar/add", self.calendar_add)
        self.route("POST", version + "/calendar/remove", self.calendar_remove)
        self.route("POST", version + "/test-cases", self.add_test_case)
        self.route("POST", version + "/test-cases/{case_id}/expect", self.set_case_expect)
        self.route("POST", version + "/test-cases/{case_id}/remove", self.remove_test_case)
        self.route("GET", version + "/test-run", self.test_run)
        self.route("POST", version + "/test-run", self.run_tests)
        self.route("POST", version + "/decisions", self.save_decision)
        self.route("POST", version + "/decisions/{case_id}", self.save_decision)
        self.route("POST", version + "/decisions/{case_id}/remove", self.remove_decision)
        self.route("POST", version + "/decisions/{case_id}/belongs", self.place_belongs)
        self.route("GET", version + "/decision-check", self.decision_check)
        self.route("POST", version + "/decision-check", self.check_decisions)
        self.route("POST", version + "/decision-check/stop", self.stop_decision_check)
        self.route("POST", agent + "/test-cases", self.case_from_feedback)
        app.add_route(NOTION_CALLBACK_PATH, self.notion_callback, methods=["GET"])
        app.add_route(GOOGLE_CALLBACK_PATH, self.google_callback, methods=["GET"])
        self.route("POST", version + "/{action}", self.move_version)
        self.route("GET", base + "/people", self.people)
        self.route("GET", base + "/members", self.people)
        self.route("POST", base + "/members", self.add_member)
        self.route("POST", base + "/members/{user_id}/role", self.change_role)
        self.route("POST", base + "/members/{user_id}/remove", self.drop_member)
        self.route("GET", base + "/activity", self.activity)
        self.route("GET", base + "/audit", self.activity)
        self.route("GET", base + "/usage", self.usage)
        self.route("GET", base + "/usage.csv", self.usage_csv)
        self.route("POST", base + "/budgets", self.set_budget)
        self.route("POST", base + "/budgets/remove", self.remove_budget)
        self.route("GET", base + "/switches", self.switches)
        self.route("POST", base + "/switches/off", self.turn_off)
        self.route("POST", base + "/switches/on", self.turn_on)
        self.route("GET", base + "/settings", self.settings)
        self.route("POST", base + "/settings/routing", self.set_routing)
        self.route("POST", base + "/settings/channels", self.set_channel)
        self.route("POST", base + "/settings/approvals", self.set_approval_policy)
        self.route("POST", base + "/settings/findings", self.set_weekly_findings)
        self.route("POST", base + "/settings/notion/start", self.notion_connect_start)
        self.route("POST", base + "/settings/notion/disconnect", self.notion_disconnect)
        self.route("POST", base + "/settings/drive/connect", self.drive_connect)
        for connector in (DRIVE, CALENDAR):
            self.route(
                "POST",
                f"{base}/settings/{connector}/google/start",
                partial(self.google_connect_start, connector),
            )
        self.route("POST", base + "/settings/drive/disconnect", self.drive_disconnect)
        self.route("POST", base + "/settings/calendar/connect", self.calendar_connect)
        self.route("POST", base + "/settings/calendar/disconnect", self.calendar_disconnect)
        self.route("POST", base + "/settings/webhook/reveal", self.webhook_reveal)
        self.route("POST", base + "/settings/webhook/confirm", self.webhook_confirm)
        self.route("POST", base + "/settings/webhook/clear", self.webhook_clear)
        app.add_route("/static/{name}", self.asset, methods=["GET"])
        if self.deps.console is not None:
            # Public pages: the install runs before any tenant (or session) exists.
            app.add_route(INSTALL_PATH, self.install_page, methods=["GET"])
            app.add_route(INSTALL_CALLBACK_PATH, self.install_callback, methods=["GET"])

    # --- plumbing ---------------------------------------------------------------------

    @property
    def deps(self):
        return self.app.state.deps

    def route(self, method: str, path: str, handler: Callable[..., Awaitable[Response]]) -> None:
        """Register a tenant page. The handler runs only for a signed-in user of the
        path's tenant; a post also needs the session's CSRF token."""

        async def endpoint(request: Request) -> Response:
            params = dict(request.path_params)
            auth = await self.authenticate(request, params.pop("tenant_id"), post=method == "POST")
            if isinstance(auth, Response):
                return auth
            try:
                # For this person another creator's agent does not exist, whatever the route.
                # ``ControlPlane`` still decides what may be done.
                agent_id = params.get("agent_id")
                if agent_id is not None and not auth.principal.sees(agent_id):
                    raise AgentNotFound(f"agent '{agent_id}' does not exist")
                return await handler(request, auth, **params)
            except Exception as err:  # noqa: BLE001 - shown as a page; unknown ones say nothing
                return await self.failure(request, auth, err)

        self.app.add_route(path, endpoint, methods=[method])

    async def session_of(self, request: Request):
        """The live session behind the cookie, or None."""
        parsed = read_session_cookie(request.cookies.get(SESSION_COOKIE))
        deps = self.deps
        if parsed is None or deps.sessions is None:
            return None
        tenant_id, token = parsed
        return await deps.sessions.get(tenant_id, token, deps.console.clock())

    async def authenticate(self, request: Request, tenant_id: str, post: bool) -> Ctx | Response:
        session = await self.session_of(request)
        if session is None:
            # The script of a conversation is told; following the way to Slack would only fail.
            ended = self.talk.signed_out(request)
            return _redirect("/login") if ended is None else ended
        if session.tenant_id != tenant_id:
            return _message(
                "Wrong organisation", "This session belongs to another organisation.", 403
            )
        deps = self.deps
        config = await deps.tenants.get(tenant_id)
        if config is None:
            # Unknown or disabled: a session of a disabled tenant stops working.
            return _message(
                "Not available", "This organisation is not available.", 403, back="/login"
            )
        principal = await deps.plane.principal(tenant_id, session.user_id)
        if principal.role is None:
            return self.no_access()
        ctx = Ctx(
            tenant_id=tenant_id,
            user_id=session.user_id,
            role=principal.role,
            principal=principal,
            csrf=session.csrf_secret,
            plane=deps.plane,
            config_admins=config.admins,
            now=deps.console.clock(),
            names=deps.plane.page_names(tenant_id),
            own_assistant=self.own_assistant,
        )
        # The header names the signed-in user. A form post asks Slack nothing for it.
        if post:
            ctx.names.recall([ctx.user_id])
        else:
            await ctx.names.resolve(users=[ctx.user_id])
        if post:
            form = await self.read_form(request, session.csrf_secret, ctx)
            if isinstance(form, Response):
                return form
            ctx.form = form
        return ctx

    async def read_form(
        self, request: Request, csrf: str, ctx: Ctx | None = None
    ) -> dict[str, str] | Response:
        """The form's fields, once its CSRF token matches the session's; else a refusal."""
        declared = request.headers.get("content-length", "0")
        if not declared.isdigit() or int(declared) > MAX_FORM_BYTES:
            return _message("Too large", "That form is too large.", 413, ctx)
        body = await request.body()
        if len(body) > MAX_FORM_BYTES:
            return _message("Too large", "That form is too large.", 413, ctx)
        try:
            parsed = parse_qs(body.decode(), keep_blank_values=True, max_num_fields=MAX_FORM_FIELDS)
        except ValueError:
            return _message("Bad request", "That form could not be read.", 400, ctx)
        fields = Form({name: values[0] for name, values in parsed.items()})
        fields.lists = {name: list(values) for name, values in parsed.items()}
        token = fields.pop("csrf", "")
        if not token or not _same(token, csrf):
            return _message(
                "Form expired",
                "That form is not valid any more. Go back, reload the page and try again.",
                403,
                ctx,
            )
        return fields

    @staticmethod
    def no_access() -> Response:
        return _message(
            "No access",
            "Your Slack account has no role in this console. Ask an admin to add you.",
            403,
        )

    async def failure(
        self,
        request: Request,
        ctx: Ctx,
        err: Exception,
        back: str | None = None,
        rerender: Callable[[int, str], Awaitable[Response]] | None = None,
        message: str | None = None,
    ) -> Response:
        """A refusal as a page: the control plane's message with the status the API maps.

        ``message`` overrides the text when the console words a refusal itself.
        """
        status = status_of(err)
        status = None if status is None else page_status(status)
        if status is None:
            log.error("console error: %s", type(err).__name__)
            return _message("Something went wrong", "Internal error.", 500, ctx, back)
        if message is None and isinstance(err, DraftChanged):
            message = await self.changed_text(ctx, err)
        text = message if message is not None else _console_refusal(err) or str(err)
        if isinstance(err, TriggerOutsideAudience):
            await ctx.names.resolve(users=err.named, channels=err.named)
            text = ctx.names.said(text, err.named)
        if (
            rerender is None
            and isinstance(err, (DraftChanged, WaitingForApproval, PageOutOfDate))
            and "version" in request.path_params
        ):
            rerender = self.latest_version(request, ctx, _offers_latest(err))
        if rerender is not None:
            try:
                return await rerender(status, text)
            except AgentNotFound:
                # The page to show again is one this person may not read.
                pass
        return _message(_TITLES.get(status, "Refused"), text, status, ctx, back)

    @staticmethod
    async def changed_text(
        ctx: Ctx, err: DraftChanged, outcome: str = "Your changes were not saved."
    ) -> str:
        await ctx.names.resolve(users=[err.changed_by])
        who = ctx.names.users.get(err.changed_by, err.changed_by) or "Someone"
        when = "" if err.changed_at is None else f" {_ago(err.changed_at, ctx.now)}"
        return f"{who} changed this agent{when}. {outcome}"

    def latest_version(
        self, request: Request, ctx: Ctx, stale: bool
    ) -> Callable[[int, str], Awaitable]:
        """The draft's page as it is now, for a refused step that has no form to give back."""
        params = request.path_params

        async def again(status: int, message: str) -> Response:
            return await self.version_page(
                request, ctx, params["agent_id"], params["version"], status, message, stale=stale
            )

        return again

    def base(self, ctx: Ctx) -> str:
        return self.base_of(ctx.tenant_id)

    @staticmethod
    def base_of(tenant_id: str) -> str:
        return f"/ui/{quote(tenant_id, safe='')}"

    def notice(self, request: Request) -> str | None:
        return NOTICES.get(request.query_params.get("done", ""))

    def done(self, ctx: Ctx, path: str, notice: str) -> Response:
        """Back to the page a form was sent from, at the same place in its list."""
        page = ctx.get("page") if ctx.get("page") != "1" else ""
        place = {"q": ctx.get("q"), "page": page, "month": ctx.get("month")}
        query = {"done": notice} | {name: value for name, value in place.items() if value}
        return _redirect(f"{self.base(ctx)}{path}?{urlencode(query)}")

    def refusal(self, request: Request) -> str | None:
        return REFUSED.get(request.query_params.get("refused", ""))

    # --- sign-in ----------------------------------------------------------------------

    async def index(self, request: Request) -> Response:
        session = await self.session_of(request)
        if session is None:
            return _redirect("/login")
        return _redirect(f"/ui/{quote(session.tenant_id, safe='')}/agents")

    async def login(self, request: Request) -> Response:
        sign_in = self.deps.console.sign_in
        tenants = self.deps.tenants
        only = None if tenants is None else await tenants.only_tenant()
        team = None if only is None else (await tenants.get(only)).slack_team_id
        state, nonce = new_login_values()
        response = _redirect(authorize_url(sign_in, state, nonce, team))
        response.set_cookie(
            LOGIN_COOKIE,
            login_cookie_value(state, nonce),
            max_age=LOGIN_COOKIE_SECONDS,
            path=LOGIN_COOKIE_PATH,
            **_cookie_options(sign_in.secure_cookies),
        )
        page = return_cookie_value(state, request.query_params.get("next", ""), self.own_assistant)
        if page is not None:
            response.set_cookie(
                RETURN_COOKIE,
                page,
                max_age=LOGIN_COOKIE_SECONDS,
                path=LOGIN_COOKIE_PATH,
                **_cookie_options(sign_in.secure_cookies),
            )
        return response

    async def callback(self, request: Request) -> Response:
        console = self.deps.console
        sign_in = console.sign_in

        def done(response: Response) -> Response:
            response.delete_cookie(LOGIN_COOKIE, path=LOGIN_COOKIE_PATH)
            return response

        def refused(text: str, status: int = 400) -> Response:
            return done(_message("Sign-in failed", text, status, back="/login"))

        login = read_login_cookie(request.cookies.get(LOGIN_COOKIE))
        query = request.query_params
        state, code = query.get("state", ""), query.get("code", "")
        if login is None or not state or not _same(state, login[0]):
            return refused("Sign-in could not be verified. Start again.")
        if "error" in query or not code or len(code) > 1024:
            return refused("Slack did not complete the sign-in.")
        try:
            tokens = await console.slack.exchange_code(code, sign_in.redirect_uri)
            identity = await identity_from_token_response(
                tokens, sign_in, login[1], console.clock(), console.slack
            )
        except SlackSignInError as err:
            log.warning("sign-in refused: %s", err)
            return refused("Sign-in could not be completed. Start again.", 503)
        tenant_id = await self.deps.tenants.for_slack_team(identity.team_id)
        if tenant_id is None:
            return refused("This console is not set up for your Slack workspace.", 403)
        if await self.deps.plane.role_of(tenant_id, identity.user_id) is None:
            return done(self.no_access())
        issued = await self.deps.sessions.create(tenant_id, identity.user_id, console.clock())
        page = read_return_cookie(
            request.cookies.get(RETURN_COOKIE), state, tenant_id, self.own_assistant
        )
        if page is None:
            first = await self.first_page(tenant_id, identity.user_id)
            page = f"/ui/{quote(tenant_id, safe='')}/{first}"
        response = _redirect(page)
        response.delete_cookie(RETURN_COOKIE, path=LOGIN_COOKIE_PATH)
        response.set_cookie(
            SESSION_COOKIE,
            session_cookie_value(tenant_id, issued.token),
            max_age=int(SESSION_LIFETIME.total_seconds()),
            path="/",
            **_cookie_options(sign_in.secure_cookies),
        )
        return done(response)

    async def first_page(self, tenant_id: str, user_id: str) -> str:
        """Where a sign-in ends: the agents, or the welcome page for an admin while there is
        no agent, so the link in the message after an install leads there too."""
        plane = self.deps.plane
        if await plane.role_of(tenant_id, user_id) != ADMIN:
            return "agents"
        if await plane.list_agents(tenant_id, user_id):
            return "agents"
        return "welcome" if await self.talk.offered(tenant_id, user_id) else "agents"

    async def logout(self, request: Request) -> Response:
        """Delete the session row and the cookie. A post with a bad token changes nothing."""
        session = await self.session_of(request)
        response = _message("Signed out", "You are signed out.", 200, back="/login")
        if session is not None:
            form = await self.read_form(request, session.csrf_secret)
            if isinstance(form, Response):
                return form
            _, token = read_session_cookie(request.cookies.get(SESSION_COOKIE))
            await self.deps.sessions.delete(session.tenant_id, token)
        response.delete_cookie(SESSION_COOKIE, path="/")
        return response

    # --- the Slack install --------------------------------------------------------------

    async def install_page(self, request: Request) -> Response:
        """The public "Add to Slack" page. The state cookie binds the flow to this browser."""
        install = self.deps.install
        if install is None:
            return _message("Not available", "Installing is not enabled on this console.", 404)
        config = install.config
        if not config.allowed_teams and config.open is None:
            return _message(
                "Install not enabled",
                "Installing is not enabled on this console yet. "
                "Ask the platform operator to enable it for your workspace.",
                200,
            )
        state = new_install_state()
        response = _page("install.html", authorize_url=install_authorize_url(config, state))
        response.set_cookie(
            INSTALL_COOKIE,
            state,
            max_age=INSTALL_COOKIE_SECONDS,
            path=INSTALL_PATH,
            **_cookie_options(config.secure_cookies),
        )
        return response

    async def install_callback(self, request: Request) -> Response:
        """Slack sends the browser back here; one unit of work creates the tenant."""
        install = self.deps.install
        if install is None:
            return _message("Not available", "Installing is not enabled on this console.", 404)
        config = install.config

        def done(response: Response) -> Response:
            response.delete_cookie(INSTALL_COOKIE, path=INSTALL_PATH)
            return response

        def refused(text: str, status: int = 400) -> Response:
            return done(_message("Install failed", text, status, back=INSTALL_PATH))

        query = request.query_params
        state, code = query.get("state", ""), query.get("code", "")
        cookie = read_install_cookie(request.cookies.get(INSTALL_COOKIE))
        if cookie is None or not state or not _same(state, cookie):
            return refused("The install could not be verified. Start again.")
        if "error" in query or not code or len(code) > 1024:
            return refused("Slack did not complete the install.")
        team_id = ""

        def log_refused(err: Exception) -> None:
            if team_id:
                log.warning(
                    "install refused tenant_id=%s: %s", ids.tenant_for_slack_team(team_id), err
                )
            else:
                log.warning("install refused: %s", err)

        try:
            body = await install.oauth.exchange_code(code, config.redirect_uri)
            team_id, bot_token, installer = grant_from_response(body)
            result = await install.install(team_id, bot_token, installer)
        except SlackInstallError as err:
            log_refused(err)
            return refused(str(err), err.status)
        except ConfigError as err:
            log_refused(err)
            return refused(str(err), 409)
        except TenantKeyError as err:
            log_refused(err)
            return refused(str(err), 503)
        if result.created:
            # The tenant's row is made once, so its installer gets one message.
            if install.poster_for is not None:
                self.deps.plane.review_notices.installed(
                    result.tenant_id,
                    installer,
                    install.poster_for(result.tenant_id, bot_token),
                    lambda: self.talk.offered(result.tenant_id, installer, installing=True),
                )
            text = (
                f"The app is installed for workspace {result.team_id}. Sign in to finish the setup."
            )
        else:
            text = (
                f"The app was reinstalled for workspace {result.team_id}; "
                "its bot token was replaced."
            )
        return done(
            _message("Installed", text, 200, back=f"/ui/{quote(result.tenant_id, safe='')}/agents")
        )

    # --- pages ------------------------------------------------------------------------

    async def tenant_home(self, request: Request, ctx: Ctx) -> Response:
        return _redirect(self.base(ctx) + "/agents")

    async def agents(self, request: Request, ctx: Ctx) -> Response:
        return await self.agents_page(request, ctx, notice=self.notice(request))

    async def agents_page(self, request: Request, ctx: Ctx, notice: str | None = None) -> Response:
        """The agents this person may see: first those that need them, then by name."""
        found = await ctx.plane.agent_summaries(ctx.tenant_id, ctx.principal)
        health = await ctx.plane.agent_health(ctx.tenant_id, ctx.principal)
        switches = await ctx.plane.switches(ctx.tenant_id, ctx.principal)
        budgets = await ctx.plane.budget_stops(ctx.tenant_id, ctx.principal)
        paused = Counter(
            p.pause.agent_id
            for p in await ctx.plane.paused_channels(ctx.tenant_id, ctx.principal, count=False)
        )
        if _asked(request, ctx, "q"):
            await ctx.names.resolve(users=[a.created_by for a in found])
        shared = Counter(a.name for a in found)
        rows = []
        for agent in found:
            row = health.get(agent.agent_id)
            rows.append(
                _agent_row(
                    ctx,
                    agent,
                    # Two agents may share a name; those carry their ID too.
                    agent.name if shared[agent.name] == 1 else f"{agent.name} ({agent.agent_id})",
                    live_state(
                        off=agent.agent_id in switches.stopped_by,
                        broken=row is not None and row.status == UNAVAILABLE,
                        budget=budgets.of(agent.agent_id),
                        paused=paused[agent.agent_id],
                    ),
                )
            )
        rows.sort(key=lambda r: (not r.needs_you, search_key(r.name), r.agent.agent_id))
        listing = Listing.of(
            request,
            ctx,
            rows,
            lambda r: (
                f"{r.name} {r.agent.agent_id} {r.agent.description} "
                f"{ctx.person(r.agent.created_by)}"
            ),
        )
        await ctx.names.resolve(
            users=[u for r in listing.rows for u in (r.agent.created_by, r.agent.open_by)]
        )
        return _page(
            "agents.html",
            ctx=ctx,
            listing=listing,
            need_total=sum(r.needs_you for r in listing.matches),
            total=len(rows),
            new_url="/agents/new"
            if await self.talk.offered(ctx.tenant_id, ctx.user_id)
            else "/new-agent",
            stopped=switches.all_agents.off,
            budget_stop=budgets.everyone,
            writes_off=switches.writes.off,
            notice=notice,
            base=self.base(ctx),
        )

    async def new_agent(self, request: Request, ctx: Ctx) -> Response:
        return await self.new_agent_page(ctx)

    async def new_agent_page(
        self, ctx: Ctx, status: int = 200, error: str | None = None
    ) -> Response:
        return _page(
            "new_agent.html",
            status,
            ctx=ctx,
            error=error,
            new_id=ctx.get("agent_id"),
            new_text=ctx.get("definition") or SKELETON,
            base=self.base(ctx),
        )

    async def add_agent(self, request: Request, ctx: Ctx) -> Response:
        try:
            definition = parse_definition(ctx.get("definition"))
            record = await ctx.plane.add_agent(
                ctx.tenant_id,
                ctx.user_id,
                ctx.get("agent_id").strip(),
                definition,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.new_agent_page(ctx, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.version_url(ctx, record.agent_id, record.version, "created"))

    def version_url(self, ctx: Ctx, agent_id: str, version: int, done: str | None = None) -> str:
        url = f"{self.base(ctx)}/agents/{quote(agent_id, safe='')}/versions/{version}"
        if done is None:
            return url
        query = urlencode({"done": done, **self.carried(ctx), **self.one_step(ctx)})
        return f"{url}?{query}{NOTICE_PARTS.get(done, '')}"

    @staticmethod
    def one_step(ctx: Ctx, request: Request | None = None) -> dict[str, str]:
        """What the page of a version hands on when a person's own assistant led there: an
        admin turns on in one step, as from a conversation, but there is none to go back to."""
        query = {} if request is None else request.query_params
        return {"turn_on": "yes"} if "yes" in (ctx.get("turn_on"), query.get("turn_on")) else {}

    def talk_url(self, ctx: Ctx, agent_id: str) -> str:
        """The person's conversation about this agent, or "" where this deployment has none."""
        return "" if self.deps.setup is None else self.talk.url(ctx.tenant_id, agent_id)

    def card_ref(self, request: Request, ctx: Ctx) -> str:
        """The card of a conversation this page was opened from, or ""."""
        return "" if self.deps.setup is None else self._card_ref(request, ctx)

    def carried(self, ctx: Ctx, request: Request | None = None) -> dict[str, str]:
        """What a page opened from a conversation hands on, so the next one leads back there
        too: the form's fields, and the page's own address when ``request`` is given."""
        if self.deps.setup is None:
            return {}
        query = {} if request is None else request.query_params
        if card := self._card_ref(request, ctx):
            return {"card": card}
        return {"talk": "yes"} if "yes" in (ctx.get("talk"), query.get("talk")) else {}

    async def agent(self, request: Request, ctx: Ctx, agent_id: str) -> Response:
        return await self.agent_page(request, ctx, agent_id, notice=self.notice(request))

    async def agent_page(
        self,
        request: Request,
        ctx: Ctx,
        agent_id: str,
        status: int = 200,
        error: str | None = None,
        notice: str | None = None,
    ) -> Response:
        versions = await ctx.plane.versions(ctx.tenant_id, ctx.principal, agent_id)
        if not versions:
            raise AgentNotFound(f"agent '{agent_id}' does not exist")
        owner = await self.owner_of(ctx, agent_id)
        budgets = await ctx.plane.budgets(ctx.tenant_id, ctx.principal)
        budget_stops = await ctx.plane.budget_stops(ctx.tenant_id, ctx.principal)
        switches = await ctx.plane.switches(ctx.tenant_id, ctx.principal)
        health = await ctx.plane.agent_health(ctx.tenant_id, ctx.principal)
        can_edit = self.can_edit(ctx, owner)
        paused = await self.paused_of(ctx, agent_id) if can_edit else []
        live, change = live_version(versions), open_version(versions)
        shown = live or change or versions[0]
        definition = shown.agent()
        audience = await ctx.plane.audience_view(
            ctx.tenant_id, ctx.principal, agent_id, shown.version, count=False
        )
        cases = await ctx.plane.test_cases(ctx.tenant_id, ctx.principal, agent_id, shown.version)
        listing = Listing.of(request, ctx, versions, lambda v: f"version {v.version}")
        await ctx.names.resolve(
            users=[owner, *definition.approval.approvers.values()]
            + [
                u
                for v in [*listing.rows, *([change] if change else [])]
                for u in (v.created_by, v.submitted_by, v.approved_by)
            ],
            groups=definition.approval.approvers.values(),
            channels=[v.pause.channel for v in paused] + [*audience.effective.channels],
        )
        content_full = can_edit and await ctx.plane.content_left_out(
            ctx.tenant_id, ctx.principal, agent_id
        )
        tools = await ctx.plane.catalog.tools(ctx.tenant_id, definition)
        row = health.get(agent_id)
        broken = live is not None and row is not None and row.status == UNAVAILABLE
        state_now = live_state(
            off=agent_id in switches.stopped_by,
            broken=broken,
            budget=budget_stops.of(agent_id),
            paused=len(paused),
        )
        return _page(
            "agent.html",
            status,
            ctx=ctx,
            agent_id=agent_id,
            agent=definition,
            owner=owner,
            budget=budgets.line_of(agent_id),
            stopped_by=switches.stopped_by.get(agent_id),
            writes_off=switches.writes.off,
            budget_stop=budget_stops.everyone,
            content_full=content_full,
            broken=broken,
            state_now=state_now if live else None,
            held=_held(definition),
            work=await self.work_rows(ctx, agent_id, definition, state_now if live else None),
            triggers_on=ctx.plane.triggers_on,
            work_notice=WORK_NOTICES.get(request.query_params.get("done", "")),
            asks=await ctx.plane.agents_to_ask(ctx.tenant_id, ctx.principal, definition),
            asking_on=ctx.plane.partners_on,
            live=live,
            change=change,
            shown=shown,
            audience=audience,
            action_sections=action_sections(definition, tools),
            approver_rows=approver_rows(definition, tools),
            cases=cases,
            listing=listing,
            versions_open=bool(_asked(request, ctx, "page")),
            can_edit=can_edit,
            paused=paused,
            error=error,
            notice=notice,
            base=self.base(ctx),
            agent_url=f"{self.base(ctx)}/agents/{quote(agent_id, safe='')}",
            talk_url=await self.talk.link(ctx, agent_id) if can_edit else "",
            carried=self.carried(ctx, request),
            shown_url=self.version_url(ctx, agent_id, shown.version),
            change_url=self.version_url(ctx, agent_id, change.version) if change else "",
        )

    @staticmethod
    async def work_rows(
        ctx: Ctx, agent_id: str, shown: AgentVersion, now: LiveState | None
    ) -> list[WorkRow]:
        """What the agent does by itself, or will do while it isn't on (``now`` is None)."""
        if now is None:
            await ctx.names.resolve(
                users=[t.owner for t in shown.triggers],
                channels=[t.post_to for t in shown.triggers],
            )
            return [WorkRow(t) for t in shown.triggers]
        work = await ctx.plane.work_by_itself(ctx.tenant_id, ctx.principal, agent_id)
        await ctx.names.resolve(
            users=[u for w in work for u in (w.trigger.owner, w.state.paused_by)],
            channels=[w.trigger.post_to for w in work],
        )
        quiet = "" if now.answering else "The agent isn't answering now."
        zones = {
            owner: known_zone(await ctx.names.time_zone(owner)) or UTC
            for owner in {w.trigger.owner for w in work if w.trigger.when is not None}
        }
        return [
            work_row(
                w.trigger,
                w.state,
                w.runs,
                ctx.now,
                ctx.person,
                stopped=turned_off_here(
                    w.trigger, works=ctx.plane.triggers_on, events=ctx.plane.event_triggers_on
                )
                or quiet
                or source_problem(shown, w.trigger, w.held_up),
                may_pause=w.may_pause,
                owners=zones.get(w.trigger.owner, UTC),
                watch=w.watch,
                held_up=w.held_up,
            )
            for w in work
        ]

    async def pause_work(self, request: Request, ctx: Ctx, agent_id: str, trigger_id: str):
        return await self.change_work(
            request, ctx, agent_id, trigger_id, ctx.plane.pause_work, "work-paused"
        )

    async def resume_work(self, request: Request, ctx: Ctx, agent_id: str, trigger_id: str):
        return await self.change_work(
            request, ctx, agent_id, trigger_id, ctx.plane.resume_work, "work-resumed"
        )

    async def change_work(
        self,
        request: Request,
        ctx: Ctx,
        agent_id: str,
        trigger_id: str,
        change: Callable[..., Awaitable[None]],
        done: str,
    ) -> Response:
        try:
            await change(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                trigger_id,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.agent_page(request, ctx, agent_id, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        page = f"{self.base(ctx)}/agents/{quote(agent_id, safe='')}"
        return _redirect(f"{page}?done={done}{NOTICE_PARTS[done]}")

    @staticmethod
    async def paused_of(ctx: Ctx, agent_id: str):
        return await ctx.plane.paused_channels(ctx.tenant_id, ctx.principal, agent_id)

    async def feedback(self, request: Request, ctx: Ctx, agent_id: str) -> Response:
        """The agent's feedback page: its creator and admins, never who asked or voted."""
        days = _feedback_days(request.query_params.get("days", ""))
        await ctx.name_agents()
        view = await ctx.plane.agent_feedback(ctx.tenant_id, ctx.principal, agent_id, days)
        return _page(
            "feedback.html",
            ctx=ctx,
            view=view,
            agent_id=agent_id,
            days=days,
            days_choices=FEEDBACK_DAYS,
            sentence=sentence,
            fix_weeks=WINDOW.days // 7,
            notice=self.notice(request),
            base=self.base(ctx),
            agent_url=f"{self.base(ctx)}/agents/{quote(agent_id, safe='')}",
        )

    async def close_finding(self, request: Request, ctx: Ctx, agent_id: str) -> Response:
        """Take one thing off the feedback page's list, as fixed or as not a problem."""
        page = f"{self.base(ctx)}/agents/{quote(agent_id, safe='')}/feedback"
        why = ctx.get("why")
        try:
            await ctx.plane.close_finding(
                ctx.tenant_id,
                ctx.principal,
                agent_id,
                ctx.get("kind"),
                ctx.get("subject"),
                why,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            return await self.failure(request, ctx, err, back=page)
        return _redirect(f"{page}?done=finding-{why.replace('_', '-')}")

    async def resume_channel(self, request: Request, ctx: Ctx, agent_id: str, channel: str):
        try:
            await ctx.plane.resume_channel(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                channel,
                confirm_audience=_audience_confirmation(ctx),
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.agent_page(request, ctx, agent_id, status, message)

            return await self.failure(
                request, ctx, err, rerender=again, message=_console_refusal(err)
            )
        return _redirect(f"{self.base(ctx)}/agents/{quote(agent_id, safe='')}?done=resumed")

    async def owner_of(self, ctx: Ctx, agent_id: str) -> str | None:
        if ctx.role == CREATOR:
            # A creator reads only their own agents, so the principal already says.
            return ctx.user_id if agent_id in ctx.principal.owned_agent_ids else None
        agents = await ctx.plane.list_agents(ctx.tenant_id, ctx.principal)
        return next((a.created_by for a in agents if a.agent_id == agent_id), None)

    @staticmethod
    async def form_base(ctx: Ctx, agent_id: str) -> str:
        """The hash of the definition the form was made from. A person who may not edit is
        told that first, whatever the form carries."""
        base = ctx.get("base_sha256")
        if not _SHA256.fullmatch(base):
            await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
            raise PageOutOfDate()
        return base

    @staticmethod
    def can_edit(ctx: Ctx, owner: str | None) -> bool:
        """Whether to show editing controls: an admin, or the creator of this agent.

        This only decides what is shown; ``ControlPlane`` decides what is allowed."""
        return may_edit_agent(ctx.role, ctx.user_id, owner)

    async def new_draft(self, request: Request, ctx: Ctx, agent_id: str) -> Response:
        """Go to the agent's open version, or to a new draft. Copying a named version while
        another change is open asks first; the answer names the change it replaces."""
        raw, replaced = ctx.get("from_version").strip(), ctx.get("replaces_version")
        from_version = int(raw) if raw.isdigit() else None
        replaces = None
        if replaced.isdigit():
            replaces = Replaces(int(replaced), ctx.get("replaces_sha256"))
        try:
            record, created = await ctx.plane.open_draft(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                from_version,
                _form_request_id(ctx),
                replaces,
            )
        except DraftChanged as err:

            async def again(status: int, message: str) -> Response:
                return await self.agent_page(request, ctx, agent_id, status, message)

            text = await self.changed_text(ctx, err, "Nothing new was started.")
            return await self.failure(request, ctx, err, rerender=again, message=text)
        if not created and from_version not in (None, record.version):
            return await self.start_again_page(ctx, agent_id, from_version, record)
        done = "draft" if created else ALREADY_OPEN
        part = f"#{ctx.get('part')}" if ctx.get("part") in PARTS else ""
        return _redirect(self.version_url(ctx, agent_id, record.version, done) + part)

    async def start_again_page(
        self, ctx: Ctx, agent_id: str, from_version: int, current: AgentVersionRecord
    ) -> Response:
        source = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, from_version)
        if source is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {from_version}")
        await ctx.names.resolve(users=[current.created_by])
        await ctx.name_agents()
        return _page(
            "start_again.html",
            ctx=ctx,
            agent_id=agent_id,
            agent_url=f"{self.base(ctx)}/agents/{quote(agent_id, safe='')}",
            current=current,
            current_url=self.version_url(ctx, agent_id, current.version),
            started_by=ctx.names.users.get(current.created_by, current.created_by),
            source=source,
            day=_day(source.published_at or source.created_at),
        )

    async def version(self, request: Request, ctx: Ctx, agent_id: str, version: int) -> Response:
        return await self.version_page(
            request,
            ctx,
            agent_id,
            version,
            notice=self.notice(request),
            tests_notice=TEST_NOTICES.get(request.query_params.get("done", "")),
            error=self.refusal(request),
        )

    async def version_page(
        self,
        request: Request,
        ctx: Ctx,
        agent_id: str,
        version: int,
        status: int = 200,
        error: str | None = None,
        notice: str | None = None,
        text: str | None = None,
        reports: list | None = None,
        tests_notice: str | None = None,
        case_refusal: CaseRefusal | None = None,
        decision_refusal: DecisionRefusal | None = None,
        actions: list[str] | None = None,
        typed_base: str = "",
        stale: bool = False,
        work_form: WorkForm | None = None,
        may_ask: list[str] | None = None,
    ) -> Response:
        """The version page. After a refused save it gives back what was typed: ``text`` (the
        definition), ``actions`` or ``may_ask`` (the ticks), with ``typed_base``, the hash they
        were made from, so saving them again is still compared with what the person saw. ``stale``
        offers the latest version. ``case_refusal`` is shown beside its form, or at the top when
        the page no longer has that form. ``work_form`` is likewise the refused form that adds
        work the agent does by itself."""
        record = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        editor = self.can_edit(ctx, await self.owner_of(ctx, agent_id))
        newer, can_go_live = None, True
        if record.status in (DRAFT, PENDING):
            # An open version that is not the agent's current one says which one is.
            rows = await ctx.plane.versions(ctx.tenant_id, ctx.principal, agent_id)
            live, current = live_version(rows), open_version(rows)
            can_go_live = live is None or version > live.version
            if current is None or current.version != version:
                newer = current or live
        review = (
            await ctx.plane.version_review(ctx.tenant_id, ctx.principal, agent_id, version)
            if editor or ctx.is_admin
            else None
        )
        audience = await ctx.plane.audience_view(
            ctx.tenant_id,
            ctx.principal,
            agent_id,
            version,
            count=(editor or ctx.is_admin) and record.status in ("draft", PENDING),
            reach=review.diff.reach if review and review.diff else None,
        )
        picker = self.deps.picker
        may_see_access = picker is not None and (editor or ctx.is_admin)
        creator_access = (
            await ctx.plane.creator_access_view(ctx.tenant_id, ctx.principal, agent_id)
            if may_see_access
            else {}
        )
        creator_consented = (
            await ctx.plane.creator_consent(ctx.tenant_id, ctx.principal)
            if may_see_access
            else False
        )
        cases = await ctx.plane.test_cases(ctx.tenant_id, ctx.principal, agent_id, version)
        run_review = await ctx.plane.test_run_review(
            ctx.tenant_id, ctx.principal, agent_id, version
        )
        decisions = await ctx.plane.decision_review(ctx.tenant_id, ctx.principal, agent_id, version)
        check = decisions.run if decisions else None
        decisions_notice = DECISION_NOTICES.get(request.query_params.get("done", ""))
        if not (check and check.status == RUNNING) and (
            decisions_notice == DECISION_NOTICES["decision-check"]
        ):
            decisions_notice = None
        drive_configured = calendar_configured = False
        calendar = drive = None
        if editor or ctx.is_admin:
            calendar_configured, calendar = await ctx.plane.calendar_connection(
                ctx.tenant_id, ctx.principal
            )
            drive_configured, drive = await ctx.plane.drive_connection_state(
                ctx.tenant_id, ctx.principal
            )
        paused = await self.paused_of(ctx, agent_id) if editor or ctx.is_admin else []
        reading = (
            await ctx.plane.read_progress(
                ctx.tenant_id, ctx.principal, agent_id, version, can_pick=picker is not None
            )
            if editor or ctx.is_admin
            else []
        )
        run = run_review.run if run_review else None
        agent = record.agent()
        tools = await ctx.plane.catalog.tools(ctx.tenant_id, agent)
        form_read = tools["read_form_responses"]
        diff = review.diff if review else None
        approvers = [
            *agent.approval.approvers.values(),
            *(who for c in (diff.changes if diff else []) for who in c.people),
        ]
        find_approver = _asked(request, ctx, "approver_name")
        found_approvers: list[SlackMatch] = []
        if find_approver and ctx.is_admin and record.status == DRAFT:
            for kind in (GROUP, PERSON):
                matches = await ctx.plane.find_in_slack(
                    ctx.tenant_id, ctx.principal, kind, find_approver
                )
                found_approvers += matches.results
        await ctx.names.resolve(
            groups=approvers,
            users=[record.created_by, record.submitted_by, record.approved_by, *approvers]
            + [t.owner for t in agent.triggers]
            + ([newer.created_by] if newer else [])
            + [r.started_by for r in (run, check) if r]
            + [pick.picked_by for pick in (review.picks.values() if review else [])],
            channels=[*audience.effective.channels]
            + [p.place for p in (audience.summary.places if audience.summary else [])]
            + [v.pause.channel for v in paused]
            + [c.channel for c in (review.diff.changes if review and review.diff else [])]
            + approvers
            + [t.post_to for t in agent.triggers],
        )
        if notice is None and request.query_params.get("done") == ALREADY_OPEN:
            who = ctx.names.users.get(record.created_by, record.created_by)
            notice = f"There is already an open change, started by {who}."
        unused_lists = []
        if picker is not None and editor:
            unused_lists = await ctx.plane.lists_to_set_up(ctx.tenant_id, ctx.principal, record)
        # A grant that reads like another one, in this version or in the one it would replace.
        twins = same_name(agent) | (review.diff.same_name if review and review.diff else {})
        named = await self.case_names_of(ctx, agent)
        if not (run and run.status == RUNNING) and tests_notice == TEST_NOTICES["test-run"]:
            tests_notice = None
        listing = Listing.of(
            request,
            ctx,
            case_rows(cases, run),
            lambda row: row.case.question if row.case else "",
        )
        if case_refusal is not None:
            shown = {"", RUN_REFUSED, *(row.case.case_id for row in listing.rows if row.case)}
            if not (editor and record.status == DRAFT and case_refusal.case_id in shown):
                error, case_refusal = case_refusal.text, None
        if decision_refusal is not None:
            ticked_now = decisions is not None and decisions.ticked
            forms = {c.case_id for c in decisions.cases} if decisions else set()
            if ticked_now:
                forms |= {RUN_REFUSED} | ({""} if len(decisions.cases) < CASES_MAX else set())
            if not (editor and record.status == DRAFT and decision_refusal.case_id in forms):
                error, decision_refusal = decision_refusal.text, None
        may_add_work = editor and record.status == DRAFT and ctx.plane.triggers_on
        if work_form is not None and not may_add_work:
            error = work_form.refusal
        elif may_add_work and work_form is None:
            work_form = WorkForm(timezone=await ctx.names.time_zone(ctx.user_id))
        sections = action_sections(agent, tools)
        ticked = None
        if actions is not None and record.status != DRAFT:
            # The page shows the version's own list; what was ticked is given back beside it.
            ticked = [row.label for s in sections for row in s.rows if row.name in actions]
        elif actions is not None:
            sections = [
                replace(s, rows=[replace(row, on=row.name in actions) for row in s.rows])
                for s in sections
            ]
        asks = await ctx.plane.agents_to_ask(ctx.tenant_id, ctx.principal, agent)
        return _page(
            "version.html",
            status,
            ctx=ctx,
            record=record,
            audience=audience,
            review=review,
            grant_rows=grant_rows(agent, review, creator_access, twins),
            unused_lists=unused_lists,
            drive_grants=[(g, twins.get(drive_key(g))) for g in agent.grants.drive],
            # Where new Docs may go, by the name it was granted under.
            drive_folders={
                g.id: (g, twins.get(drive_key(g)))
                for g in agent.grants.drive
                if g.kind in ("folder", "shared_drive")
            },
            action_sections=sections,
            ticked=ticked,
            asks=asks,
            asking_on=ctx.plane.partners_on,
            asks_ticked=agent.partners if may_ask is None else may_ask,
            asks_refused=may_ask is not None,
            asks_base=record.base_sha256 if may_ask is None else typed_base,
            work=agent.triggers,
            may_add_work=may_add_work,
            work_form=work_form,
            work_full=len(agent.triggers) >= MAX_TRIGGERS,
            zones=zone_choices(work_form.timezone) if may_add_work else {},
            may_wait=ctx.plane.event_triggers_on,
            happens=happens_choices(agent) if ctx.plane.event_triggers_on else {},
            happens_notes=happens_notes(agent),
            work_note=lambda t: (
                (
                    ctx.plane.triggers_on
                    and turned_off_here(t, works=True, events=ctx.plane.event_triggers_on)
                )
                or source_problem(agent, t)
                or zone_problem(t)
                or skipped_hour(t, ctx.now)
            ),
            may_propose=lambda t: may_propose_words(agent, tools, t, ctx.names.approver),
            triggers_on=ctx.plane.triggers_on,
            work_notice=WORK_NOTICES.get(request.query_params.get("done", "")),
            approver_rows=approver_rows(agent, tools),
            approver_choices=approver_choices(agent, tools),
            find_approver=find_approver,
            found_approvers=found_approvers,
            agent=record.agent(),
            owner=await self.owner_of(ctx, agent_id),
            page_base=record.base_sha256,
            newer=newer,
            newer_url=self.version_url(ctx, agent_id, newer.version) if newer else "",
            newer_by=ctx.names.users.get(newer.created_by, newer.created_by) if newer else "",
            can_go_live=can_go_live,
            # A refused step shows the stored version, which may be another person's work:
            # it is submitted from its own page, not from beside what was typed.
            can_submit=text is None and actions is None and may_ask is None and not stale,
            actions_base=record.base_sha256 if actions is None else typed_base,
            action_hints=action_hints(
                agent, tools, own_user=None if calendar is None else calendar.kind == USER
            ),
            drive_configured=drive_configured,
            drive_connected=drive is not None,
            drive_address=None if drive is None else drive.service_account_email,
            form_grants=[(g, twins.get(("form", g.id))) for g in agent.grants.forms],
            form_action=None if form_read.name in effective_actions(agent) else form_read,
            form_warning=FORM_WARNING,
            pasted_form=ctx.get("form"),
            calendar_grants=[(g, twins.get(("calendar", g.id))) for g in agent.grants.calendars],
            calendar_configured=calendar_configured,
            calendar_address=None if calendar is None else calendar.service_account_email,
            calendar_actions=[
                (a.name, a.label, not a.is_write)
                for a in selectable_actions(tools)[tools["list_events"].service]
                if a.name not in effective_actions(agent)
            ],
            pasted_calendar=ctx.get("calendar"),
            widens=bool(review and review.diff and review.diff.widens),
            picker_enabled=picker is not None,
            creator_consented=creator_consented,
            paused=paused,
            reading=reading,
            definition=definition_text(record.definition),
            typed=text,
            definition_base=record.base_sha256 if text is None else typed_base,
            stale=stale,
            instructions=record.agent().system_prompt,
            hidden_instructions=has_hidden(record.agent().system_prompt),
            hidden_labels=has_hidden(
                {k: v for k, v in record.definition.items() if k != "system_prompt"}
            ),
            editor=editor,
            is_draft=record.status == "draft",
            is_pending=record.status == PENDING,
            error=error,
            notice=notice,
            reports=reports,
            grants_ok=None if reports is None else all(r.ok for r in reports),
            listing=listing,
            case_total=len(cases),
            run_review=run_review,
            run_doubts=run_doubts(run_review),
            expect_labels=EXPECT_LABELS,
            case_names=named,
            case_choices=case_choices(agent, named, tools),
            case_reason=CASE_REASON_TEXT,
            case_refusal=case_refusal,
            run_refused=RUN_REFUSED,
            decisions=decisions,
            decision_rows=decision_rows(decisions) if decisions else [],
            decision_refusal=decision_refusal,
            decisions_notice=decisions_notice,
            check_doubts=check_doubts(decisions),
            cases_max=CASES_MAX,
            tests_notice=tests_notice,
            base=self.base(ctx),
            carried=self.carried(ctx, request),
            one_step=self.one_step(ctx, request),
            talk_url=self.talk_url(ctx, agent_id),
            agent_url=f"{self.base(ctx)}/agents/{quote(agent_id, safe='')}",
            version_url=self.version_url(ctx, agent_id, version),
        )

    async def edit_draft(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        text = ctx.get("definition")
        try:
            definition = parse_definition(text)
            await ctx.plane.edit_draft(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                definition,
                request_id=_form_request_id(ctx),
                base_sha256=await self.form_base(ctx, agent_id),
            )
        except REFUSALS as err:
            refused = err

            async def again(status: int, message: str) -> Response:
                return await self.version_page(
                    request,
                    ctx,
                    agent_id,
                    version,
                    status,
                    message,
                    text=text,
                    typed_base=ctx.get("base_sha256"),
                    stale=_offers_latest(refused),
                )

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.version_url(ctx, agent_id, version, "saved"))

    async def set_actions(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        actions = ctx.getlist("action")
        try:
            await ctx.plane.set_draft_actions(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                actions,
                request_id=_form_request_id(ctx),
                base_sha256=await self.form_base(ctx, agent_id),
            )
        except REFUSALS as err:
            refused = err

            async def again(status: int, message: str) -> Response:
                return await self.version_page(
                    request,
                    ctx,
                    agent_id,
                    version,
                    status,
                    message,
                    actions=actions,
                    typed_base=ctx.get("base_sha256"),
                    stale=_offers_latest(refused),
                )

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.version_url(ctx, agent_id, version, "actions-saved"))

    async def set_may_ask(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """Save which agents the draft may ask: those ticked, or all but one with ``remove``."""
        ticked, gone = ctx.getlist("agent"), ctx.get("remove")

        def chosen(definition: dict[str, Any], base: str) -> dict[str, Any]:
            kept = [p for p in definition.get("partners") or [] if p != gone]
            return {**definition, "partners": kept if gone else ticked}

        try:
            await self.save_part(ctx, agent_id, version, chosen)
        except REFUSALS as err:
            refused = err

            async def again(status: int, message: str) -> Response:
                return await self.version_page(
                    request,
                    ctx,
                    agent_id,
                    version,
                    status,
                    message,
                    may_ask=None if gone else ticked,
                    typed_base=ctx.get("base_sha256"),
                    stale=_offers_latest(refused),
                )

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.version_url(ctx, agent_id, version, "may-ask-saved"))

    async def set_approver(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """Name who else must approve one kind of change, or nobody with ``remove``."""
        try:
            record = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
            if record is None:
                raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
            approvers = dict(record.agent().approval.approvers)
            action, approver = ctx.get("action"), ctx.get("approver")
            if ctx.get("remove"):
                approvers.pop(action, None)
            elif approver:
                approvers[action] = approver
            else:
                raise ConfigError("Choose a person or a group who must approve.")
            await ctx.plane.set_draft_approvers(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                approvers,
                request_id=_form_request_id(ctx),
                base_sha256=await self.form_base(ctx, agent_id),
            )
        except REFUSALS as err:
            return await self.failure(request, ctx, err)
        return _redirect(self.version_url(ctx, agent_id, version, "approver-saved"))

    # --- work an agent does by itself ---------------------------------------------------

    async def add_work(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        typed = WorkForm(
            tuple(ctx.getlist("day")),
            ctx.get("time").strip(),
            ctx.get("timezone"),
            ctx.get("place"),
            ctx.get("ask").replace("\r\n", "\n"),
            starts=ctx.get("starts"),
            happens=ctx.get("happens"),
        )

        def added(entries: list[dict[str, Any]], base: str) -> list[dict[str, Any]]:
            """With the new entry last. A form sent twice finds its own there, and puts the
            same one back, so that the draft holds it once."""
            last = len(entries) - 1
            made = ids.trigger_id(ctx.tenant_id, agent_id, version, base, last)
            if entries and entries[-1]["id"] == made:
                entries = entries[:-1]
            return [*entries, typed.entry()]

        try:
            await self.save_work(ctx, agent_id, version, added)
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.version_page(
                    request,
                    ctx,
                    agent_id,
                    version,
                    status,
                    work_form=replace(typed, refusal=message),
                )

            message = None
            if isinstance(err, DraftChanged):
                message = await self.changed_text(
                    ctx, err, "This was not added. Look at the list, then add it again."
                )
            return await self.failure(request, ctx, err, rerender=again, message=message)
        return _redirect(self.version_url(ctx, agent_id, version, "work-added"))

    async def remove_work(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        gone = ctx.get("trigger_id")
        try:
            await self.save_work(
                ctx, agent_id, version, lambda entries, _: [e for e in entries if e["id"] != gone]
            )
        except REFUSALS as err:
            return await self.failure(request, ctx, err)
        return _redirect(self.version_url(ctx, agent_id, version, "work-removed"))

    async def save_work(
        self,
        ctx: Ctx,
        agent_id: str,
        version: int,
        change: Callable[[list[dict[str, Any]], str], list[dict[str, Any]]],
    ) -> None:
        """Save the draft with its list of work changed. The control plane decides who owns each
        entry."""

        def changed(definition: dict[str, Any], base: str) -> dict[str, Any]:
            return {**definition, "triggers": change(list(definition.get("triggers") or []), base)}

        await self.save_part(ctx, agent_id, version, changed)

    async def save_part(
        self,
        ctx: Ctx,
        agent_id: str,
        version: int,
        change: Callable[[dict[str, Any], str], dict[str, Any]],
    ) -> None:
        """Save the draft with one part of its definition changed. The control plane compares the
        hash the form was made from."""
        base = await self.form_base(ctx, agent_id)
        record = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        await ctx.plane.edit_draft(
            ctx.tenant_id,
            ctx.user_id,
            agent_id,
            version,
            change(record.definition, base),
            request_id=_form_request_id(ctx),
            base_sha256=base,
        )

    # --- test sets --------------------------------------------------------------------

    async def add_test_case(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        question, choice = ctx.get("question"), ctx.get("expect")
        expect, _, target = choice.partition(":")
        try:
            case = await ctx.plane.add_test_case(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                question,
                expect,
                target,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            typed = CaseRefusal("", choice, question, isinstance(err, QuestionRefused))
            return await self.case_refused(request, ctx, agent_id, version, err, typed)
        done = "case-added" if case.expect else "case-unset"
        return _redirect(self.version_url(ctx, agent_id, version, done))

    async def set_case_expect(
        self, request: Request, ctx: Ctx, agent_id: str, version: int, case_id: str
    ):
        choice = ctx.get("expect")
        expect, _, target = choice.partition(":")
        try:
            await ctx.plane.set_case_expect(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                case_id,
                expect,
                target,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            typed = CaseRefusal(case_id, choice)
            return await self.case_refused(request, ctx, agent_id, version, err, typed)
        return _redirect(self.version_url(ctx, agent_id, version, "case-expect"))

    async def case_refused(
        self,
        request: Request,
        ctx: Ctx,
        agent_id: str,
        version: int,
        err: Exception,
        typed: CaseRefusal,
    ) -> Response:
        async def again(status: int, message: str) -> Response:
            refusal = replace(typed, text=message)
            return await self.version_page(
                request, ctx, agent_id, version, status, case_refusal=refusal
            )

        return await self.failure(request, ctx, err, rerender=again)

    async def remove_test_case(
        self, request: Request, ctx: Ctx, agent_id: str, version: int, case_id: str
    ):
        try:
            await ctx.plane.remove_test_case(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                case_id,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.version_page(request, ctx, agent_id, version, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.version_url(ctx, agent_id, version, "case-removed"))

    async def run_tests(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        try:
            await ctx.plane.run_tests(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            pressed = CaseRefusal(RUN_REFUSED, "")
            return await self.case_refused(request, ctx, agent_id, version, err, pressed)
        return _redirect(self.version_url(ctx, agent_id, version, "test-run"))

    async def case_names_of(self, ctx: Ctx, agent: AgentVersion) -> dict[str, dict[str, str]]:
        return case_names(
            agent, await ctx.plane.specialist_names(ctx.tenant_id, ctx.principal, agent)
        )

    async def test_run(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """How far the latest test run is, for the script of the version's page. Someone who
        follows the link there without script gets the page itself, loaded again."""
        if not wants_fragment(request):
            query = f"?{request.url.query}" if request.url.query else ""
            return _redirect(f"{self.version_url(ctx, agent_id, version)}{query}#tests")
        review = await ctx.plane.test_run_review(ctx.tenant_id, ctx.principal, agent_id, version)
        cases = await ctx.plane.test_cases(ctx.tenant_id, ctx.principal, agent_id, version)
        record = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
        if review.run is not None:
            await ctx.names.resolve(users=[review.run.started_by])
        return _page(
            "_test_run.html",
            ctx=ctx,
            run_review=review,
            rows=case_rows(cases, review.run),
            # Only an admin and the agent's creator get this far.
            editing=record.status == DRAFT,
            expect_labels=EXPECT_LABELS,
            case_names=await self.case_names_of(ctx, record.agent()),
            case_reason=CASE_REASON_TEXT,
        )

    # --- decisions to check -----------------------------------------------------------

    async def save_decision(
        self, request: Request, ctx: Ctx, agent_id: str, version: int, case_id: str = ""
    ):
        decision, links = ctx.get("decision"), ctx.get("links")
        try:
            await ctx.plane.save_decision(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                decision,
                links,
                case_id,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            typed = DecisionRefusal(case_id, decision, links, isinstance(err, LinksRefused))
            return await self.decision_refused(request, ctx, agent_id, version, err, typed)
        done = "decision-changed" if case_id else "decision-added"
        return _redirect(self.version_url(ctx, agent_id, version, done))

    async def decision_refused(
        self,
        request: Request,
        ctx: Ctx,
        agent_id: str,
        version: int,
        err: Exception,
        typed: DecisionRefusal | None = None,
    ) -> Response:
        """The page again with the refusal beside its form, or at the top without ``typed``."""

        async def again(status: int, message: str) -> Response:
            refusal = None if typed is None else replace(typed, text=message)
            error = message if typed is None else None
            return await self.version_page(
                request, ctx, agent_id, version, status, error, decision_refusal=refusal
            )

        return await self.failure(request, ctx, err, rerender=again)

    async def remove_decision(
        self, request: Request, ctx: Ctx, agent_id: str, version: int, case_id: str
    ):
        try:
            await ctx.plane.remove_decision(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                case_id,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            return await self.decision_refused(request, ctx, agent_id, version, err)
        return _redirect(self.version_url(ctx, agent_id, version, "decision-removed"))

    async def place_belongs(
        self, request: Request, ctx: Ctx, agent_id: str, version: int, case_id: str
    ):
        try:
            await ctx.plane.place_belongs(
                ctx.tenant_id, ctx.user_id, agent_id, version, case_id, ctx.get("key")
            )
        except REFUSALS as err:
            return await self.decision_refused(request, ctx, agent_id, version, err)
        return _redirect(self.version_url(ctx, agent_id, version, "place-added"))

    async def check_decisions(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        try:
            await ctx.plane.check_decisions(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            pressed = DecisionRefusal(RUN_REFUSED)
            return await self.decision_refused(request, ctx, agent_id, version, err, pressed)
        return _redirect(self.version_url(ctx, agent_id, version, "decision-check"))

    async def stop_decision_check(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        try:
            await ctx.plane.stop_decision_check(ctx.tenant_id, ctx.user_id, agent_id, version)
        except REFUSALS as err:
            return await self.decision_refused(request, ctx, agent_id, version, err)
        return _redirect(f"{self.version_url(ctx, agent_id, version)}#decisions")

    async def decision_check(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """How far the latest check on decisions is, as ``test_run`` says it of the questions."""
        url = self.version_url(ctx, agent_id, version)
        if not wants_fragment(request):
            query = f"?{request.url.query}" if request.url.query else ""
            return _redirect(f"{url}{query}#decisions")
        review = await ctx.plane.decision_review(ctx.tenant_id, ctx.principal, agent_id, version)
        if review is None:
            raise TestSetError(DECISIONS_OFF)
        record = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
        if review.run is not None:
            await ctx.names.resolve(users=[review.run.started_by])
        return _page(
            "_decision_check.html",
            ctx=ctx,
            decisions=review,
            decision_rows=decision_rows(review),
            editing=record.status == DRAFT,
            check_url=f"{url}/decision-check",
            cases_url=f"{url}/decisions",
        )

    async def case_from_feedback(self, request: Request, ctx: Ctx, agent_id: str):
        """The feedback page's "Make a test case": the row's question onto the next draft."""
        raw = ctx.get("question_seq")
        try:
            draft = await ctx.plane.make_test_case_from_feedback(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                ctx.get("conversation_id"),
                int(raw) if raw.isdigit() else 0,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            return await self.failure(
                request,
                ctx,
                err,
                back=f"{self.base(ctx)}/agents/{quote(agent_id, safe='')}/feedback",
            )
        return _redirect(self.version_url(ctx, agent_id, draft.version, "case-unset"))

    async def notion_down(
        self, request: Request, ctx: Ctx, agent_id: str, version: int
    ) -> Response:
        """The version page with a fixed message; 503 because a proxy hides a 502."""
        return await self.version_page(
            request, ctx, agent_id, version, page_status(502), NOTION_DOWN
        )

    async def check_grants(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        try:
            reports = await ctx.plane.check_version_grants(
                ctx.tenant_id, ctx.principal, agent_id, version
            )
        except GrantCheckUnavailable:
            return await self.notion_down(request, ctx, agent_id, version)
        return await self.version_page(request, ctx, agent_id, version, reports=reports)

    # --- Choose from Notion ---------------------------------------------------------

    def picker_flow(self, request: Request, ctx: Ctx, agent_id: str, version: int) -> Flow:
        parsed = read_session_cookie(request.cookies.get(SESSION_COOKIE))
        token = parsed[1] if parsed else ""
        return Flow(ctx.tenant_id, ctx.user_id, session_hash(token), agent_id, version)

    async def pick_start(
        self, request: Request, ctx: Ctx, agent_id: str, version: int, card: str = ""
    ):
        picker = self.deps.picker
        if picker is None:
            return _message("Not available", "Choosing from Notion is not set up.", 404, ctx)
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        flow = replace(
            self.picker_flow(request, ctx, agent_id, version),
            consent=ctx.get("consent") == "yes",
            card=card or self.card_ref(request, ctx),
        )
        state = picker.sessions.begin(flow, ctx.now)
        return _forward(
            notion_authorize_url(picker.config, self.deps.console.sign_in, state), "Notion"
        )

    async def notion_callback(self, request: Request) -> Response:
        """Notion sends the browser back here. The state must be one this session began."""
        picker = self.deps.picker
        session = await self.session_of(request)
        if picker is None or session is None:
            return _redirect("/login")
        now = self.deps.console.clock()
        parsed = read_session_cookie(request.cookies.get(SESSION_COOKIE))
        flow = picker.sessions.finish(request.query_params.get("state", ""), now)
        mine = (
            flow is not None
            and parsed is not None
            and flow.session_hash == session_hash(parsed[1])
            and flow.tenant_id == session.tenant_id
            and flow.user_id == session.user_id
        )
        if not mine or flow is None:
            return _message("Could not sign in", "That Notion sign-in is not valid.", 400)
        if flow.purpose == "connect":
            return await self.notion_connect_callback(request, flow)
        version_url = self.version_url_for(flow)
        back = self.talk.url(flow.tenant_id, flow.agent_id) if flow.card else version_url
        code = request.query_params.get("code", "")
        if request.query_params.get("error") or not code:
            return _redirect(back)
        redirect_uri = picker.config.redirect_uri(self.deps.console.sign_in)
        try:
            if flow.consent:
                objects, token = await picker.oauth.list_and_keep(code, redirect_uri)
            else:
                objects = await picker.oauth.list_visible(code, redirect_uri)
        except NotionPickerError as err:
            log.warning("notion picker failed: %s", err)
            return _message(
                "Notion unavailable",
                "Couldn't list your Notion pages just now. Try again.",
                page_status(502),
            )
        if flow.consent:
            try:
                await self.deps.plane.store_creator_consent(flow.tenant_id, flow.user_id, token)
            except Forbidden as err:
                return _message("Not allowed", _console_refusal(err) or str(err), 403, back=back)
            except ConfigError as err:
                return _message("Not possible now", str(err), 409, back=back)
            except TenantKeyError:
                log.warning("notion consent refused tenant_id=%s: key unavailable", flow.tenant_id)
                return _message(
                    "Not available",
                    "This organisation's encryption key is not available yet. Try again in a moment.",
                    503,
                    back=back,
                )
        else:
            # The consent box is a per-pick choice: completing a re-pick with it unticked
            # revokes the sign-in a former pick kept. Nothing stored revokes nothing, and
            # a console that cannot keep sign-ins has nothing to revoke.
            try:
                if await self.deps.plane.creator_consent(flow.tenant_id, flow.user_id):
                    await self.deps.plane.revoke_creator_consent(flow.tenant_id, flow.user_id)
            except Forbidden as err:
                return _message("Not allowed", _console_refusal(err) or str(err), 403, back=back)
            except ConfigError as err:
                return _message("Not possible now", str(err), 409, back=back)
        picker.sessions.store(flow, objects, now)
        return _redirect(f"{version_url}/pick" + (f"?card={flow.card}" if flow.card else ""))

    def version_url_for(self, flow: Flow) -> str:
        return (
            f"/ui/{flow.tenant_id}/agents/{quote(flow.agent_id, safe='')}/versions/{flow.version}"
        )

    def tools(self, ctx: Ctx) -> SetupTools:
        return SetupTools(ctx.plane, ctx.tenant_id, ctx.user_id)

    def picked_listing(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """What this person's own Notion listed, or None when it is gone."""
        picker = self.deps.picker
        flow = self.picker_flow(request, ctx, agent_id, version)
        return None if picker is None else picker.sessions.listing(flow, ctx.now)

    def drop_listing(self, request: Request, ctx: Ctx, agent_id: str, version: int) -> None:
        self.deps.picker.sessions.drop(self.picker_flow(request, ctx, agent_id, version))

    def listing_gone(self, ctx: Ctx, agent_id: str, version: int) -> Response:
        return _message(
            "Choose again",
            "Your list from Notion has expired. Choose from Notion again.",
            409,
            ctx,
            back=self.version_url(ctx, agent_id, version),
        )

    async def pick_page(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        waiting = _ids(request.query_params.get("list", ""))
        if waiting:
            return await self.lists_page(request, ctx, agent_id, version, waiting)
        return await self.choose_page(request, ctx, agent_id, version)

    async def choose_page(
        self,
        request: Request,
        ctx: Ctx,
        agent_id: str,
        version: int,
        status: int = 200,
        error: str | None = None,
    ) -> Response:
        """The person's own listing, to choose from or to put a new list under. After a
        refusal it gives back what the new list's form held."""
        return await self._pick_html(
            request,
            ctx,
            agent_id,
            version,
            status,
            error=error,
            objects=self.picked_listing(request, ctx, agent_id, version),
        )

    async def _pick_html(
        self, request: Request, ctx: Ctx, agent_id: str, version: int, status: int, **values
    ) -> Response:
        draft = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
        ticked = _list_actions(request, ctx)
        rows = []
        if draft is not None:
            agent = draft.agent()
            tools = await ctx.plane.catalog.tools(ctx.tenant_id, agent)
            rows = list_action_rows(agent, tools, ticked)
        shown = {"error": None, "objects": None, "setups": None, "waiting": []} | values
        ref = self.card_ref(request, ctx)
        card = await self.talk.find_card(ctx.tenant_id, ctx.user_id, agent_id, ref)
        await ctx.name_agents()
        return _page(
            "pick.html",
            status,
            ctx=ctx,
            title_max=TITLE_MAX,
            list_actions=rows,
            agent_id=agent_id,
            version=version,
            base=self.base(ctx),
            version_url=self.version_url(ctx, agent_id, version),
            carried=self.carried(ctx, request),
            wanted=card.card.get("what", card.card["kind"]) if card else "",
            new_title=ctx.get("title") or (card.card.get("title", "") if card else ""),
            talk_url=self.talk_url(ctx, agent_id),
            **shown,
        )

    def lists_url(
        self,
        ctx: Ctx,
        agent_id: str,
        version: int,
        waiting: list[str],
        actions: list[str] | None,
        done: str = "picked",
    ) -> str:
        """Where to go on: the lists still to set up, with the actions ticked for them, or the
        version, saying what was ``done``, when there are none. A person who came from the
        conversation goes back there."""
        carried = self.carried(ctx)
        if not waiting:
            if carried:
                return self.talk_url(ctx, agent_id) + "#end"
            return self.version_url(ctx, agent_id, version, done)
        ticked = {} if actions is None else {"actions": ",".join(actions)}
        query = urlencode({"list": ",".join(waiting), **ticked, **carried})
        return f"{self.version_url(ctx, agent_id, version)}/pick?{query}"

    async def lists_page(
        self,
        request: Request,
        ctx: Ctx,
        agent_id: str,
        version: int,
        waiting: list[str],
        shown: ListSetup | None = None,
        status: int = 200,
    ) -> Response:
        """The chosen lists that need an answer or a column first. ``shown`` is the one a
        form was just sent for; without it the first of ``waiting`` are read from Notion."""
        listing = self.picked_listing(request, ctx, agent_id, version) or []
        titles = {normalize_id(o.id): o.title for o in listing}
        setups = [] if shown is None else [shown]
        if shown is None:
            for database in waiting[:LISTS_AT_ONCE]:
                setup = ListSetup(database, "")
                try:
                    setup.plan = await self.tools(ctx).read_request_list(
                        agent_id, version, database
                    )
                except (RequestListRefused, GrantCheckUnavailable) as err:
                    setup.error = str(err)
                setups.append(setup)
        for setup in setups:
            named = setup.plan.title if setup.plan else titles.get(normalize_id(setup.database))
            setup.title = named or "The list you chose"
        return await self._pick_html(
            request, ctx, agent_id, version, status, setups=setups, waiting=waiting
        )

    async def pick_choose(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """Give the draft what was ticked: pages at once, and each list whose columns are
        clear. The other lists are asked about next."""
        objects = self.picked_listing(request, ctx, agent_id, version)
        if objects is None:
            return self.listing_gone(ctx, agent_id, version)
        # Only a position in the listing the creator's own token produced can be chosen.
        chosen = [obj for i, obj in enumerate(objects) if ctx.get(f"pick_{i}") == "yes"]
        if not chosen:
            await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
            return await self.choose_page(
                request, ctx, agent_id, version, 422, "Tick at least one page or list."
            )
        tools, form, actions = self.tools(ctx), _form_request_id(ctx), _list_actions(request, ctx)
        before = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
        record = await tools.choose_content(agent_id, version, chosen, form)
        held = {normalize_id(g.id) for g in record.agent().grants.notion_databases}
        databases = [o.id for o in chosen if o.kind == "database"]
        # A list the draft has only gets the ticked actions, which reads nothing from Notion.
        known = [d for d in databases if normalize_id(d) in held]
        lists = [d for d in databases if normalize_id(d) not in held]
        waiting = []
        for database in known + lists[:LISTS_AT_ONCE]:
            try:
                plan = await tools.use_request_list(
                    agent_id, version, database, request_id=form, actions=actions or ()
                )
            except (RequestListRefused, GrantCheckUnavailable):
                waiting.append(database)  # its page reads it again and says why
                continue
            if not plan.in_use:
                waiting.append(database)
        waiting += lists[LISTS_AT_ONCE:]
        if card := self.card_ref(request, ctx):
            # The assistant asks about the columns of a list that is not clear.
            self.drop_listing(request, ctx, agent_id, version)
            items = {o.id: CardItem(o.id, o.title or "(untitled)") for o in chosen}
            return await self.talk.finish(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                card,
                "choose",
                [item for item in items.values() if item.id not in waiting],
                [items[database] for database in waiting],
            )
        done = "picked"
        if not waiting:
            self.drop_listing(request, ctx, agent_id, version)
            after = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
            if after.definition == before.definition:
                done = "already-there"
            elif after.agent().grants == before.agent().grants:
                done = "actions-added"
        return _redirect(self.lists_url(ctx, agent_id, version, waiting, actions, done))

    async def pick_list(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """One list's form: the answers, or the yes to its missing columns."""
        database, answers = ctx.get("database"), _list_answers(ctx)
        waiting = [d for d in _ids(ctx.get("waiting")) if d != database]
        setup, actions = ListSetup(database, ""), _list_actions(request, ctx)
        status = 200
        try:
            if ctx.get("add") == "yes":
                answers = await self.tools(ctx).add_missing_columns(
                    agent_id, version, database, ctx.getlist("column"), answers
                )
            setup.plan = await self.tools(ctx).use_request_list(
                agent_id, version, database, answers, _form_request_id(ctx), actions or ()
            )
        except (RequestListRefused, GrantCheckUnavailable) as err:
            setup.error, status = str(err), page_status(status_of(err) or 409)
        if setup.plan is not None:
            if setup.plan.in_use:
                return _redirect(self.lists_url(ctx, agent_id, version, waiting, actions))
            asked = {q.role for q in setup.plan.questions}
            setup.answered = [
                (name, value) for role, name, value in _answer_fields(answers) if role not in asked
            ]
        return await self.lists_page(request, ctx, agent_id, version, waiting, setup, status)

    async def pick_create(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """Create a request list for me: a new Notion list under a page of the person's own."""
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        objects = self.picked_listing(request, ctx, agent_id, version)
        if objects is None:
            return self.listing_gone(ctx, agent_id, version)
        page = next(
            (o for i, o in enumerate(objects) if o.kind == "page" and ctx.get("page") == str(i)),
            None,
        )
        tools, form, actions = self.tools(ctx), _form_request_id(ctx), _list_actions(request, ctx)
        try:
            if page is None:
                raise RequestListRefused("Choose the page to put the list under.")
            await tools.choose_parent_page(agent_id, version, page, form)
            plan = await tools.create_request_list(
                agent_id, version, page.id, ctx.get("title"), form, actions or ()
            )
        except (RequestListRefused, GrantCheckUnavailable) as err:
            status = page_status(status_of(err) or 409)
            return await self.choose_page(request, ctx, agent_id, version, status, str(err))
        if card := self.card_ref(request, ctx):
            self.drop_listing(request, ctx, agent_id, version)
            made = [CardItem(plan.database, plan.title)]
            added, waiting = (made, []) if plan.in_use else ([], made)
            return await self.talk.finish(
                ctx.tenant_id, ctx.user_id, agent_id, card, "create", added, waiting
            )
        if not plan.in_use:
            return _redirect(self.lists_url(ctx, agent_id, version, [plan.database], actions))
        self.drop_listing(request, ctx, agent_id, version)
        return _redirect(self.version_url(ctx, agent_id, version, "list-created"))

    async def notion_remove(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        await self.tools(ctx).remove_content(
            agent_id, version, "notion", ctx.get("grant_id"), _form_request_id(ctx)
        )
        return _redirect(self.version_url(ctx, agent_id, version, "grant-removed"))

    async def pick_revoke(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """Stop keeping the signed-in creator's Notion sign-in; the token is deleted."""
        try:
            changed = await ctx.plane.revoke_creator_consent(
                ctx.tenant_id, ctx.user_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.version_page(request, ctx, agent_id, version, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        if not changed:
            return await self.version_page(
                request,
                ctx,
                agent_id,
                version,
                409,
                "Nothing is stored to revoke: you have not kept your Notion sign-in.",
            )
        return _redirect(self.version_url(ctx, agent_id, version, "consent-revoked"))

    # --- Choose from Google Drive -----------------------------------------------------
    # The workspace's Drive account, not a per-creator sign-in: the picker lists what the
    # account can see and a click grants it. The admin's approval at publish is the check.

    @staticmethod
    def _folder(request: Request, ctx: Ctx) -> str:
        """The folder or shared drive the picker is showing: the query on a page, the hidden
        field on a form. Empty is the top level. Any ID is taken; Google refuses one the
        account cannot see."""
        if request.method == "GET":
            return request.query_params.get("folder", "")
        return ctx.get("folder")

    async def _drive_browse(self, ctx: Ctx, folder: str):
        """The listing of the picker's current location, and its name when it is not the
        top. A listing is one level, capped like the top level."""
        listing = await ctx.plane.drive_picker_listing(ctx.tenant_id, ctx.principal, folder)
        location = None
        if folder:
            location = await ctx.plane.drive_picker_location(ctx.tenant_id, ctx.principal, folder)
        return listing, location

    @staticmethod
    def _choose_again(ctx: Ctx, back: str, text: str = _NOT_A_DRIVE_ID):
        return _message("Choose again", text, 409, ctx, back=back)

    def _drive_unavailable(self, ctx: Ctx, err: GoogleError, back: str):
        return _message("Google Drive unavailable", str(err), page_status(502), ctx, back=back)

    async def _picked_from(self, request: Request, ctx: Ctx, agent_id: str, version: int) -> str:
        """The hash of the draft when this picking began. Each step carries it: the query on
        a page, a hidden field on a form. The first page takes the draft as it is now. One
        that is there but empty or not a hash is refused: it must not mean the draft now."""
        carried = ctx.getlist("base_sha256") or request.query_params.getlist("base_sha256")
        if carried:
            if not _SHA256.fullmatch(carried[0]):
                raise PageOutOfDate()
            return carried[0]
        record = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
        return "" if record is None else record.base_sha256

    async def drive_pick_page(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        back = self.version_url(ctx, agent_id, version)
        folder = self._folder(request, ctx)
        base = await self._picked_from(request, ctx, agent_id, version)
        if _bad_ids(folder):
            return self._choose_again(ctx, back)
        try:
            listing, location = await self._drive_browse(ctx, folder)
        except GoogleError as err:
            return self._drive_unavailable(ctx, err, back)
        await ctx.name_agents()
        card = self.card_ref(request, ctx)
        return _page(
            "drive_pick.html",
            ctx=ctx,
            listing=listing,
            folder=folder,
            location=location,
            page_url=f"{back}/drive/pick",
            max_sheets=MAX_SHEETS_PER_PICK,
            base_sha256=base,
            extra=f"&base_sha256={base}" + (f"&card={card}" if card else ""),
            carried=self.carried(ctx, request),
            talk_url=self.talk_url(ctx, agent_id),
            agent_id=agent_id,
            version=version,
            base=self.base(ctx),
            version_url=back,
        )

    async def drive_pick_choose(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        back = self.version_url(ctx, agent_id, version)
        folder = self._folder(request, ctx)
        base = await self._picked_from(request, ctx, agent_id, version)
        ticked = ctx.getlist("pick")
        if _bad_ids(folder, *ticked):
            return self._choose_again(ctx, back)
        try:
            listing = await ctx.plane.drive_picker_listing(ctx.tenant_id, ctx.principal, folder)
        except GoogleError as err:
            return self._drive_unavailable(ctx, err, back)
        # Only an ID in the listing the workspace's account produced here can be chosen.
        chosen = [item for item in listing.items if item.id in ticked]
        sheets = [item for item in chosen if item.kind == "sheet"]
        others = [item for item in chosen if item.kind != "sheet"]
        card = self.card_ref(request, ctx)
        carried = [("card", card)] if card else []
        if len(sheets) > MAX_SHEETS_PER_PICK:
            query = urlencode([("folder", folder), ("base_sha256", base), *carried])
            return self._choose_again(ctx, f"{back}/drive/pick?{query}", _TOO_MANY_SHEETS)
        if others:
            await ctx.plane.add_drive_grants(
                ctx.tenant_id, ctx.user_id, agent_id, version, others, _form_request_id(ctx), base
            )
        if not sheets:
            if card:
                items = [CardItem(item.id, item.name) for item in others]
                return await self.talk.finish(
                    ctx.tenant_id, ctx.user_id, agent_id, card, "files", items
                )
            return _redirect(self.version_url(ctx, agent_id, version, "drive-picked"))
        if card:
            carried.append(("picked", ",".join(item.id for item in others)))
        # A Sheet is granted for one tab: the next step reads its tabs and asks which one.
        query = urlencode(
            [("sheet", item.id) for item in sheets]
            + [("folder", folder), ("base_sha256", base), *carried]
        )
        return _redirect(f"{back}/drive/pick/tabs?{query}")

    async def drive_tab_page(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """The tab step: each chosen Sheet with its live tab titles, one pick per Sheet."""
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        back = self.version_url(ctx, agent_id, version)
        folder = self._folder(request, ctx)
        base = await self._picked_from(request, ctx, agent_id, version)
        wanted = request.query_params.getlist("sheet")
        if _bad_ids(folder, *wanted):
            return self._choose_again(ctx, back)
        if len(wanted) > MAX_SHEETS_PER_PICK:
            return self._choose_again(ctx, back, _TOO_MANY_SHEETS)
        try:
            listing = await ctx.plane.drive_picker_listing(ctx.tenant_id, ctx.principal, folder)
            sheets = []
            for item in listing.items:
                if item.kind != "sheet" or item.id not in wanted:
                    continue
                tabs = await ctx.plane.drive_sheet_tabs(ctx.tenant_id, ctx.principal, item.id)
                sheets.append({"item": item, "tabs": tabs})
        except GoogleError as err:
            return self._drive_unavailable(ctx, err, back)
        if not sheets:
            return _message(
                "Choose again",
                "Pick a Sheet from the Drive list first.",
                409,
                ctx,
                back=back,
            )
        await ctx.name_agents()
        return _page(
            "drive_tabs.html",
            ctx=ctx,
            carried=self.carried(ctx, request),
            talk_url=self.talk_url(ctx, agent_id),
            picked=request.query_params.get("picked", ""),
            base_sha256=base,
            sheets=sheets,
            folder=folder,
            agent_id=agent_id,
            version=version,
            base=self.base(ctx),
            version_url=back,
        )

    async def drive_tab_choose(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        back = self.version_url(ctx, agent_id, version)
        folder = self._folder(request, ctx)
        base = await self._picked_from(request, ctx, agent_id, version)
        sheet_ids = []
        while sheet_id := ctx.get(f"sheet_id_{len(sheet_ids)}"):
            sheet_ids.append(sheet_id)
        if _bad_ids(folder, *sheet_ids):
            return self._choose_again(ctx, back)
        if len(sheet_ids) > MAX_SHEETS_PER_PICK:
            return self._choose_again(ctx, back, _TOO_MANY_SHEETS)
        if len(set(sheet_ids)) != len(sheet_ids):
            return self._choose_again(
                ctx, back, "A Sheet is listed twice. Choose from Google Drive again."
            )
        try:
            listing = await ctx.plane.drive_picker_listing(ctx.tenant_id, ctx.principal, folder)
        except GoogleError as err:
            return self._drive_unavailable(ctx, err, back)
        by_id = {item.id: item for item in listing.items if item.kind == "sheet"}
        chosen: list[DriveItem] = []
        i = 0
        while i < len(sheet_ids):
            sheet_id = sheet_ids[i]
            item = by_id.get(sheet_id)
            if item is None:
                return _message(
                    "Choose again",
                    "That Sheet is no longer in the workspace's Drive list. Choose from "
                    "Google Drive again.",
                    409,
                    ctx,
                    back=back,
                )
            try:
                tabs = await ctx.plane.drive_sheet_tabs(ctx.tenant_id, ctx.principal, sheet_id)
            except GoogleError as err:
                return self._drive_unavailable(ctx, err, back)
            # Only a position in the tab list the account's read produced can be chosen.
            position = ctx.get(f"tab_{i}")
            if not position.isdigit() or int(position) >= len(tabs):
                return _message("Choose again", "Pick a tab for each Sheet.", 409, ctx, back=back)
            chosen.append(
                DriveItem(
                    id=item.id,
                    name=item.name,
                    link=item.link,
                    kind="sheet",
                    tab=tabs[int(position)],
                )
            )
            i += 1
        if chosen:
            await ctx.plane.add_drive_grants(
                ctx.tenant_id, ctx.user_id, agent_id, version, chosen, _form_request_id(ctx), base
            )
        if card := self.card_ref(request, ctx):
            # What the step before added, by the names the draft has for it.
            record = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
            earlier = _ids(ctx.get("picked"))
            items = [CardItem(g.id, g.name) for g in record.agent().grants.drive if g.id in earlier]
            items += [CardItem(item.id, item.name) for item in chosen]
            return await self.talk.finish(
                ctx.tenant_id, ctx.user_id, agent_id, card, "files", items
            )
        return _redirect(self.version_url(ctx, agent_id, version, "drive-picked"))

    async def drive_template_page(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """The template picker, in two steps (D-49): browse to the template, then browse
        to its destination folder. A destination is a folder inside a shared drive, picked
        from a folder list or as the folder being browsed; a shared drive's root is not one
        and a folder outside a shared drive cannot hold a new Doc."""
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        back = self.version_url(ctx, agent_id, version)
        folder = self._folder(request, ctx)
        base = await self._picked_from(request, ctx, agent_id, version)
        template_id = request.query_params.get("template", "")
        if _bad_ids(folder, template_id):
            return self._choose_again(ctx, back)
        try:
            listing, location = await self._drive_browse(ctx, folder)
            template = (
                (
                    await ctx.plane.drive_picker_location(ctx.tenant_id, ctx.principal, template_id)
                ).file
                if template_id
                else None
            )
        except GoogleError as err:
            return self._drive_unavailable(ctx, err, back)
        if template is not None and (template.mime_type not in TEMPLATE_MIMES or template.trashed):
            return _message("Choose again", _TEMPLATE_GONE, 409, ctx, back=back)
        deck_action = None
        if template is not None and template.mime_type == MIME_SLIDES:
            record = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
            if record is not None and _DECK_ACTION not in effective_actions(record.agent()):
                tools = await ctx.plane.catalog.tools(ctx.tenant_id, record.agent())
                deck_action = tools[_DECK_ACTION]
        await ctx.name_agents()
        return _page(
            "drive_template.html",
            ctx=ctx,
            listing=listing,
            templates=[item for item in listing.items if item.mime_type in TEMPLATE_MIMES],
            mime_slides=MIME_SLIDES,
            folders=[item for item in listing.items if _is_destination(item)],
            chosen_template=template,
            deck_action=deck_action,
            can_use_here=location is not None and _is_destination_folder(location),
            folder=folder,
            location=location,
            page_url=f"{back}/drive/pick/template",
            base_sha256=base,
            extra=f"&base_sha256={base}"
            + (f"&template={quote(template_id)}" if template_id else ""),
            agent_id=agent_id,
            version=version,
            base=self.base(ctx),
            version_url=back,
        )

    async def drive_template_choose(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        back = self.version_url(ctx, agent_id, version)
        folder = self._folder(request, ctx)
        base = await self._picked_from(request, ctx, agent_id, version)
        template_id, dest_id = ctx.get("template"), ctx.get("dest")
        here = ctx.get("here") == "yes"
        if not template_id or _bad_ids(folder, template_id, dest_id):
            return self._choose_again(ctx, back)
        if not dest_id and not here:
            # Step one: the template, from the listing the account produced here.
            try:
                listing = await ctx.plane.drive_picker_listing(ctx.tenant_id, ctx.principal, folder)
            except GoogleError as err:
                return self._drive_unavailable(ctx, err, back)
            template = next(
                (i for i in listing.items if i.id == template_id and i.mime_type in TEMPLATE_MIMES),
                None,
            )
            if template is None:
                return _message(
                    "Choose again", "Pick a template from the Drive list.", 409, ctx, back=back
                )
            query = urlencode({"template": template.id, "base_sha256": base})
            return _redirect(f"{back}/drive/pick/template?{query}")
        # Step two: the destination, then the template is read again.
        destination_text = "Pick a destination folder inside a shared drive from the Drive list."
        try:
            if here:
                # The folder being browsed, read again: it must still be a folder inside a
                # shared drive.
                if not folder:
                    return self._choose_again(ctx, back, destination_text)
                location = await ctx.plane.drive_picker_location(
                    ctx.tenant_id, ctx.principal, folder
                )
                if not _is_destination_folder(location):
                    return self._choose_again(ctx, back, destination_text)
                dest_id = location.file.id
            else:
                listing = await ctx.plane.drive_picker_listing(ctx.tenant_id, ctx.principal, folder)
                dest = next((i for i in listing.items if i.id == dest_id), None)
                if dest is None or not _is_destination(dest):
                    return self._choose_again(ctx, back, destination_text)
            template = (
                await ctx.plane.drive_picker_location(ctx.tenant_id, ctx.principal, template_id)
            ).file
        except GoogleError as err:
            return self._drive_unavailable(ctx, err, back)
        if template.mime_type not in TEMPLATE_MIMES or template.trashed:
            return _message("Choose again", _TEMPLATE_GONE, 409, ctx, back=back)
        chosen = [
            DriveItem(
                id=template.id,
                name=template.name,
                link=template.web_view_link,
                kind="template",
                mime_type=template.mime_type,
                folder_id=dest_id,
            )
        ]
        # The only action picking a template can bring with it, and only for a deck.
        ticked = template.mime_type == MIME_SLIDES and _DECK_ACTION in ctx.getlist("action")
        await ctx.plane.add_drive_grants(
            ctx.tenant_id,
            ctx.user_id,
            agent_id,
            version,
            chosen,
            _form_request_id(ctx),
            base,
            actions=[_DECK_ACTION] if ticked else [],
        )
        return _redirect(self.version_url(ctx, agent_id, version, "drive-picked"))

    async def drive_section_page(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """The section step's first page: browse to a Doc to replace a section of (D-50).
        Only Docs the account sees are offered; the next step reads the chosen Doc's headings."""
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        back = self.version_url(ctx, agent_id, version)
        folder = self._folder(request, ctx)
        base = await self._picked_from(request, ctx, agent_id, version)
        if _bad_ids(folder):
            return self._choose_again(ctx, back)
        try:
            listing, location = await self._drive_browse(ctx, folder)
        except GoogleError as err:
            return self._drive_unavailable(ctx, err, back)
        await ctx.name_agents()
        return _page(
            "drive_section.html",
            ctx=ctx,
            listing=listing,
            docs=[item for item in listing.items if item.mime_type == MIME_DOC],
            folder=folder,
            location=location,
            page_url=f"{back}/drive/pick/section",
            base_sha256=base,
            extra=f"&base_sha256={base}",
            agent_id=agent_id,
            version=version,
            base=self.base(ctx),
            version_url=back,
        )

    async def drive_section_choose(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """The section step: read the chosen Doc's headings once and offer them (or a typed
        name); the chosen heading creates the section grant. A Doc already granted to the
        agent (a read file) shows a plain message: a Doc is granted once across kinds (D-50)."""
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        back = self.version_url(ctx, agent_id, version)
        folder = self._folder(request, ctx)
        base = await self._picked_from(request, ctx, agent_id, version)
        if _bad_ids(folder, ctx.get("doc")):
            return self._choose_again(ctx, back)
        try:
            listing = await ctx.plane.drive_picker_listing(ctx.tenant_id, ctx.principal, folder)
        except GoogleError as err:
            return self._drive_unavailable(ctx, err, back)
        doc = next(
            (i for i in listing.items if i.id == ctx.get("doc") and i.mime_type == MIME_DOC),
            None,
        )
        if doc is None:
            return _message("Choose again", "Pick a Doc from the Drive list.", 409, ctx, back=back)
        record = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
        if record is not None and any(g.id == doc.id for g in record.agent().grants.drive):
            return _message(
                "Already granted",
                f"'{doc.name}' is already granted to this agent. A Doc is granted once; "
                "remove its read grant first to replace a section of it.",
                409,
                ctx,
                back=back,
            )
        try:
            headings = await ctx.plane.drive_doc_headings(ctx.tenant_id, ctx.principal, doc.id)
        except GoogleError as err:
            title = "Share the document" if err.code == "view_only" else "Google Drive unavailable"
            return _message(title, str(err), page_status(502), ctx, back=back)
        typed = ctx.get("heading_text").strip()
        position = ctx.get("heading_pos")
        heading = ""
        if typed:
            heading = typed
        elif position.isdigit() and int(position) < len(headings):
            heading = headings[int(position)]
        if not heading:
            # No heading chosen yet: show the Doc's headings (one read) and a type-it field.
            await ctx.name_agents()
            return _page(
                "drive_section_heading.html",
                ctx=ctx,
                base_sha256=base,
                doc=doc,
                folder=folder,
                headings=headings,
                agent_id=agent_id,
                version=version,
                base=self.base(ctx),
                version_url=back,
            )
        chosen = [
            DriveItem(
                id=doc.id,
                name=doc.name,
                link=doc.link,
                kind="section",
                heading=heading,
            )
        ]
        await ctx.plane.add_drive_grants(
            ctx.tenant_id, ctx.user_id, agent_id, version, chosen, _form_request_id(ctx), base
        )
        return _redirect(self.version_url(ctx, agent_id, version, "drive-picked"))

    async def drive_remove(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        await ctx.plane.require_agent_editor(ctx.tenant_id, ctx.principal, agent_id)
        await ctx.plane.remove_drive_grant(
            ctx.tenant_id,
            ctx.user_id,
            agent_id,
            version,
            ctx.get("grant_id"),
            _form_request_id(ctx),
        )
        return _redirect(self.version_url(ctx, agent_id, version, "drive-removed"))

    async def calendar_add(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """Give the draft the calendar whose address or link was pasted, and what was ticked."""
        try:
            info = await ctx.plane.add_calendar(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                ctx.get("calendar"),
                ctx.getlist("action"),
                _form_request_id(ctx),
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.version_page(
                    request, ctx, agent_id, version, status=status, error=message
                )

            return await self.failure(request, ctx, err, rerender=again)
        ticked = ctx.getlist("action")
        record = await ctx.plane.get_version(ctx.tenant_id, ctx.principal, agent_id, version)
        tools = (
            {} if record is None else await ctx.plane.catalog.tools(ctx.tenant_id, record.agent())
        )
        done = "calendar-added"
        if info.role == "freeBusyReader":
            done = "calendar-busy-only"
        elif info.role == "reader" and any(
            name in tools and tools[name].is_write for name in ticked
        ):
            done = "calendar-look-only"
        return _redirect(self.version_url(ctx, agent_id, version, done))

    async def form_add(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        """Give the draft the form whose link was pasted, and the read when it was ticked."""
        try:
            await ctx.plane.add_form(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                ctx.get("form"),
                ctx.getlist("action"),
                _form_request_id(ctx),
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.version_page(
                    request, ctx, agent_id, version, status=status, error=message
                )

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.version_url(ctx, agent_id, version, "form-added"))

    async def form_remove(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        try:
            await ctx.plane.remove_form_grant(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                ctx.get("grant_id"),
                _form_request_id(ctx),
            )
        except REFUSALS as err:
            return await self.failure(request, ctx, err)
        return _redirect(self.version_url(ctx, agent_id, version, "form-removed"))

    async def calendar_remove(self, request: Request, ctx: Ctx, agent_id: str, version: int):
        try:
            await ctx.plane.remove_calendar_grant(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                ctx.get("grant_id"),
                _form_request_id(ctx),
            )
        except REFUSALS as err:
            return await self.failure(request, ctx, err)
        return _redirect(self.version_url(ctx, agent_id, version, "calendar-removed"))

    async def move_version(self, request: Request, ctx: Ctx, agent_id: str, version: int, action):
        plane = ctx.plane
        moves = {
            "submit": (plane.submit_version, "submitted"),
            "withdraw": (plane.withdraw_version, "withdrawn"),
            "reject": (plane.reject_version, "rejected"),
            "publish": (plane.publish_version, "published"),
        }
        if action not in moves:
            return _message("Not found", "There is no such action.", 404, ctx)
        call, done = moves[action]
        extra = {}
        if action == "submit":
            extra["base_sha256"] = await self.form_base(ctx, agent_id)
        if action == "publish":
            # The hash of the version the approver's page showed; the plane refuses a
            # different one. A form without it is refused as a changed version.
            extra["reviewed_sha256"] = ctx.get("definition_sha256").strip() or "none"
            extra |= reviewed(ctx)
        try:
            await call(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                version,
                request_id=_form_request_id(ctx),
                **extra,
            )
        except (AudienceError, WideningNotAcknowledged, GrantNotPicked) as err:
            status = page_status(status_of(err) or 409)
            return await self.version_page(
                request, ctx, agent_id, version, status, _console_refusal(err) or str(err)
            )
        except GrantProblems as err:
            return await self.version_page(
                request, ctx, agent_id, version, 409, str(err), reports=err.reports
            )
        except GrantCheckUnavailable:
            return await self.notion_down(request, ctx, agent_id, version)
        except DraftChanged as err:
            text = await self.changed_text(ctx, err, "Nothing was submitted.")
            return await self.failure(request, ctx, err, message=text)
        except VersionChanged:
            return _redirect(self.version_url(ctx, agent_id, version) + "?refused=version-changed")
        return _redirect(self.version_url(ctx, agent_id, version, done))

    async def people(self, request: Request, ctx: Ctx) -> Response:
        return await self.people_page(request, ctx, notice=self.notice(request))

    async def people_page(
        self,
        request: Request,
        ctx: Ctx,
        status: int = 200,
        error: str | None = None,
        notice: str | None = None,
    ) -> Response:
        """Who has access, a page at a time, and people found in Slack to add.

        A name search needs every person's name, so it looks all of them up; without one
        only the people on the page are.
        """
        members = await ctx.plane.list_members(ctx.tenant_id, ctx.user_id)
        stored = {m.user_id: m for m in members}
        everyone = [Person(a, True, stored.pop(a, None)) for a in ctx.config_admins]
        everyone += [Person(m.user_id, False, m) for m in stored.values()]
        if _asked(request, ctx, "q"):
            await ctx.names.resolve(users=[p.user_id for p in everyone])
        listing = Listing.of(
            request, ctx, everyone, lambda p: f"{ctx.person(p.user_id)} {p.user_id}"
        )
        shown = [p.user_id for p in listing.rows]
        await ctx.names.resolve(
            users=[*shown, *(p.record.added_by for p in listing.rows if p.record)]
        )
        find, after = _asked(request, ctx, "find"), _asked(request, ctx, "after")
        found = None
        if find:
            found = await ctx.plane.find_in_slack(
                ctx.tenant_id,
                ctx.principal,
                "person",
                find,
                after or None,
            )
        return _page(
            "people.html",
            status,
            ctx=ctx,
            listing=listing,
            find=find,
            after=after,
            found=found,
            have_access={p.user_id for p in everyone},
            roles=ROLES,
            error=error,
            notice=notice,
            base=self.base(ctx),
        )

    async def person_refused(
        self, request: Request, ctx: Ctx, err: Exception, message: str | None = None
    ) -> Response:
        """A refused change to a person, on the People page."""

        async def again(status: int, text: str) -> Response:
            return await self.people_page(request, ctx, status, text)

        user_id = request.path_params.get("user_id")
        if message is None and user_id and not isinstance(err, RoleForbidden):
            await ctx.names.resolve(users=[user_id])
            message = self.person_refusal(ctx, err, user_id)
        return await self.failure(request, ctx, err, rerender=again, message=message)

    @staticmethod
    def person_refusal(ctx: Ctx, err: Exception, user_id: str) -> str | None:
        """Why this person's access was not changed, by the refusal's type."""
        who = ctx.person(user_id)
        if isinstance(err, InvalidMember):
            return "Enter a Slack member ID." if not user_id else "Choose Creator or Admin."
        if user_id in ctx.config_admins:
            return f"{who} is an admin set outside the console, so that can't be changed here."
        if isinstance(err, MemberNotFound):
            return f"{who} doesn't have access, so there is nothing to change."
        if isinstance(err, Forbidden):
            return "Someone has to be an admin. Make someone else an admin first."
        return None

    async def add_member(self, request: Request, ctx: Ctx) -> Response:
        """Give access to everyone ticked, in turn. A refusal stops there and says who was
        added before it."""
        chosen = [u for u in dict.fromkeys(u.strip() for u in ctx.getlist("user_id")) if u]
        request_id = _form_request_id(ctx)
        added: list[str] = []
        try:
            if not chosen:
                raise InvalidMember("Choose someone to add first.")
            for user_id in chosen:
                await ctx.plane.invite_member(
                    ctx.tenant_id,
                    ctx.user_id,
                    user_id,
                    ctx.get("role"),
                    # One event per person, and still one per form sent twice.
                    request_id=request_id and _sha256(f"{request_id}\n{user_id}"),
                )
                added.append(user_id)
        except REFUSALS as err:
            await ctx.names.resolve(users=chosen)
            text = _console_refusal(err)
            if text is None and chosen:
                text = self.person_refusal(ctx, err, user_id)
            if text is None:
                known = type(err) is MemberError
                text = f"{ctx.person(user_id)} already has access." if known else str(err)
            if added:
                text = f"Added: {', '.join(map(ctx.person, added))}. Then this stopped it: {text}"
            return await self.person_refused(request, ctx, err, text)
        return _redirect(self.base(ctx) + "/people?done=member-added")

    async def change_role(self, request: Request, ctx: Ctx, user_id: str) -> Response:
        try:
            await ctx.plane.change_role(
                ctx.tenant_id,
                ctx.user_id,
                user_id,
                ctx.get("role"),
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            message = None
            if type(err) is MemberError:
                await ctx.names.resolve(users=[user_id])
                message = f"{ctx.person(user_id)} already has that role."
            return await self.person_refused(request, ctx, err, message)
        return self.done(ctx, "/people", "member-role")

    async def drop_member(self, request: Request, ctx: Ctx, user_id: str) -> Response:
        try:
            await ctx.plane.drop_member(
                ctx.tenant_id, ctx.user_id, user_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:
            return await self.person_refused(request, ctx, err)
        return self.done(ctx, "/people", "member-removed")

    async def activity(self, request: Request, ctx: Ctx) -> Response:
        """The audit log in plain words, newest first, for one agent or one UTC day if asked."""
        raw = request.query_params.get("before", "")
        before = int(raw) if raw.isascii() and raw.isdigit() and len(raw) < 19 else None
        agent_id = request.query_params.get("agent", "")
        if not AGENT_ID_PATTERN.fullmatch(agent_id):
            agent_id = ""
        day = _query_day(request)
        start = None if day is None else datetime(day.year, day.month, day.day, tzinfo=UTC)
        # One more than a page: whether there are earlier events. The last day there is
        # has no next one.
        events = await ctx.plane.audit_log(
            ctx.tenant_id,
            ctx.user_id,
            AUDIT_PAGE + 1,
            None if start is None or day == date.max else start + timedelta(days=1),
            before_seq=before,
            agent_id=agent_id or None,
            since=start,
        )
        earlier = len(events) > AUDIT_PAGE
        events = events[:AUDIT_PAGE]
        await ctx.name_agents()
        owners = await ctx.plane.run_owners(ctx.tenant_id, events)
        await ctx.names.resolve(
            users=[*(u for e in events for u in people_in(e)), *owners.values()],
            channels=[c for e in events for c in channels_in(e)],
        )
        channels = ctx.names.channels
        systems = await ctx.plane.catalog.system_names(ctx.tenant_id)
        names = Namer(
            ctx.person,
            lambda c: f"#{channels[c]}" if c in channels else c,
            ctx.agent,
            lambda c: systems.get(c, ""),
            lambda c: ctx.person(owners[c]) if c in owners else "",
        )
        agents = {a.agent_id for a in await ctx.plane.list_agents(ctx.tenant_id, ctx.principal)}
        choices = sorted(agents | {ASSISTANT_ID} | ({agent_id} if agent_id else set()))
        return _page(
            "activity.html",
            ctx=ctx,
            days=[
                (words, [(entry, describe(entry, names)) for entry in group])
                for words, group in by_day(entries(events), ctx.now)
            ],
            nobody_asked=lambda event: nobody_asked(event, names),
            agents=sorted(choices, key=lambda a: ctx.agent(a).casefold()),
            agent_id=agent_id,
            day="" if day is None else day.isoformat(),
            filters=urlencode({k: v for k, v in (("agent", agent_id), ("day", day or "")) if v}),
            earlier=events[-1].seq if earlier else None,
            before=before,
            base=self.base(ctx),
        )

    async def usage(
        self, request: Request, ctx: Ctx, status: int = 200, error: str | None = None
    ) -> Response:
        month = _asked(request, ctx, "month") or None
        report = await ctx.plane.usage_report(ctx.tenant_id, ctx.principal, month)
        budgets = await ctx.plane.budgets(ctx.tenant_id, ctx.principal)
        await ctx.name_agents()
        # The agents that spent most come first; the download has them all.
        lines = sorted(budgets.agents, key=lambda x: (-x.spend, x.agent_id))
        return _page(
            "usage.html",
            status,
            ctx=ctx,
            error=error,
            report=report,
            budgets=budgets,
            listing=Listing.of(
                request, ctx, lines, lambda x: f"{ctx.agent(x.agent_id)} {x.agent_id}"
            ),
            rows_shown=LIST_PAGE,
            notice=self.notice(request),
            months=recent_months(ctx.now),
            no_team=NO_TEAM,
            base=self.base(ctx),
        )

    async def set_budget(self, request: Request, ctx: Ctx) -> Response:
        """An empty agent field is the tenant-wide budget."""
        agent_id = ctx.get("agent_id").strip() or None
        try:
            await ctx.plane.set_budget(
                ctx.tenant_id,
                ctx.user_id,
                agent_id,
                ctx.get("amount"),
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            return await self.failure(request, ctx, err, rerender=self.usage_again(request, ctx))
        return self.done(ctx, "/usage", "budget-set")

    async def remove_budget(self, request: Request, ctx: Ctx) -> Response:
        agent_id = ctx.get("agent_id").strip() or None
        try:
            await ctx.plane.remove_budget(
                ctx.tenant_id, ctx.user_id, agent_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:
            return await self.failure(request, ctx, err, rerender=self.usage_again(request, ctx))
        return self.done(ctx, "/usage", "budget-removed")

    def usage_again(self, request: Request, ctx: Ctx) -> Callable[[int, str], Awaitable[Response]]:
        """The Usage page again, for a refused budget form."""

        async def again(status: int, message: str) -> Response:
            return await self.usage(request, ctx, status, message)

        return again

    async def switches(
        self, request: Request, ctx: Ctx, status: int = 200, error: str | None = None
    ) -> Response:
        """The kill switches, for admins. A creator reads an agent's state on its own page."""
        if not ctx.is_admin:
            raise RoleForbidden(f"'{ctx.user_id}' may not do this in tenant '{ctx.tenant_id}'")
        view = await ctx.plane.switches(ctx.tenant_id, ctx.principal)
        await ctx.name_agents()
        # What is off comes first.
        agents = sorted(view.agents, key=lambda x: (not x.off, x.target))
        listing = Listing.of(request, ctx, agents, lambda x: f"{ctx.agent(x.target)} {x.target}")
        lines = [view.all_agents, view.writes, *view.connectors, *listing.rows]
        await ctx.names.resolve(users=[x.switch.turned_off_by for x in lines if x.off])
        return _page(
            "switches.html",
            status,
            ctx=ctx,
            view=view,
            listing=listing,
            error=error,
            notice=self.notice(request),
            base=self.base(ctx),
        )

    async def turn_off(self, request: Request, ctx: Ctx) -> Response:
        """Turning off every agent or all writes also needs the confirm box ticked.

        Only an admin gets the confirm step; anyone else goes straight to the control
        plane, which refuses them."""
        scope = ctx.get("scope")
        if ctx.is_admin and scope in CONFIRMED_SWITCHES and ctx.get("confirm") != "yes":
            everyone = scope == "all_agents"
            what = "every agent" if everyone else "every change to other systems"
            return await self.switches(
                request, ctx, 422, f"Tick the box to confirm: this stops {what}."
            )
        await ctx.plane.turn_off(
            ctx.tenant_id,
            ctx.user_id,
            scope,
            ctx.get("target").strip(),
            request_id=_form_request_id(ctx),
        )
        return self.done(ctx, "/switches", "switch-off")

    async def turn_on(self, request: Request, ctx: Ctx) -> Response:
        await ctx.plane.turn_on(
            ctx.tenant_id,
            ctx.user_id,
            ctx.get("scope"),
            ctx.get("target").strip(),
            request_id=_form_request_id(ctx),
        )
        return self.done(ctx, "/switches", "switch-on")

    # --- tenant settings --------------------------------------------------------

    async def settings(self, request: Request, ctx: Ctx) -> Response:
        return await self.settings_page(request, ctx, notice=self.notice(request))

    async def settings_page(
        self,
        request: Request,
        ctx: Ctx,
        status: int = 200,
        error: str | None = None,
        notice: str | None = None,
        webhook_token: str | None = None,
    ) -> Response:
        """The admin settings page. ``webhook_token`` is shown once, after a reveal."""
        view = await ctx.plane.tenant_settings(ctx.tenant_id, ctx.principal)
        switches = await ctx.plane.switches(ctx.tenant_id, ctx.principal)
        budgets = await ctx.plane.budgets(ctx.tenant_id, ctx.principal)
        await ctx.names.resolve(users=[view.notion_connected_by])
        await ctx.name_agents()
        # Every agent with a problem is listed, and only the first of the others.
        failing, unchecked, working = [], [], []
        for agent in view.published:
            row = view.health.get(agent.agent_id)
            if row is None:
                unchecked.append(agent)
            else:
                (failing if row.status == UNAVAILABLE else working).append(agent)
        others = unchecked + working
        slack = {c.id: c.name for c in view.slack_channels or []}
        fixed = sorted(view.channels.items(), key=lambda x: (slack.get(x[0], x[0]), x[0]))
        listing = Listing.of(
            request, ctx, fixed, lambda x: f"{slack.get(x[0], '')} {x[0]} {ctx.agent(x[1])}"
        )
        return _page(
            "settings.html",
            status,
            ctx=ctx,
            view=view,
            switches=switches,
            budget=budgets.tenant,
            limit=budgets.limit,
            health_agents=failing + others[:LIST_PAGE],
            failing=len(failing),
            never_checked=len(unchecked),
            listing=listing,
            slack=slack,
            # A channel can be chosen while Slack can't be read if it has an agent now.
            choices=sorted(
                (slack | {c: slack.get(c, c) for c in view.channels}).items(),
                key=lambda x: (x[1], x[0]),
            ),
            channel=_asked(request, ctx, "channel"),
            unlisted=max(0, len(others) - LIST_PAGE),
            open_section=_open_section(request, ctx),
            picker_enabled=self.deps.picker is not None,
            google_signin_enabled=self.deps.google_signin is not None,
            webhook_token=webhook_token,
            error=error,
            notice=notice,
            base=self.base(ctx),
        )

    def settings_again(self, request: Request, ctx: Ctx) -> Callable[[int, str], Awaitable]:
        """The Settings page again, for a refused form."""

        async def again(status: int, message: str) -> Response:
            return await self.settings_page(request, ctx, status, message)

        return again

    async def set_routing(self, request: Request, ctx: Ctx) -> Response:
        """Who answers first."""
        try:
            await ctx.plane.set_default_agent(
                ctx.tenant_id,
                ctx.user_id,
                ctx.get("default_agent").strip() or None,
                request_id=_form_request_id(ctx),
                acknowledge_automatic=ctx.get("checked_reach") == "yes",
            )
        except REFUSALS as err:
            return await self.failure(request, ctx, err, rerender=self.settings_again(request, ctx))
        return _redirect(self.base(ctx) + "/settings?done=routing-saved")

    async def set_channel(self, request: Request, ctx: Ctx) -> Response:
        """One channel's fixed agent, or the end of it. A form is one channel, so it stays
        small however many there are."""
        channel, agent_id = ctx.get("channel").strip(), ctx.get("agent_id").strip()
        try:
            await ctx.plane.set_channel_agent(
                ctx.tenant_id,
                ctx.user_id,
                channel,
                None if ctx.get("remove") == "yes" else agent_id,
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:
            message = None
            if isinstance(err, ConfigError):
                message = await self.channel_refusal(ctx, channel, agent_id)
            return await self.failure(
                request, ctx, err, rerender=self.settings_again(request, ctx), message=message
            )
        return self.done(ctx, "/settings", "channel-saved")

    @staticmethod
    async def channel_refusal(ctx: Ctx, channel: str, agent_id: str) -> str | None:
        if not CHANNEL_ID.fullmatch(channel) or not agent_id:
            return "Choose a channel and its agent."
        await ctx.name_agents()
        agents = await ctx.plane.agent_summaries(ctx.tenant_id, ctx.principal)
        if not any(a.agent_id == agent_id and a.live_version is not None for a in agents):
            return f"{agent_id} isn't published, so it can't answer in a channel yet."
        await ctx.names.resolve(channels=[channel])
        name = ctx.names.channels.get(channel)
        return (
            f"{ctx.agent(agent_id)} can't be used in {f'#{name}' if name else channel}. "
            "Add the channel to who can use that agent first."
        )

    async def set_approval_policy(self, request: Request, ctx: Ctx) -> Response:
        """One low-risk action's approval switch; the control plane checks the role."""
        try:
            await ctx.plane.set_approval_policy(
                ctx.tenant_id,
                ctx.user_id,
                ctx.get("action").strip(),
                ctx.get("policy").strip(),
                request_id=_form_request_id(ctx),
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.settings_page(request, ctx, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.base(ctx) + "/settings?done=approval-policy-saved")

    async def set_weekly_findings(self, request: Request, ctx: Ctx) -> Response:
        """Whether people get the weekly message about what to fix."""
        choice = ctx.get("weekly")
        try:
            if choice not in ("on", "off"):
                raise ConfigError("choose on or off")
            await ctx.plane.set_weekly_findings(
                ctx.tenant_id, ctx.user_id, choice == "on", request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:
            return await self.failure(request, ctx, err, rerender=self.settings_again(request, ctx))
        return _redirect(f"{self.base(ctx)}/settings?done=findings-{choice}")

    async def notion_connect_start(
        self, request: Request, ctx: Ctx, agent_id: str = "", card: str = ""
    ) -> Response:
        """Begin Connect Notion: the picker's state mechanism, purpose ``connect``. With a
        ``card`` it ends in the conversation about ``agent_id``."""
        picker = self.deps.picker
        if picker is None:
            return _message(
                "Not available", "Connecting Notion is not set up on this console.", 404, ctx
            )
        await ctx.plane.require_settings_admin(ctx.tenant_id, ctx.principal)
        parsed = read_session_cookie(request.cookies.get(SESSION_COOKIE))
        token = parsed[1] if parsed else ""
        flow = Flow(
            ctx.tenant_id,
            ctx.user_id,
            session_hash(token),
            agent_id,
            0,
            purpose="connect",
            card=card,
        )
        state = picker.sessions.begin(flow, ctx.now)
        return _forward(
            notion_authorize_url(
                picker.config, self.deps.console.sign_in, state, owner="workspace"
            ),
            "Notion",
        )

    async def notion_connect_callback(self, request: Request, flow: Flow) -> Response:
        """Notion sent the browser back from a workspace authorization."""
        back = f"/ui/{quote(flow.tenant_id, safe='')}/settings"
        if flow.card:
            back = self.talk.url(flow.tenant_id, flow.agent_id)
        query = request.query_params
        code = query.get("code", "")
        if query.get("error") or not code or len(code) > 1024:
            return _redirect(back)
        picker = self.deps.picker
        try:
            grant = await picker.oauth.connect_workspace(
                code, picker.config.redirect_uri(self.deps.console.sign_in)
            )
        except NotionPickerError as err:
            log.warning("notion connect failed tenant_id=%s: %s", flow.tenant_id, err)
            return _message(
                "Notion unavailable",
                "Couldn't connect Notion just now. Nothing was changed; try again.",
                page_status(502),
                back=back,
            )
        try:
            await self.deps.plane.connect_notion(flow.tenant_id, flow.user_id, grant)
        except Forbidden as err:
            return _message("Not allowed", _console_refusal(err) or str(err), 403, back=back)
        except ConfigError as err:
            return _message("Not possible now", str(err), 409, back=back)
        except TenantKeyError as err:
            log.warning("notion connect refused tenant_id=%s: %s", flow.tenant_id, err)
            return _message(
                "Not available",
                "This organisation's encryption key is not available yet. Try again in a moment.",
                503,
                back=back,
            )
        if flow.card:
            items = [CardItem("notion", "Notion")]
            return await self.talk.finish(
                flow.tenant_id, flow.user_id, flow.agent_id, flow.card, "connect", items
            )
        return _redirect(back + "?done=notion-connected")

    async def notion_disconnect(self, request: Request, ctx: Ctx) -> Response:
        try:
            changed = await ctx.plane.disconnect_notion(
                ctx.tenant_id, ctx.user_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.settings_page(request, ctx, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        if not changed:
            return await self.settings_page(
                request,
                ctx,
                409,
                "Nothing is stored to disconnect: Notion is not connected in the console. "
                "The environment variable, if set, is unchanged.",
            )
        return _redirect(self.base(ctx) + "/settings?done=notion-disconnected")

    async def drive_connect(self, request: Request, ctx: Ctx) -> Response:
        """Connect Google Drive: the control plane creates the tenant's account and checks
        the role; a Google failure shows on the settings page with nothing stored."""
        try:
            await ctx.plane.connect_drive(
                ctx.tenant_id, ctx.user_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.settings_page(request, ctx, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.base(ctx) + "/settings?done=drive-connected")

    async def google_connect_start(self, connector: str, request: Request, ctx: Ctx) -> Response:
        """Begin the sign-in as the agent's Google account for one connection: the picker's
        state mechanism, bound to this admin's console session and tenant. The state is what
        says which connection the answer is for."""
        signin = self.deps.google_signin
        if signin is None:
            return _message(
                "Not available",
                "Signing in as the agent's Google account is not set up on this console.",
                404,
                ctx,
            )
        await ctx.plane.require_settings_admin(ctx.tenant_id, ctx.principal)
        parsed = read_session_cookie(request.cookies.get(SESSION_COOKIE))
        token = parsed[1] if parsed else ""
        flow = Flow(ctx.tenant_id, ctx.user_id, session_hash(token), "", 0, purpose=connector)
        state = signin.sessions.begin(flow, ctx.now)
        return _forward(
            google_authorize_url(signin.config, self.deps.console.sign_in, state, connector),
            "Google",
        )

    async def google_callback(self, request: Request) -> Response:
        """Google sent the browser back from the sign-in. The state must be one this
        session began; the account must be a Workspace user."""
        signin = self.deps.google_signin
        session = await self.session_of(request)
        if signin is None or session is None:
            return _redirect("/login")
        now = self.deps.console.clock()
        parsed = read_session_cookie(request.cookies.get(SESSION_COOKIE))
        flow = signin.sessions.finish(request.query_params.get("state", ""), now)
        mine = (
            flow is not None
            and parsed is not None
            and flow.session_hash == session_hash(parsed[1])
            and flow.tenant_id == session.tenant_id
            and flow.user_id == session.user_id
        )
        if not mine or flow is None:
            return _message("Could not sign in", "That Google sign-in is not valid.", 400)
        back = f"/ui/{quote(flow.tenant_id, safe='')}/settings"
        query = request.query_params
        code = query.get("code", "")
        if query.get("error") or not code or len(code) > 1024:
            return _redirect(back)
        try:
            grant = await signin.oauth.connect_user(
                code, signin.config.redirect_uri(self.deps.console.sign_in), flow.purpose
            )
        except GoogleSignInError as err:
            await self.deps.plane.refuse_google_sign_in(err.refused)
            if isinstance(err, NotWorkspaceAccount):
                return _message("Not a Workspace account", NOT_WORKSPACE, 422, back=back)
            if isinstance(err, AccessMissing):
                return _message("Not enough access", ACCESS_MISSING, 422, back=back)
            log.warning("google sign-in failed tenant_id=%s: %s", flow.tenant_id, err)
            return _message(
                "Google unavailable",
                "Couldn't sign in with Google just now. Nothing was changed; try again.",
                page_status(502),
                back=back,
            )
        try:
            plane = self.deps.plane
            connect = (
                plane.connect_calendar_user
                if flow.purpose == CALENDAR
                else plane.connect_drive_user
            )
            await connect(flow.tenant_id, flow.user_id, grant)
        except Forbidden as err:
            return _message("Not allowed", _console_refusal(err) or str(err), 403, back=back)
        except (ConfigError, GoogleError) as err:
            return _message("Not possible now", str(err), 409, back=back)
        except TenantKeyError as err:
            log.warning("google connect refused tenant_id=%s: %s", flow.tenant_id, err)
            return _message(
                "Not available",
                "This organisation's encryption key is not available yet. Try again in a moment.",
                503,
                back=back,
            )
        return _redirect(back + f"?done={flow.purpose}-user-connected")

    async def drive_disconnect(self, request: Request, ctx: Ctx) -> Response:
        try:
            kind = await ctx.plane.drive_connection_kind(ctx.tenant_id, ctx.user_id)
            changed = await ctx.plane.disconnect_drive(
                ctx.tenant_id, ctx.user_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.settings_page(request, ctx, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        if not changed:
            return await self.settings_page(
                request, ctx, 409, "Nothing is stored to disconnect: Google Drive is not connected."
            )
        done = "drive-user-disconnected" if kind == "user" else "drive-disconnected"
        return _redirect(self.base(ctx) + f"/settings?done={done}")

    async def calendar_connect(self, request: Request, ctx: Ctx) -> Response:
        """Connect Google Calendar with the organisation's built-in address, the same as
        Drive's; the control plane checks the role."""
        try:
            await ctx.plane.connect_calendar(
                ctx.tenant_id, ctx.user_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.settings_page(request, ctx, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.base(ctx) + "/settings?done=calendar-connected")

    async def calendar_disconnect(self, request: Request, ctx: Ctx) -> Response:
        async def again(status: int, message: str) -> Response:
            return await self.settings_page(request, ctx, status, message)

        try:
            changed = await ctx.plane.disconnect_calendar(
                ctx.tenant_id, ctx.user_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:
            return await self.failure(request, ctx, err, rerender=again)
        if not changed:
            return await again(409, "Nothing to disconnect: Google Calendar is not connected.")
        return _redirect(self.base(ctx) + "/settings?done=calendar-disconnected")

    async def webhook_reveal(self, request: Request, ctx: Ctx) -> Response:
        try:
            token = await ctx.plane.reveal_webhook_token(
                ctx.tenant_id, ctx.user_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.settings_page(request, ctx, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        return await self.settings_page(request, ctx, webhook_token=token)

    async def webhook_confirm(self, request: Request, ctx: Ctx) -> Response:
        try:
            await ctx.plane.confirm_webhook_token(
                ctx.tenant_id, ctx.user_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.settings_page(request, ctx, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.base(ctx) + "/settings?done=webhook-confirmed")

    async def webhook_clear(self, request: Request, ctx: Ctx) -> Response:
        try:
            await ctx.plane.clear_webhook_token(
                ctx.tenant_id, ctx.user_id, request_id=_form_request_id(ctx)
            )
        except REFUSALS as err:

            async def again(status: int, message: str) -> Response:
                return await self.settings_page(request, ctx, status, message)

            return await self.failure(request, ctx, err, rerender=again)
        return _redirect(self.base(ctx) + "/settings?done=webhook-cleared")

    async def asset(self, request: Request) -> Response:
        """The pages' styles and script. Kept by browsers only under the address of these exact
        files: during a release another version's address may reach this process."""
        found = ASSETS.get(request.path_params["name"])
        if found is None:
            return _message("Not found", "There is no such page.", 404)
        mine = request.query_params.get("v") == ASSET_VERSION
        kept = "public, max-age=31536000, immutable" if mine else "no-store"
        return Response(found[0], media_type=found[1], headers={"Cache-Control": kept})

    async def usage_csv(self, request: Request, ctx: Ctx) -> Response:
        """The page's aggregates as a download. It only reads, so it is a GET."""
        month = request.query_params.get("month") or None
        report = await ctx.plane.usage_report(ctx.tenant_id, ctx.principal, month)
        return Response(
            report.csv_text(),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="usage-{report.month}.csv"'},
        )


NOTION_DOWN = "Couldn't reach Notion just now; nothing was changed. Try again."

# The Copy button on the settings page: copy the named element's text, or select it
# when the clipboard is not available (plain http on a non-loopback host).
_TITLES = {
    403: "Not allowed",
    404: "Not found",
    409: "Not possible now",
    422: "Invalid",
    503: "Notion could not be reached",
}


def reviewed(ctx: Ctx) -> dict[str, Any]:
    """What the approver's page showed and what they confirmed on it, for ``publish_version``."""
    return {
        "confirm_audience": _audience_confirmation(ctx),
        "acknowledge_widening": ctx.get("widening") == "yes",
        "reviewed_published": ctx.get("reviewed_published").strip() or "unknown",
        "reviewed_access": ctx.get("reviewed_access").strip() or "unknown",
    }


def _console_refusal(err: Exception, publish: str = "publish") -> str | None:
    """The console's own sentence for a missing role, a refused audience confirmation or a
    changed reach, or None.

    Chosen by the refusal's type and structured counts, never by rewriting the API's
    message; every other refusal keeps the control plane's text. ``publish`` is what the page
    calls publishing.
    """
    if isinstance(err, RoleForbidden):
        return "You don't have permission to do this. Ask an admin."
    if isinstance(err, InvalidBudget):
        return "Enter an amount in dollars, above zero, such as 50 or 12.50."
    if isinstance(err, BudgetNotFound):
        return "There is no limit to remove."
    if isinstance(err, AccessChanged):
        return "What this agent can reach changed since you opened this page. Look again."
    if not isinstance(err, AudienceNotConfirmed) or err.counts is None:
        return None
    c = err.counts
    people = (
        f"{counted(c['total'], 'person', 'people')}: {counted(c['guests'], 'guest', 'guests')}, "
        f"{c['external']} from other workspaces"
    )
    if err.place == "channel":
        box = "I confirm these people may see what this agent says here"
        action = "resume"
        who = "The people in this channel"
    else:
        box = "I confirm these people may see what this agent can access"
        action = publish
        who = "The people who can reach this agent"
    if err.changed:
        return (
            f"{who} changed since they were counted ({people}). "
            f"Review them, tick '{box}' and {action} again."
        )
    return f"Tick '{box}' ({people}) and {action} again."


def _audience_confirmation(ctx: Ctx) -> dict[str, int] | None:
    """The counts the approver ticked the box for, or None when the box is not ticked.

    A count that is not a plain number is treated as no confirmation.
    """
    if ctx.get("confirm") != "yes":
        return None
    counts = {name: ctx.get(name).strip() for name in ("total", "guests", "external")}
    if not all(value.isdigit() and len(value) < 9 for value in counts.values()):
        return None
    return {name: int(value) for name, value in counts.items()}


def _form_request_id(ctx: Ctx) -> str | None:
    """The audit nonce for a form that carries a one-time token, or None without one.

    The token is made when the page is rendered, so a double click or a resent form is one
    request. It is hashed with the signed-in user, so no token is another user's.
    """
    token = ctx.get("request_id").strip()
    if not (token.isalnum() and 16 <= len(token) <= 64):
        return None
    return _sha256(f"{ctx.user_id}\n{token}")


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _agent_row(ctx: Ctx, agent: AgentSummary, name: str, live: LiveState) -> AgentRow:
    """``live`` is the state of its published version, if it has one."""
    waiting = agent.open_status == PENDING
    if agent.live_version is None:
        words = "Waiting for an admin" if waiting else "Not on yet"
        if waiting and ctx.is_admin:
            words = "Waiting for approval"
        live = LiveState(words, "warn" if waiting else "")
    return AgentRow(agent, name, live, review=waiting and ctx.is_admin)


def _held(agent) -> list[tuple[str, str, str]]:
    """What an agent can read, as its page lists it: name, source, and the ID of one whose
    line would read like another's."""
    grants = agent.grants
    rows = [
        *((g.name, "Notion list", g.id) for g in grants.notion_databases),
        *((g.name, "Notion", g.id) for g in grants.notion_pages),
        *((g.name, "Google Drive", g.id) for g in grants.drive),
        *((g.name, "Google Form", g.id) for g in grants.forms),
        *((g.name, "Google Calendar", g.id) for g in grants.calendars),
    ]
    lines = Counter((read_as(name), source) for name, source, _ in rows)
    return [(n, s, i if lines[read_as(n), s] > 1 else "") for n, s, i in rows]


def run_doubts(review) -> list[str]:
    """What the approver should know of the test run beside the publish button; empty when
    every question passed on what would be published."""
    run = review.run
    if run is None:
        return ["There is no test run yet."]
    if run.status == RUNNING:
        doubts = ["The test run is still going."]
    elif run.status == FAILED:
        doubts = ["The last test run did not finish."]
    else:
        counts = [
            (run.count("fail"), "failed"),
            (run.count("error"), "did not finish"),
            (run.count("not_run"), "not run"),
        ]
        said = [f"{n} {words}" for n, words in counts if n]
        doubts = [f"Test questions: {', '.join(said)}."] if said else []
    if review.stale:
        doubts.append(
            "The draft or its test cases changed after its last test run; "
            "the results above are older than what runs now."
        )
    return doubts


def _open_section(request: Request, ctx: Ctx) -> str | None:
    """The folded part of Settings to show open: the one the form just sent belongs to, or
    the one whose list is being read."""
    if any(_asked(request, ctx, name) for name in ("channel", "q", "page")):
        return "routing"
    came_from = request.url.path.split("/settings")[-1] + request.query_params.get("done", "")
    return next((x for x in ("routing", "approval", "webhook", "findings") if x in came_from), None)


def _offers_latest(err: Exception) -> bool:
    """Whether the refused page is behind the stored version, so it links to the latest."""
    return isinstance(err, (DraftChanged, PageOutOfDate))


def _day(value: datetime) -> str:
    value = value.astimezone(UTC)
    return f"{value.day} {value:%B %Y}"


def _same(a: str, b: str) -> bool:
    return hmac.compare_digest(a.encode(), b.encode())


def install_web_ui(
    app: FastAPI,
    own_assistant: OwnAssistantConfig | None = None,
    custom_systems: bool = False,
) -> None:
    ui = WebUI(app, own_assistant is not None)
    if own_assistant is not None:
        from agentos.own_assistant_web import install_own_assistant

        install_own_assistant(ui, own_assistant)
    if custom_systems:
        from agentos.custom_web import install_custom_systems

        install_custom_systems(ui)
