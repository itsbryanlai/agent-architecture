"""Workflow and schedule IDs. These functions are the only place IDs are built.

Every ID starts with the tenant ID, so workflows from different tenants can
never collide and every ID says whose data it belongs to.
"""

import hashlib
import re
import uuid
from datetime import date, datetime

from agentos.connectors.base import is_custom_connector
from agentos.connectors.notion import normalize_id


def tenant_for_slack_team(team_id: str) -> str:
    """The stable tenant ID of a Slack workspace: its team ID, lower-cased, behind a prefix.

    One workspace always maps to the same tenant, so a reinstall finds the row the
    first install created. The caller checks the result against ``TENANT_ID_PATTERN``.
    """
    return f"t-{team_id.lower()}"


def conversation_id(tenant: str, channel: str, thread_ts: str) -> str:
    return f"{tenant}:conv:{channel}:{thread_ts}"


def thread_key(tenant: str, channel: str, thread_ts: str) -> str:
    """The key of a Slack thread in the ``threads`` table."""
    return f"{tenant}:thread:{channel}:{thread_ts}"


def asked_prefix(tenant: str) -> str:
    """What the key of every conversation begins with in which one agent asked another."""
    return f"{tenant}:asked:"


def partner_key(tenant: str, parent_key: str, step_key: str, position: int) -> str:
    """The conversation of one ask: the call at this place of this step of the conversation or
    run ``parent_key``. A step of a conversation names its event and one of a run only its
    number, so both parts are needed."""
    made_in = f"{parent_key}\n{step_key}\n{position}"
    return f"{asked_prefix(tenant)}{hashlib.sha256(made_in.encode()).hexdigest()}"


def is_asked(tenant: str, conversation_id: str) -> bool:
    return conversation_id.startswith(asked_prefix(tenant))


def _rollout_prefix(tenant: str) -> str:
    return f"{tenant}:rollout:"


def rollout_question_key(rollout: str) -> str:
    """The one question a run asks. ``rollout`` starts with the tenant, as in every key here."""
    return f"{rollout}:question"


def rollout_list_key(rollout: str, part: int) -> str:
    """One message of the list a run posts, counted from 1."""
    return f"{rollout}:list:{part}"


def rollout_notice_key(rollout: str) -> str:
    """The one line a run posts when it ends without a list."""
    return f"{rollout}:notice"


def decision_event_id(form: str, values_sha256: str) -> str:
    """The ``inbound_events`` row that holds what somebody typed in the form of a decision (not a
    Slack event). The same values sent twice from one form are one row, other values another."""
    return f"decision:{form}:{values_sha256}"


def rollout_id(tenant: str, uuid: str) -> str:
    """One run that looks for what a decision affects. Its model calls and costs carry this ID
    where a turn's carry their conversation."""
    return f"{_rollout_prefix(tenant)}{uuid}"


def started_rollout_id(tenant: str, event_id: str) -> str:
    """The run that the button under an answer starts: one for the message that was answered,
    however often it is clicked."""
    return rollout_id(tenant, str(uuid.uuid5(uuid.NAMESPACE_URL, f"{tenant}:{event_id}")))


def no_question_prefixes(tenant: str) -> list[str]:
    """What the keys begin with under which no person asked the agent a question: one agent asked
    another, or a run looked for what a decision affects."""
    return [asked_prefix(tenant), _rollout_prefix(tenant)]


def holds_no_question(tenant: str, conversation_id: str) -> bool:
    return conversation_id.startswith(tuple(no_question_prefixes(tenant)))


def task_id(tenant: str, uuid: str) -> str:
    return f"{tenant}:task:{uuid}"


def proposed_tasks_prefix(tenant: str, trigger: str) -> str:
    """What the ID of every task that a trigger's runs proposed starts with."""
    return f"{task_id(tenant, trigger)}:"


def proposed_task_id(tenant: str, trigger: str, run_key: str, step: int, position: int) -> str:
    """The task of the call at this place of a run: the same whenever the step is looked at."""
    run = hashlib.sha256(run_key.encode()).hexdigest()[:20]
    return f"{proposed_tasks_prefix(tenant, trigger)}{run}:{step}-{position}"


def proposed_change_key(task: str) -> str:
    """What a proposed change is, to tell the same one proposed again."""
    return f"{task}:proposed"


def knowledge_scope(page_id: str) -> str:
    """The scope name for a granted root page: every page under it shares it."""
    return f"notion:page:{normalize_id(page_id)}"


def drive_scope(granted_id: str) -> str:
    """The scope name for a granted Drive folder, file or shared drive: everything under
    it shares it."""
    return f"drive:{granted_id}"


def scope_root(scope: str) -> str:
    """The granted ID a scope from ``knowledge_scope`` or ``drive_scope`` is named after."""
    return scope.rsplit(":", 1)[-1]


def is_drive_scope(scope: str) -> bool:
    """True for a scope ``drive_scope`` built: a Drive folder, file or shared drive."""
    return scope.startswith("drive:")


def index_workflow_id(tenant: str, scope: str) -> str:
    return f"{tenant}:index:{scope}"


def index_schedule_id(tenant: str, scope: str) -> str:
    return f"{tenant}:index-schedule:{scope}"


def drive_index_workflow_id(tenant: str, scope: str) -> str:
    return f"{tenant}:drive-index:{scope}"


def drive_index_schedule_id(tenant: str, scope: str) -> str:
    return f"{tenant}:drive-index-schedule:{scope}"


def retention_workflow_id(tenant: str) -> str:
    return f"{tenant}:retention"


def retention_schedule_id(tenant: str) -> str:
    return f"{tenant}:retention-schedule"


def creator_access_workflow_id(tenant: str) -> str:
    return f"{tenant}:creator-access"


def creator_access_schedule_id(tenant: str) -> str:
    return f"{tenant}:creator-access-schedule"


def slack_directory_workflow_id(tenant: str) -> str:
    return f"{tenant}:slack-directory"


def slack_directory_schedule_id(tenant: str) -> str:
    return f"{tenant}:slack-directory-schedule"


def findings_workflow_id(tenant: str) -> str:
    return f"{tenant}:findings"


def findings_schedule_id(tenant: str) -> str:
    return f"{tenant}:findings-schedule"


def system_check_workflow_id(tenant: str) -> str:
    return f"{tenant}:system-check"


def system_check_schedule_id(tenant: str) -> str:
    return f"{tenant}:system-check-schedule"


def custom_connector(uuid: str) -> str:
    """The name of a system a tenant connects itself, from a new random UUID's hex digits."""
    return f"custom:{uuid[:10]}"


def connector_credential_kind(connector: str) -> str:
    """The credential kind of the sign-in to a tenant's own system; the row carries the tenant."""
    if not is_custom_connector(connector):
        raise ValueError("not a connector of a tenant's own system")
    return f"connector:{connector.removeprefix('custom:')}"


def custom_action_name(connector: str, tool: str) -> str:
    """The name the model and a definition know a tool of a tenant's own system by.

    ``connector`` is its ``custom:<id>``. The tool's name is the server's: cleaned to what a
    model service accepts and shortened, so the hash of the raw one tells two apart that read
    alike. At most 64 characters, and never taken apart again.
    """
    if not is_custom_connector(connector):
        raise ValueError("not a connector of a tenant's own system")
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", tool)[:44].strip("_") or "tool"
    digest = hashlib.sha256(tool.encode("utf-8", "surrogatepass")).hexdigest()[:6]
    return f"x_{connector.removeprefix('custom:')}_{cleaned}_{digest}"


def findings_message_key(tenant: str, week: str, person: str) -> str:
    """The idempotency key of one person's message about a week."""
    return f"{tenant}:findings:{week}:{person}"


def notion_creator_kind(user_id: str) -> str:
    """The credential kind of one creator's kept Notion sign-in; the row carries the tenant."""
    return f"notion_creator:{user_id}"


def drive_account_id(tenant_id: str) -> str:
    """The tenant's Google service-account ID, deterministic from the tenant ID so a
    retried connect finds the same account. Google's class is 6-30 characters, a letter
    then lowercase letters, digits and hyphens; a tenant ID does not fit it, so this
    carries the tenant's hash instead of the tenant ID itself.
    """
    return f"ag-{hashlib.sha256(tenant_id.encode()).hexdigest()[:24]}"


def page_refresh_id(tenant: str, page_id: str) -> str:
    """One refresh workflow per page, so a burst of events lands in one run."""
    return f"{tenant}:page-refresh:{normalize_id(page_id)}"


def test_case_id(tenant: str, uuid: str) -> str:
    """One test case of one agent version."""
    return f"{tenant}:test-case:{uuid}"


def test_run_id(tenant: str, uuid: str) -> str:
    """One test run of one agent version; also its workflow ID."""
    return f"{tenant}:test-run:{uuid}"


def decision_case_id(tenant: str, uuid: str) -> str:
    """One decision that a version of an agent is checked on."""
    return f"{tenant}:decision-case:{uuid}"


def decision_check_id(tenant: str, uuid: str) -> str:
    """One check of a version on its decisions; also its workflow ID."""
    return f"{tenant}:decision-check:{uuid}"


def decision_check_notice_key(run_id: str) -> str:
    """The idempotency key of the message that tells who started a check that it ended."""
    return f"{run_id}:notice"


def decision_check_rollout_id(tenant: str, run_id: str, case_id: str) -> str:
    """The search of one decision in one check. It follows from both, so whoever closes a check
    finds its searches without a list of them."""
    run, case = run_id.rpartition(":")[2], case_id.rpartition(":")[2]
    return f"{_rollout_prefix(tenant)}{run}:{case}"


def is_test_run(channel: str) -> bool:
    """Whether a turn's ``channel`` is a run of the test questions: ``test_run_id`` stands there
    then, and no Slack channel ID holds a colon."""
    return ":test-run:" in channel


def test_run_notice_key(run_id: str) -> str:
    """The idempotency key of the message that tells who started a run that it ended."""
    return f"{run_id}:notice"


def test_conversation_id(run_id: str, case_id: str) -> str:
    """The conversation one test case runs in. ``run_id`` carries the tenant."""
    return f"{run_id}:conv:{case_id}"


# Audit event keys. Each names one thing that happened, so an activity that
# retries records it once. Every key starts with the tenant ID.


def audit_tool_call_key(conversation_id: str, tool_use_id: str) -> str:
    return f"{conversation_id}:audit:tool:{tool_use_id}"


def sent_once_key(call_key: str) -> str:
    """The record that a call to a tenant's own system was sent. ``call_key`` names the call."""
    return f"{call_key}:sent"


def call_write_key(task: str) -> str:
    """The one call a task makes in a system of the tenant's own: sent once for the task, not
    once for each approval. The answer is kept under it too."""
    return f"{task}:call"


def audit_answer_key(conversation_id: str, placeholder_ts: str) -> str:
    return f"{conversation_id}:audit:answer:{placeholder_ts}"


def audit_notice_key(conversation_id: str, tool: str, marker: str) -> str:
    """A non-answer final text: ``marker`` is the placeholder ts or the reply's idempotency key."""
    return f"{conversation_id}:audit:notice:{tool}:{marker}"


def audit_feedback_key(
    conversation_id: str, answer_ts: str, voter: str, vote: str, at: datetime
) -> str:
    """One click on one answer. Every click is audited, so the key carries the vote's time:
    up → down → up records three events and an identical double click records twice (Slack
    does not retry clicks). The reason text is never part of the event."""
    return f"{conversation_id}:audit:feedback:{answer_ts}:{voter}:{vote}:{at.isoformat()}"


def audit_hand_off_key(tenant: str, event_id: str) -> str:
    return f"{tenant}:audit:hand-off:{event_id}"


def audit_approval_key(task: str, nonce: str) -> str:
    return f"{task}:audit:approval:{nonce}"


def audit_approval_closed_key(task: str, nonce: str) -> str:
    """An approval that closed without a write: the requester declined it, or it expired."""
    return f"{task}:audit:approval-closed:{nonce}"


def audit_write_key(idem_key: str, outcome: str, nonce: str = "") -> str:
    """``idem_key`` is the write's idempotency key, ``{task_id}:create`` or ``:comment``.
    ``nonce`` names the approval, for a refusal that can happen once per approval."""
    key = f"{idem_key}:audit:write:{outcome}"
    return f"{key}:{nonce}" if nonce else key


def audit_control_key(tenant: str, kind: str, nonce: str) -> str:
    """One agent-lifecycle or membership change made through the control plane."""
    return f"{tenant}:audit:control:{kind}:{nonce}"


def audit_import_key(tenant: str, agent_id: str) -> str:
    """The audit event for an agent the one-time YAML import inserted: one per agent."""
    return f"{tenant}:audit:import:{agent_id}"


def audit_audience_refused_key(tenant: str, event_id: str, agent_id: str, target: str = "") -> str:
    """An audience refusal, once each. ``agent_id`` is the refused agent; ``target``, when set,
    is the other party in a refused hand-off (the front door now, the specialist in pre-patch
    histories)."""
    return f"{tenant}:audit:audience-refused:{event_id}:{agent_id}:{target}"


def audience_refusal_key(event_id: str, agent_id: str) -> str:
    """The idempotency key of the reply that tells the asker an agent is not open to them."""
    return f"{event_id}:audience:{agent_id}"


def empty_message_key(event_id: str, agent_id: str) -> str:
    """The idempotency key of the reply that asks for a question after a message with no text."""
    return f"{event_id}:empty:{agent_id}"


# Usage row keys. Each names one attempt of one activity: a retry that calls the
# provider again is billed again, so it gets its own row, while the same attempt
# recorded twice stores one. Every key starts with the tenant ID.


def usage_call_key(
    tenant: str, workflow_id: str, run_id: str, activity_id: str, attempt: int
) -> str:
    """The model call made by one attempt of one activity of one workflow run."""
    return f"{tenant}:usage:{workflow_id}:{run_id}:{activity_id}:{attempt}"


def usage_part_key(call_key: str, part: str) -> str:
    """One of several paid calls that one attempt of an activity makes (``usage_call_key``)."""
    return f"{call_key}:{part}"


def usage_embedding_key(
    tenant: str,
    workflow_id: str,
    run_id: str,
    activity_id: str,
    attempt: int,
    scope: str,
    page_id: str,
) -> str:
    """The embedding of one page by one attempt. One activity can sync several pages and scopes."""
    return f"{tenant}:usage:{workflow_id}:{run_id}:{activity_id}:{attempt}:{scope}:{page_id}"


# Audience watch. One workflow per Slack event, and keys that make each effect of a pause
# happen once: the audit event, and the notice to each person.


def audience_event_workflow_id(tenant: str, event_id: str) -> str:
    """The workflow that handles one Slack audience event: a repeat of the event is rejected."""
    return f"{tenant}:audience-event:{event_id}"


def audit_audience_pause_key(tenant: str, agent_id: str, channel: str, paused_at: str) -> str:
    """The audit event of one pause, named by when it began."""
    return f"{tenant}:audit:audience-pause:{agent_id}:{channel}:{paused_at}"


def audience_pause_notice_key(
    tenant: str, agent_id: str, channel: str, paused_at: str, recipient: str
) -> str:
    """The idempotency key of the direct message that tells one person about one pause."""
    return f"{tenant}:audience-pause-notice:{agent_id}:{channel}:{paused_at}:{recipient}"


def scope_gone_notice_key(tenant: str, scope: str, recipient: str, first_seen: str) -> str:
    """The idempotency key of the direct message that tells one person a scope's root page is gone."""
    return f"{tenant}:scope-gone-notice:{scope}:{first_seen}:{recipient}"


# Agent health. One check that flips an agent's status is one transition, named by when it
# ran: its audit event and the notice to each person happen once, however often the check runs.


def audit_agent_health_key(tenant: str, agent_id: str, checked_at: str) -> str:
    """The audit event of one health transition, named by the check that made it."""
    return f"{tenant}:audit:agent-health:{agent_id}:{checked_at}"


def agent_health_notice_key(tenant: str, agent_id: str, checked_at: str, recipient: str) -> str:
    """The idempotency key of the direct message that tells one person about one transition."""
    return f"{tenant}:agent-health-notice:{agent_id}:{checked_at}:{recipient}"


# Connector health. One check that flips a connector's status is one transition, named by
# when it ran: its audit event and the notice to each admin happen once, however often the
# check runs.


def audit_connector_health_key(tenant: str, connector: str, status: str, broke_at: str) -> str:
    """The audit event of one connector-health transition. ``broke_at`` is when the break
    began (the row's ``since``), so two checks that race to the same transition name it
    alike."""
    return f"{tenant}:audit:connector-health:{connector}:{status}:{broke_at}"


def audit_tool_paused_key(tenant: str, action: str, since: str) -> str:
    """The audit event of one pause of a tool of a tenant's own system."""
    return f"{tenant}:audit:tool-paused:{action}:{since}"


def connector_health_notice_key(
    tenant: str, connector: str, status: str, broke_at: str, recipient: str
) -> str:
    """The idempotency key of the direct message that tells one admin about one transition."""
    return f"{tenant}:connector-health-notice:{connector}:{status}:{broke_at}:{recipient}"


def edit_event_id(unique: str) -> str:
    """The ``inbound_events`` row that holds one saved Edit form (not a Slack event)."""
    return f"edit:{unique}"


def decline_event_id(unique: str) -> str:
    """The ``inbound_events`` row that holds why an approver declined (not a Slack event)."""
    return f"decline:{unique}"


# The second person's approval. Each key names one offer to them by its nonce.


def approvers_asked_key(task: str, nonce: str) -> str:
    """The record of who is asked, so a retry asks the same people."""
    return f"{task}:approvers:{nonce}"


def approver_card_key(task: str, nonce: str, user_id: str) -> str:
    return f"{task}:approver-card:{nonce}:{user_id}"


def approver_reminder_key(task: str, nonce: str, user_id: str) -> str:
    return f"{task}:approver-reminder:{nonce}:{user_id}"


def approver_wait_key(task: str, nonce: str) -> str:
    """The thread line that says whom the request waits for."""
    return f"{task}:approver-wait:{nonce}"


# Slack posts. Slack has no idempotency key, so a post carries an opaque marker in its message
# metadata, and a retry that may have posted already looks the marker up before posting again.


def slack_post_marker(tenant: str, idem_key: str) -> str:
    """The opaque marker one Slack post carries: a hash of the tenant and the post's key, never content."""
    return hashlib.sha256(f"{tenant}:{idem_key}".encode()).hexdigest()[:32]


def alert_post_marker(tenant: str, kind: str, key: str, opened_at: datetime, step: str) -> str:
    """The marker of one post about an alert. ``opened_at`` names the message in the channel,
    ``step`` what is said there (the alert, "over", "back again") and since when."""
    return slack_post_marker(tenant, f"alert:{kind}:{key}:{opened_at.isoformat()}:{step}")


def slack_post_write_key(idem_key: str) -> str:
    """The ``external_writes`` key that makes one Slack post happen once."""
    return f"{idem_key}:slack-post"


def slack_final_post_key(placeholder_ts: str) -> str:
    """The idempotency key of a final text posted as a new message because a dropped progress
    edit may still land on the placeholder. One placeholder is finalized once per turn, so its
    ts names that one post; the tenant scopes it in the idempotency store."""
    return f"{placeholder_ts}:final"


# Request lists. Notion has no idempotency key either, so a list the app creates carries an
# opaque marker in its description, and a retry looks under the page before creating again.


def request_list_key(tenant: str, agent_id: str, page_id: str, title: str) -> str:
    """The ``external_writes`` key that makes one request list happen once: the same title
    under the same page for the same agent is the same list, whichever click asks."""
    name = hashlib.sha256(" ".join(title.split()).casefold().encode()).hexdigest()[:16]
    return f"{tenant}:request-list:{agent_id}:{page_id}:{name}"


def request_list_marker(tenant: str, write_key: str) -> str:
    """The opaque marker in the description of the list ``write_key`` creates."""
    return hashlib.sha256(f"{tenant}:{write_key}".encode()).hexdigest()[:32]


def calendar_event_id(tenant: str, task: str) -> str:
    """The ID Google Calendar creates a task's event under, so a second create of the same task
    is refused. Google takes the digits and the letters a to v."""
    return hashlib.sha256(f"{tenant}:{task}:event".encode()).hexdigest()


def calendar_task_key(tenant: str, task: str) -> str:
    """The opaque key a task leaves on the event it created or moved."""
    return hashlib.sha256(f"{tenant}:{task}:event-key".encode()).hexdigest()


def list_columns_key(tenant: str, database_id: str) -> str:
    """The ``external_writes`` key that lets one request at a time add columns to a list."""
    return f"{tenant}:list-columns:{database_id}"


def request_list_nonce(database_id: str) -> str:
    """Names the creation of one list, so its audit event is kept once."""
    return f"request-list:{database_id}"


def list_use_nonce(request_id: str, database_id: str) -> str:
    """Names one list among the things a single request added to a draft."""
    return f"{request_id}:{database_id}"


def list_columns_nonce(database_id: str, columns: list[str]) -> str:
    """Names the adding of these columns to a list, so its audit event is kept once."""
    digest = hashlib.sha256("\n".join(sorted(columns)).encode()).hexdigest()[:16]
    return f"list-columns:{database_id}:{digest}"


# Setup by conversation. A turn's workflow ID names the conversation it belongs to by when it
# began (``started``), so a conversation made again after retention deleted the first never
# meets an ID Temporal still remembers.


def setup_agent_id(tenant: str, member: str, request_id: str) -> str:
    """The agent a person's first message creates: the same request always names the same one."""
    digest = hashlib.sha256(f"{tenant}:{member}:{request_id}".encode()).hexdigest()
    return f"agent-{digest[:16]}"


def assistant_connection_id(tenant: str, uuid: str) -> str:
    """One person's own assistant, connected to the console."""
    return f"{tenant}:assistant:{uuid}"


def assistant_agent_request(connection_id: str, number: int, name: str) -> str:
    """Names the ``number``th agent a connected assistant starts under this name, so asking
    twice makes one."""
    return f"{connection_id}:{number}:{name}"


def setup_turn_workflow_id(
    tenant: str, agent_id: str, member: str, thread: str, started: int, turn_no: int
) -> str:
    """The one workflow of one turn."""
    return f"{tenant}:setup:{agent_id}:{member}:{thread}:{started}:{turn_no}"


def setup_request_key(request_id: str, text: str) -> str:
    """The message one POST stored. The page may send other words with the same request, when
    the answer to the first was lost and the person changed them: that is another message."""
    return f"request:{hashlib.sha256(f'{request_id}\n{text}'.encode()).hexdigest()}"


def setup_card_key(turn_no: int) -> str:
    """What began a turn that answers a card, not a message."""
    return f"turn:{turn_no}:card"


def setup_member_lock(tenant: str, member: str) -> str:
    """The lock what begins a turn of this person holds, so two never run at once."""
    return f"{tenant}:setup-member:{member}"


def setup_step_key(turn_no: int, step: int) -> str:
    """The reply of one model step of one turn."""
    return f"turn:{turn_no}:step:{step}"


def setup_call_key(turn_no: int, call_id: str) -> str:
    """The result of one tool call of one turn."""
    return f"turn:{turn_no}:call:{call_id}"


def setup_change_nonce(workflow_id: str, call_id: str) -> str:
    """Names the draft change one tool call made, so its audit event is kept once."""
    return f"{workflow_id}:{call_id}"


def trigger_id(tenant: str, agent_id: str, version: int, base_sha256: str, position: int) -> str:
    """A trigger added to the definition with this hash, at this place in its list. The same
    save sent twice names the same one."""
    made_in = f"{tenant}:{agent_id}:{version}:{base_sha256}:{position}"
    return f"tr-{hashlib.sha256(made_in.encode()).hexdigest()[:8]}"


def trigger_event_key(schedule_sha256: str, day: date) -> str:
    """What a scheduled run is for: one schedule, one local date."""
    return f"{schedule_sha256}:{day.isoformat()}"


def trigger_workflow_id(tenant: str, agent_id: str, trigger: str) -> str:
    """The workflow a trigger's schedule starts. Temporal adds the time to it."""
    return f"{tenant}:trigger:{agent_id}:{trigger}"


def trigger_run_key(workflow_id: str, run_id: str) -> str:
    """One run of a trigger. It names the run's conversation too, so that everything recorded
    about the run leads back to it."""
    return f"{workflow_id}:{run_id}"


def trigger_schedules_prefix(tenant: str) -> str:
    return f"{tenant}:trigger-schedule:"


def trigger_schedule_id(tenant: str, agent_id: str, trigger: str, schedule_sha256: str) -> str:
    """The Temporal schedule of one trigger at one time. A trigger that is moved gets another
    one, so a schedule that exists is right as it is."""
    return f"{trigger_schedules_prefix(tenant)}{agent_id}:{trigger}:{schedule_sha256[:12]}"


def trigger_schedule_tenant(schedule_id: str) -> str | None:
    """The tenant of a trigger's schedule; None for any other schedule."""
    tenant = schedule_id.partition(":")[0]
    return tenant if schedule_id.startswith(trigger_schedules_prefix(tenant)) else None


def trigger_answer_key(run_key: str) -> str:
    """The one message a run posts."""
    return f"{run_key}:answer"


def trigger_notice_key(tenant: str, trigger: str, what: str, since: str, person: str) -> str:
    """One message to one person about a trigger. ``since`` is when it was paused, or the month
    whose limit is reached."""
    return f"{tenant}:trigger-notice:{trigger}:{what}:{since}:{person}"


def trigger_store_lock(tenant: str) -> str:
    """Serialises what decides whether a tenant's trigger may run."""
    return f"{tenant}:triggers"
