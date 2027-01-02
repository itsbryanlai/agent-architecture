"""Temporal workflows, and the activity options they share."""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from agentos.connectors.manifest import is_custom_action

# An uninstall ends a tenant's pending work cleanly: the task and conversation
# workflows stop with no Slack post (the token is deleted), behind this marker so
# histories recorded before it replay unchanged.
TENANT_DISABLED_PATCH = "tenant-disabled"


def is_tenant_disabled(err: ActivityError) -> bool:
    """True when the activity refused because the tenant's app was uninstalled.

    The runtime reports a disabled tenant as a non-retryable ``TenantDisabled``;
    a tenant not loaded yet stays retryable and never matches this.
    """
    cause = err.cause
    return isinstance(cause, ApplicationError) and cause.type == "TenantDisabled"


# Activity timeouts: every activity call passes one of these explicitly.
ACTIVITY_TIMEOUT = timedelta(seconds=30)
LLM_TIMEOUT = timedelta(seconds=90)
# How a reply that the model's token limit cut off ends, and what its tool calls get.
MAX_TOKENS_STOP = "max_tokens"
CUT_OFF = "Your reply was cut off. Try again with less."
# A read in a system the tenant connected itself: two rounds of waiting for a token, renewing
# it and reading the tools, then the one call, each part bounded.
CUSTOM_READ_TIMEOUT = timedelta(seconds=150)
# A change in such a system, sent once: the same look right before, the call, and storing what it
# answered. Its lease outlasts the attempt, and settling it waits for that lease.
CUSTOM_WRITE_TIMEOUT = timedelta(seconds=210)
CUSTOM_WRITE_LEASE_SECONDS = CUSTOM_WRITE_TIMEOUT.total_seconds() + 30
SETTLE_FOR = timedelta(hours=1)
SETTLE_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=5), maximum_interval=timedelta(minutes=1)
)
# A progress edit on the placeholder: short, and at most one retry. The workflow
# awaits it inside the step and drops a failure, so it never delays the reply much
# and never raises into the turn. No error is non-retryable here: even a lasting Slack
# refusal (SlackApiError) gets one more attempt and is then dropped. That is why
# ValueError is retried here although RETRY lists it as non-retryable bad input — for a
# best-effort edit it stands for a transient Slack fault, and dropping it after the
# second attempt cannot harm the turn.
PROGRESS_TIMEOUT = timedelta(seconds=5)
PROGRESS_RETRY = RetryPolicy(maximum_attempts=2, initial_interval=timedelta(seconds=1))
# An approved write to Notion: a few requests, each limited to REQUEST_TIMEOUT_MS. The
# activity heartbeats between them, so an attempt that stops making progress is cancelled
# after WRITE_HEARTBEAT_TIMEOUT instead of running on beside its retry. The lease in
# ``external_writes`` outlasts the activity timeout, so a live attempt always holds it.
WRITE_TIMEOUT = timedelta(seconds=60)
WRITE_HEARTBEAT_TIMEOUT = timedelta(seconds=25)
WRITE_LEASE_SECONDS = WRITE_TIMEOUT.total_seconds() + 30
# After retries run out the task looks for the item this many times, this far apart.
RECONCILE_TRIES = 4
RECONCILE_INTERVAL = timedelta(seconds=3)

# A watching task answers a poke from a webhook at most once per this long, so a burst of
# pokes adds a poll, not a history's worth of events.
POKE_GAP = timedelta(seconds=60)
# A watch starts a new run when its history reaches this many events, if Temporal has not
# suggested it sooner. Far below the server's limit, and about 150 polls.
WATCH_HISTORY_BOUND = 1000

# Reading, chunking, embedding and storing one page.
INDEX_TIMEOUT = timedelta(minutes=5)

# Errors a retry cannot fix (policy denials, unknown requester, bad input) fail
# at once; everything else is retried with backoff.
RETRY = RetryPolicy(
    maximum_attempts=5,
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    non_retryable_error_types=["GrantDenied", "UnknownRequester", "ValueError"],
)


def look_timeout(tool: str) -> timedelta:
    """How long an attempt at a read with ``tool``, or at a draft for it, may take. No history
    names a tool of a tenant's own system from before it could be used, so this needs no
    marker."""
    return CUSTOM_READ_TIMEOUT if is_custom_action(tool) else ACTIVITY_TIMEOUT
