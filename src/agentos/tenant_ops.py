"""The operator's command for one workspace: the platform's limits on it, and stopping it.

A workspace that came in through open installs has two limits its own admins cannot change: the
dollars it may spend in a month (``tenants.platform_cap_usd``) and the pieces of content it may
have stored (``tenants.platform_max_chunks``; a page or file takes one piece, and each of its
chunks one more). No console page or API route changes them: the database refuses the app role,
and this command refuses it for ``disable`` and ``enable`` too. A disabled workspace is served by no process; its data stays.
Run this as the database owner::

    export AGENTOS_OWNER_DATABASE_URL=postgresql://<owner>:<password>@localhost:55432/agentos
    uv run python -m agentos.tenant_ops --tenant t-t0123abcdef show
    uv run python -m agentos.tenant_ops --tenant t-t0123abcdef cap 50
    uv run python -m agentos.tenant_ops --tenant t-t0123abcdef chunks 40000
    uv run python -m agentos.tenant_ops --tenant t-t0123abcdef disable
    uv run python -m agentos.tenant_ops --tenant t-t0123abcdef enable

A change and its audit event (``budget_set`` for a limit, ``tenant_settings`` for the other two)
commit in one transaction, as ``operator:<login of the OS account>``. Every process follows
within a minute, with no restart. Setting what is already so changes nothing and records
nothing. The name of the URL variable is all that is ever printed about the connection.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from dataclasses import replace

from psycopg.errors import InsufficientPrivilege
from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.audit import AuditStore, PostgresAuditStore
from agentos.budgets import InvalidBudget, parse_amount
from agentos.config import load_settings
from agentos.models import AuditEvent
from agentos.own_assistant_store import AssistantStore, PostgresAssistantStore
from agentos.switches import add_request_id_argument, command_request_id, operator_identity
from agentos.tenant_store import PostgresTenantStore, TenantRow
from agentos.unit_of_work import PostgresUnitOfWork, UnitOfWork

OWNER_URL_VAR = "AGENTOS_OWNER_DATABASE_URL"
MAX_CHUNKS = 2_147_483_647  # what the column holds


def _wanted(args: argparse.Namespace, row: TenantRow) -> tuple[TenantRow, str, str, str]:
    """The row as the command wants it, and the kind, tool and target of its audit event."""
    if args.command == "cap":
        cap = parse_amount(args.amount)
        return replace(row, platform_cap=cap), "budget_set", "platform_cap", format(cap, "f")
    if args.command == "chunks":
        changed = replace(row, max_chunks=args.number)
        return changed, "budget_set", "platform_max_chunks", str(args.number)
    if args.command in ("disable", "enable"):
        changed = replace(row, enabled=args.command == "enable")
        return changed, "tenant_settings", args.command, row.config.slack_team_id
    return row, "", "", ""


def _state(tenant_id: str, row: TenantRow) -> str:
    cap = "none" if row.platform_cap is None else f"${row.platform_cap} a month"
    if row.max_chunks is not None:
        chunks = f"{row.max_chunks} pieces"
    elif row.platform_cap is None:
        chunks = "none"
    else:
        chunks = "what it has now; set a number with `chunks`"
    served = "enabled" if row.enabled else "disabled"
    return f"{tenant_id}: {served}; spending limit: {cap}; content limit: {chunks}"


async def execute(
    args: argparse.Namespace,
    tenants: PostgresTenantStore,
    audit: AuditStore,
    uow: UnitOfWork,
    assistants: AssistantStore,
) -> int:
    """Run one parsed command against the given stores."""
    try:
        async with uow.begin(args.tenant) as conn:
            row = await tenants.load(args.tenant, conn=conn)
            if row is None:
                print(f"refused: tenant '{args.tenant}' does not exist")
                return 1
            changed, kind, tool, target = _wanted(args, row)
            if changed != row:
                if changed.enabled != row.enabled:
                    # The app role may write this column (an uninstall does), so ask here.
                    if not await tenants.is_owner(args.tenant, conn=conn):
                        raise InsufficientPrivilege
                    await tenants.set_enabled(args.tenant, changed.enabled, conn=conn)
                    if not changed.enabled:
                        # People's own AI assistants ask to be let in again afterwards.
                        await assistants.delete_tenant(args.tenant, conn=conn)
                else:
                    await tenants.set_platform_limits(
                        args.tenant, changed.platform_cap, changed.max_chunks, conn=conn
                    )
                identity = operator_identity()
                await audit.record(
                    AuditEvent(
                        tenant_id=args.tenant,
                        event_key=ids.audit_control_key(
                            args.tenant, kind, command_request_id(args.request_id)
                        ),
                        kind=kind,
                        agent_id=None,
                        agent_version=None,
                        requester_user_id=identity,
                        identity=identity,
                        tool=tool,
                        target=target,
                    ),
                    conn=conn,
                )
    except InvalidBudget as err:
        print(f"refused: {err}")
        return 2
    except InsufficientPrivilege:
        print(f"refused: {OWNER_URL_VAR} must be the owner role's database URL")
        return 1
    print(_state(args.tenant, changed))
    return 0


async def run(args: argparse.Namespace) -> int:
    url = os.environ.get(OWNER_URL_VAR)
    if not url:
        print(f"{OWNER_URL_VAR} is not set. Export the owner role's database URL in this shell.")
        return 2
    pool = AsyncConnectionPool(url, open=False, **load_settings().pool_args())
    await pool.open()
    try:
        return await execute(
            args,
            PostgresTenantStore(pool),
            PostgresAuditStore(pool),
            PostgresUnitOfWork(pool),
            PostgresAssistantStore(pool),
        )
    finally:
        await pool.close()


def _pieces(text: str) -> int:
    number = int(text) if text.isascii() and text.isdigit() else 0
    if not 0 < number <= MAX_CHUNKS:
        raise argparse.ArgumentTypeError(f"a whole number from 1 to {MAX_CHUNKS}; got {text!r}")
    return number


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read or change the platform's limits on one workspace, or stop serving it."
    )
    parser.add_argument("--tenant", required=True, help="the tenant ID, t-<Slack team ID>")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("show", help="print the limits and whether it is served")
    cap = commands.add_parser("cap", help="set what it may spend in a month")
    cap.add_argument("amount", help="US dollars a month, at most two decimals")
    chunks = commands.add_parser("chunks", help="set how much content it may have stored")
    chunks.add_argument("number", type=_pieces, help="pieces of content (pages plus their chunks)")
    disable = commands.add_parser("disable", help="stop serving it; its data stays")
    enable = commands.add_parser("enable", help="serve it again")
    for change in (cap, chunks, disable, enable):
        add_request_id_argument(change)
    return parser


def main() -> None:
    sys.exit(asyncio.run(run(build_parser().parse_args())))


if __name__ == "__main__":
    main()
