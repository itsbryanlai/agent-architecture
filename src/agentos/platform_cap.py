"""Read or change the platform's monthly spending limit on one workspace.

A workspace that came in through open installs has such a limit (``tenants.platform_cap_usd``),
and no console page or API route changes it: the database refuses the app role. Run this as
the database owner::

    export AGENTOS_OWNER_DATABASE_URL=postgresql://<owner>:<password>@localhost:55432/agentos
    uv run python -m agentos.platform_cap --tenant t-t0123abcdef show
    uv run python -m agentos.platform_cap --tenant t-t0123abcdef set 50

The change and its ``budget_set`` audit event (``platform_cap`` in ``tool``) commit in one
transaction, as ``operator:<login of the OS account>``. Every worker follows within a minute,
with no restart. Setting the limit already in force changes nothing and records nothing. The
name of the URL variable is all that is ever printed about the connection.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys

from psycopg.errors import InsufficientPrivilege
from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.audit import AuditStore, PostgresAuditStore
from agentos.budgets import InvalidBudget, parse_amount
from agentos.config import load_settings
from agentos.models import AuditEvent
from agentos.switches import add_request_id_argument, command_request_id, operator_identity
from agentos.tenant_store import PostgresTenantStore, TenantStore
from agentos.unit_of_work import PostgresUnitOfWork, UnitOfWork

OWNER_URL_VAR = "AGENTOS_OWNER_DATABASE_URL"


async def execute(
    args: argparse.Namespace, tenants: TenantStore, audit: AuditStore, uow: UnitOfWork
) -> int:
    """Run one parsed command against the given stores."""
    try:
        cap = parse_amount(args.amount) if args.command == "set" else None
    except InvalidBudget as err:
        print(f"refused: {err}")
        return 2
    try:
        async with uow.begin(args.tenant) as conn:
            row = await tenants.load(args.tenant, conn=conn)
            if row is None:
                print(f"refused: tenant '{args.tenant}' does not exist")
                return 1
            if cap is None or cap == row.platform_cap:
                now = "none" if row.platform_cap is None else f"${row.platform_cap} a month"
                print(f"platform limit of {args.tenant}: {now}")
                return 0
            identity = operator_identity()
            await tenants.set_platform_cap(args.tenant, cap, conn=conn)
            await audit.record(
                AuditEvent(
                    tenant_id=args.tenant,
                    event_key=ids.audit_control_key(
                        args.tenant, "budget_set", command_request_id(args.request_id)
                    ),
                    kind="budget_set",
                    agent_id=None,
                    agent_version=None,
                    requester_user_id=identity,
                    identity=identity,
                    tool="platform_cap",
                    target=format(cap, "f"),
                ),
                conn=conn,
            )
    except InsufficientPrivilege:
        print(f"refused: {OWNER_URL_VAR} must be the owner role's database URL")
        return 1
    print(f"platform limit of {args.tenant}: ${cap} a month")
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
            args, PostgresTenantStore(pool), PostgresAuditStore(pool), PostgresUnitOfWork(pool)
        )
    finally:
        await pool.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read or change the platform's monthly spending limit on one workspace."
    )
    parser.add_argument("--tenant", required=True, help="the tenant ID, t-<Slack team ID>")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("show", help="print the limit")
    change = commands.add_parser("set", help="set the limit")
    change.add_argument("amount", help="US dollars a month, at most two decimals")
    add_request_id_argument(change)
    return parser


def main() -> None:
    sys.exit(asyncio.run(run(build_parser().parse_args())))


if __name__ == "__main__":
    main()
