"""Everything an assistant may do to set an agent up, and nothing else.

A thin class over ``ControlPlane`` for one signed-in person. The console's pages call it, and
an assistant that helps with setup will be given these methods and no others. The tenant and
the person come from the session that builds it, never from an argument. Every role check is
``ControlPlane``'s. Nothing here publishes a version, opens an agent to more people, changes a
role, or deletes anything of the customer's.

Arguments and results are plain data: IDs, names and small dataclasses. What a person chooses
(``choose_content``) must come from a listing made for them, matched by the caller: their own
Notion listing, or what the workspace's Drive address can see.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal

from agentos.agent_store import AgentVersionRecord
from agentos.connectors.base import UnknownConnector
from agentos.connectors.google_iam import DriveItem
from agentos.control import ControlPlane, Within
from agentos.grant_picks import PickedObject
from agentos.request_lists import Answers, ListPlan
from agentos.test_sets import TestRun

System = Literal["notion", "drive", "calendar", "form"]


class SetupTools:
    def __init__(self, plane: ControlPlane, tenant_id: str, user_id: str):
        self._plane = plane
        self._tenant = tenant_id
        self._user = user_id

    # --- content -------------------------------------------------------------

    async def choose_content(
        self,
        agent_id: str,
        version: int,
        items: Sequence[PickedObject] | Sequence[DriveItem],
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        """Let the draft use what the person chose, all from one system. A chosen Notion
        database is then set up with ``use_request_list``."""
        notion = [item for item in items if isinstance(item, PickedObject)]
        drive = [item for item in items if isinstance(item, DriveItem)]
        if notion and drive:
            raise ValueError("choose from one system at a time")
        call = self._plane.add_drive_grants if drive else self._plane.choose_notion
        return await call(self._tenant, self._user, agent_id, version, drive or notion, request_id)

    async def remove_content(
        self,
        agent_id: str,
        version: int,
        system: System,
        item_id: str,
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        """Take one chosen thing out of the draft. Nothing changes in that system."""
        plane = self._plane
        removers = {
            "notion": plane.remove_notion_grant,
            "drive": plane.remove_drive_grant,
            "calendar": plane.remove_calendar_grant,
            "form": plane.remove_form_grant,
        }
        if system not in removers:
            raise UnknownConnector(f"nothing to remove content of '{system}' with")
        call = removers[system]
        return await call(self._tenant, self._user, agent_id, version, item_id, request_id)

    # --- request lists -------------------------------------------------------

    async def read_request_list(
        self, agent_id: str, version: int, database: str, answers: Answers | None = None
    ) -> ListPlan:
        """How the agent would use a chosen list: what is clear, missing or has to be asked."""
        return await self._plane.plan_request_list(
            self._tenant, self._user, agent_id, version, database, answers
        )

    async def use_request_list(
        self,
        agent_id: str,
        version: int,
        database: str,
        answers: Answers | None = None,
        request_id: str | None = None,
        actions: Sequence[str] = (),
        *,
        within: Within | None = None,
        base_sha256: str | None = None,
    ) -> ListPlan:
        """Let the draft use a chosen list, with ``actions`` added to those it has. When
        something is missing or has to be asked, the plan says so and nothing is written.
        ``base_sha256`` is the draft the change was made from; ``within`` may stop it."""
        return await self._plane.use_request_list(
            self._tenant,
            self._user,
            agent_id,
            version,
            database,
            answers,
            request_id,
            actions,
            within=within,
            base_sha256=base_sha256,
        )

    async def add_missing_columns(
        self,
        agent_id: str,
        version: int,
        database: str,
        columns: list[str],
        answers: Answers | None = None,
    ) -> Answers:
        """Add to the list the missing columns the person said yes to, by name. Returns the
        answers to use the list with."""
        return await self._plane.add_list_columns(
            self._tenant, self._user, agent_id, version, database, columns, answers
        )

    async def choose_parent_page(
        self, agent_id: str, version: int, page: PickedObject, request_id: str | None = None
    ) -> None:
        """Remember the page a new request list goes under. The agent is not given the page
        to read."""
        await self._plane.record_grant_picks(
            self._tenant, self._user, agent_id, version, [page], request_id
        )

    async def create_request_list(
        self,
        agent_id: str,
        version: int,
        page: str,
        title: str,
        request_id: str | None = None,
        actions: Sequence[str] = (),
    ) -> ListPlan:
        """Make a new request list under a page the person chose, and use it, with
        ``actions`` added to those the draft has."""
        return await self._plane.create_request_list(
            self._tenant, self._user, agent_id, version, page, title, request_id, actions
        )

    # --- trying it and handing it over ---------------------------------------

    async def test_question(
        self, agent_id: str, version: int, request_id: str | None = None
    ) -> TestRun:
        """Run the draft's test questions."""
        return await self._plane.run_tests(self._tenant, self._user, agent_id, version, request_id)

    async def reading_progress(self, agent_id: str, version: int) -> list[tuple[str, str]]:
        """How far each chosen page, folder or file has been read, in words."""
        return await self._plane.read_progress(self._tenant, self._user, agent_id, version)

    async def request_turn_on(
        self, agent_id: str, version: int, base_sha256: str, request_id: str | None = None
    ) -> AgentVersionRecord:
        """Ask an admin to approve the draft the person was shown (``base_sha256``)."""
        return await self._plane.submit_version(
            self._tenant, self._user, agent_id, version, request_id, base_sha256=base_sha256
        )
