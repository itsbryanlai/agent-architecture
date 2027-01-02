"""Google Forms in the console: giving an agent a form, and what a reviewer is told of it."""

import pytest

from agentos import ids
from agentos.config import ConfigError
from agentos.connectors.google_forms import GoogleForm
from agentos.connectors.google_iam import GoogleError
from agentos.control import Forbidden
from tests.conftest import TENANT
from tests.helpers.agents import helper_block
from tests.helpers.console_harness import (
    ADMIN2,
    OTHER,
    OWNER,
    ROOT,
    changes_in,
    csrf_in,
    post,
    using,
    words_in,
)
from tests.helpers.google_console import build

ADDRESS = f"{ids.drive_account_id(TENANT)}@test-project.iam.gserviceaccount.com"
VERSION = f"/ui/{TENANT}/agents/it-helper/versions/1"
FORM = "form-survey-0001"
LINK = f"https://docs.google.com/forms/d/{FORM}/edit#responses"
READ = "read_form_responses"
WARNING = "Can read every answer to this form. Answers can hold personal data."


async def with_draft(connected=True, **grants):
    h = await build(signin=False)
    if connected:
        await h.plane.connect_drive(TENANT, ROOT)
    h.google.add_form(GoogleForm(FORM, "Team survey"))
    definition = helper_block() | {"actions": ["search_items"]}
    definition["grants"] |= grants
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition)
    return h


async def draft_of(h):
    return (await h.agents.get_version(TENANT, "it-helper", 1)).agent()


async def test_a_creator_pastes_a_form_and_takes_it_out_again():
    """Fails if a pasted link does not give the draft that form under its real title with the
    ticked read, the page does not say what that means, or a removed form stays."""
    h = await with_draft()
    async with using(await h.signed_in(OWNER)) as client:
        page = (await client.get(VERSION)).text
        assert ADDRESS in page
        added = await post(client, f"{VERSION}/form/add", csrf_in(page), form=LINK, action=[READ])
        assert added.status_code == 303
        page = (await client.get(added.headers["location"])).text
        assert "Form added." in page and "Team survey" in page
        assert WARNING in words_in(page)
        agent = await draft_of(h)
        assert [(g.id, g.name) for g in agent.grants.forms] == [(FORM, "Team survey")]
        assert agent.actions == {"search_items", READ}
        gone = await post(client, f"{VERSION}/form/remove", csrf_in(page), grant_id=FORM)
    assert gone.status_code == 303
    assert (await draft_of(h)).grants.forms == []


@pytest.mark.parametrize(
    ("pasted", "said"),
    [
        (
            "https://docs.google.com/forms/d/e/1FAIpQLSd_answers/viewform",
            "Open the form for editing and copy that address.",
        ),
        ("https://forms.gle/abcdef123456", "Open the form for editing and copy that address."),
        ("our survey", "not a Google Form's link"),
        ("https://docs.google.com/document/d/drive-doc-0001/edit", "not a Google Form's link"),
        ("https://docs.google.com/forms/d/form-boss-0001/edit", f"share it with {ADDRESS}"),
    ],
    ids=["link to answer", "short link to answer", "not a link", "a Doc", "not shared"],
)
async def test_a_form_that_can_not_be_added_says_what_to_do_and_keeps_the_text(pasted, said):
    """Fails if a form Google does not show is granted, the link people answer with reads as
    another form's ID, or the page does not say what to do."""
    h = await with_draft()
    async with using(await h.signed_in(OWNER)) as client:
        page = (await client.get(VERSION)).text
        refused = await post(client, f"{VERSION}/form/add", csrf_in(page), form=pasted)
    assert refused.status_code == 422
    assert said in words_in(refused.text) and f'value="{pasted}"' in refused.text
    assert (await draft_of(h)).grants.forms == []


async def test_a_creator_who_does_not_own_the_agent_gives_it_no_form():
    """Fails if somebody without the right to edit the agent can add or remove a form."""
    h = await with_draft()
    with pytest.raises(Forbidden):
        await h.plane.add_form(TENANT, OTHER, "it-helper", 1, LINK)
    assert h.google.form_calls == []
    await h.plane.add_form(TENANT, OWNER, "it-helper", 1, LINK)
    with pytest.raises(Forbidden):
        await h.plane.remove_form_grant(TENANT, OTHER, "it-helper", 1, FORM)
    assert len((await draft_of(h)).grants.forms) == 1


async def test_the_reviewer_sees_the_forms_real_title_and_what_it_opens():
    """Fails if a definition written by hand reaches review under a name its author made up, or
    the comparison does not say that every answer can be read and mark it as more access."""
    h = await with_draft(forms=[{"id": FORM, "name": "Lunch menu"}])
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    async with using(await h.signed_in(ADMIN2)) as client:
        page = (await client.get(VERSION)).text
    changes = [c for c in changes_in(page) if "Google Form" in c[1]]
    assert changes == [("added", f"Google Form 'Team survey'. {WARNING}", True)]


@pytest.mark.parametrize("case", ["not shared", "not connected", "Google is down"])
async def test_a_draft_with_a_form_nobody_can_read_is_not_submitted(case):
    """Fails if an admin is asked to approve a form that Google did not confirm."""
    h = await with_draft(
        connected=case != "not connected", forms=[{"id": FORM, "name": "Team survey"}]
    )
    if case == "not shared":
        h.google.forms.clear()
    if case == "Google is down":
        h.google.form_errors[FORM] = GoogleError("unavailable", status=503)
    with pytest.raises(ConfigError):
        await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    assert (await h.agents.get_version(TENANT, "it-helper", 1)).status == "draft"
