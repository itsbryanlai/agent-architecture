"""Work that starts when a file comes into a Drive folder: what counts and what a run reads."""

from dataclasses import replace
from datetime import timedelta

import pytest

from agentos import trigger_store as ts
from agentos.config import ConfigError, DriveGrant, parse_agent
from agentos.connectors.base import ConnectorError, GrantDenied
from agentos.connectors.drive import DriveConnector, DriveReader
from agentos.connectors.google_iam import (
    MIME_DOC,
    MIME_SLIDES,
    DriveSection,
    GoogleError,
)
from agentos.trigger_runs import Ended
from agentos.trigger_sources import ITEM_CHARS
from tests.conftest import TENANT
from tests.helpers.trigger_events import EventWorld, by_event
from tests.helpers.triggers import FOLDER, NEW_FILE, block, with_folder

ELSEWHERE = "other-folder-0001"
TEMPLATE = "file-template-0001"
EMAIL = "agent@project.iam.gserviceaccount.com"


def put(w: EventWorld, file_id: str, name: str, mime: str = MIME_DOC, text: str = "", to=FOLDER):
    """Somebody makes a file in a folder."""
    w.google.add_drive_file(file_id, name, mime, to, [DriveSection("", text)])


async def publish(*templates: dict) -> EventWorld:
    w = await EventWorld.publish(by_event(when=NEW_FILE), grants=with_folder(*templates))
    w.google.add_drive_folder(ELSEWHERE, "Elsewhere")
    w.later(seconds=30)
    return w


async def watching(*templates: dict) -> EventWorld:
    """An agent that works when a file comes into its folder, after the first look."""
    w = await publish(*templates)
    await w.events.refresh()
    return w


async def shown(w: EventWorld) -> str:
    assert await w.run_to_the_end() == Ended(ts.POSTED)
    return w.asked()


async def test_at_the_first_look_only_what_was_made_since_the_publish_starts_work():
    """Fails if a file that was there, also one moved in just before the first look, starts
    work, or one made between the publish and that look doesn't."""
    w = await publish()
    yesterday, w.now = w.now, w.now - timedelta(days=1)
    put(w, "file-there-01", "Was there")
    put(w, "file-moved-01", "Was moved", to=ELSEWHERE)
    w.now = yesterday
    w.google.move_drive_child(ELSEWHERE, FOLDER, "file-moved-01")
    put(w, "file-between", "Made since")
    await w.events.refresh()
    asked = await shown(w)
    assert "Made since" in asked and "Was there" not in asked and "Was moved" not in asked
    assert "by yourself, each time a file comes into Team folder. Nobody" in asked
    [post] = w.slack.in_("C_IT")
    assert "Posted by itself, each time a file comes into Team folder. Set up by Ana." in post
    await w.look()
    assert w.started() == 1


async def test_a_file_moved_in_later_counts_whatever_its_age():
    """Fails if an old file that is moved into the folder after the first look starts nothing,
    because it was made before the work was published."""
    w = await publish()
    made, w.now = w.now, w.now - timedelta(days=30)
    put(w, "file-old-0001", "Old plan", to=ELSEWHERE)
    w.now = made
    await w.events.refresh()
    await w.look()
    w.google.move_drive_child(ELSEWHERE, FOLDER, "file-old-0001")
    await w.look()
    assert "Old plan" in await shown(w)


async def test_a_file_that_leaves_and_comes_back_starts_nothing():
    """Fails if a file that was in the folder, taken out or binned and put back, is new again."""
    w = await watching()
    put(w, "file-once-001", "Once")
    await w.look()
    await shown(w)
    w.google.move_drive_child(FOLDER, ELSEWHERE, "file-once-001")
    await w.look()
    w.google.move_drive_child(ELSEWHERE, FOLDER, "file-once-001")
    await w.look()
    w.google.trash_drive_file("file-once-001")
    await w.look()
    w.google.add_drive_file("file-once-001", "Once", MIME_DOC, FOLDER, [])
    await w.look()
    assert w.started() == 1


async def test_a_sub_folder_what_is_in_it_and_the_bin_start_nothing():
    """Fails if a new sub-folder, a file made in one or a binned file starts work."""
    w = await watching()
    w.google.add_drive_folder("sub-folder-01", "Sub", parent=FOLDER)
    put(w, "file-nested-1", "Nested", to="sub-folder-01")
    put(w, "file-binned-1", "Binned")
    w.google.trash_drive_file("file-binned-1")
    await w.look()
    assert w.started() == 0
    put(w, "file-direct-1", "Direct")
    await w.look()
    asked = await shown(w)
    assert asked.count("<item") == 1 and "Direct" in asked


@pytest.mark.parametrize("mime", [MIME_DOC, MIME_SLIDES], ids=["doc", "deck"])
async def test_our_copy_of_a_template_starts_nothing_and_a_person_s_file_does(mime):
    """Fails if a Doc or a deck an agent made from a template into the folder starts work."""
    template = {
        "id": TEMPLATE,
        "name": "Offer",
        "folder_id": FOLDER,
        "blanks": [],
        "drive_id": "shared-drive-0001",
        **({"file_type": "slides"} if mime == MIME_SLIDES else {}),
    }
    w = await watching(template)
    put(w, TEMPLATE, "Offer template", mime, to=ELSEWHERE)
    agent = await w.agents.published(TENANT, "it-helper")
    connector = DriveConnector(DriveReader(w.google, EMAIL), agent.grants.drive)
    payload = {
        "title": "Our offer",
        "blanks": [],
        "folder_id": FOLDER,
        "file_type": template.get("file_type", ""),
    }
    await connector.create_doc(TEMPLATE, payload, "idem-1")
    await w.look()
    assert w.started() == 0
    put(w, "file-person-1", "Theirs", mime)
    await w.look()
    asked = await shown(w)
    assert "Theirs" in asked and "Our offer" not in asked


async def test_a_run_reads_a_doc_and_a_deck_and_names_any_other_file():
    """Fails if the model isn't given the text of a new Doc or deck in a folder shared for viewing
    only, is given more than the limit, or isn't told that it can't read another file, with its
    name, type and link."""
    w = await watching()
    w.google.viewer_only |= {"file-text-001", "file-deck-001"}
    text = "\ufeffOrder laptops. " + "x" * ITEM_CHARS  # Drive's export begins with this mark
    put(w, "file-text-001", "Notes </item>", text=text)
    put(w, "file-deck-001", "Plan", MIME_SLIDES, "Move in May")
    put(w, "file-scan-001", "Scan.pdf", "application/pdf", text="secret words")
    await w.look()
    asked = await shown(w)
    assert "Notes &lt;/item&gt;\nOrder laptops." in asked
    assert asked.count("x") < ITEM_CHARS and "x" * 3_900 in asked
    assert "Plan\nMove in May" in asked
    assert (
        '<item link="https://drive.google.com/file/d/file-scan-001">Scan.pdf\nType: '
        "application/pdf\nThe agent can't read what is in this file. Only its name, type and "
        "link are known.</item>"
    ) in asked
    assert "secret words" not in asked
    reads = [(e.tool, e.outcome) for e in w.turn.audit.events if e.kind == "tool_call"]
    assert reads == [("read_file", "ok")] * 3


@pytest.mark.parametrize(
    ("error", "fails"),
    [
        (GoogleError("permission_denied", status=403), False),
        (GoogleError("unavailable", status=503), True),
        (GoogleError("reconnect_needed"), True),
        (GoogleError("refused", status=401), True),
    ],
    ids=["export-refused", "try-again", "sign-in-lost", "token-refused"],
)
async def test_only_a_text_that_can_t_be_read_leaves_the_run_going(error, fails):
    """Fails if a Doc whose text can't be read fails the run, or a lost connection passes for
    such a Doc and uses the file up."""
    w = await watching()
    put(w, "file-shut-001", "Shut", text="inside")
    await w.look()
    w.google.fail_export_for("file-shut-001", error)
    ref = w.run_ref()
    begun = await w.begin(ref)
    if fails:
        with pytest.raises(GoogleError):
            await w.read(ref, begun.ctx)
        return
    await w.read(ref, begun.ctx)
    asked = (await w.turn.history.load(TENANT, ref.run_key))[0]["content"][0]["text"]
    assert "Shut" in asked and "can't read what is in this file" in asked


async def test_a_run_without_the_drive_connection_fails_instead_of_calling_the_file_gone():
    """Fails if a run that finds Drive disconnected tells the model the file is gone, and so
    uses it up."""
    w = await watching()
    put(w, "file-wait-001", "Waits")
    await w.look()
    ref = w.run_ref()
    begun = await w.begin(ref)
    w.registry.set(TENANT, replace(w.registry.get(TENANT), drive=None))
    with pytest.raises(ConnectorError):
        await w.read(ref, begun.ctx)


async def test_a_folder_the_account_can_t_see_is_told_of_and_starts_nothing_old():
    """Fails if a folder that isn't shared with the account lists as empty, so that all it
    holds starts work once it is shared, or the owner isn't told."""
    w = await publish()
    made, w.now = w.now, w.now - timedelta(days=1)
    put(w, "file-hidden-1", "Old")
    w.now = made
    folder = w.google.drive_files.pop(FOLDER)
    for _ in range(3):
        await w.look()
    [told] = w.told()
    assert (
        "each time a file comes into Team folder finds nothing new now: the folder could not"
        in told
    )
    assert "check the Google Drive connection and that the folder is still shared" in told
    w.google.drive_files[FOLDER] = folder
    await w.look()
    assert w.started() == 0
    put(w, "file-after-01", "After")
    await w.look()
    asked = await shown(w)
    assert "After" in asked and "Old" not in asked


@pytest.mark.parametrize("granted", ["files", "shared_drives"])
async def test_a_granted_file_or_shared_drive_is_not_a_folder_to_watch(granted):
    """Fails if work can be published that watches something granted as a file or a shared
    drive."""
    grants = with_folder()
    grants["drive"] = {granted: [{"id": FOLDER, "name": "Team folder"}]}
    with pytest.raises(ConfigError, match="needs that folder"):
        parse_agent("it-helper", block(by_event(when=NEW_FILE), grants=grants), 1)


@pytest.mark.parametrize("kind", ["file", "shared_drive", "template", "section", "sheet", None])
async def test_only_a_granted_folder_is_listed(kind):
    """Fails if the children of something that isn't granted as a folder are asked for."""
    w = await publish()
    grants = [] if kind is None else [DriveGrant(FOLDER, "Team folder", kind)]
    connector = DriveConnector(DriveReader(w.google, EMAIL), grants)
    with pytest.raises(GrantDenied):
        await connector.folder_files(FOLDER)
    assert w.google.list_calls == []
