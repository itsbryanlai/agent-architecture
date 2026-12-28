"""A definition with work the agent does by itself."""

from tests.conftest import DB_ID
from tests.helpers.agents import helper_block

MONDAY = {"days": ["mon"], "time": "09:00", "timezone": "Asia/Singapore"}

NEW_ITEM = {"kind": "notion_new", "source": DB_ID}
CHANGED_ITEM = {"kind": "notion_changed", "source": DB_ID}
FORM = "1FAIpQL-Survey_0001"  # Google's IDs tell a capital from a small letter
ANSWER = {"kind": "form_answer", "source": FORM}
FOLDER = "watched-folder-0001"
NEW_FILE = {"kind": "drive_file", "source": FOLDER}


def entry(**over) -> dict:
    """What somebody writes for a new one: no ID and no owner."""
    return {"schedule": dict(MONDAY), "ask": "Summarise open requests", "post_to": "C_IT"} | over


def by_event(**over) -> dict:
    """What somebody writes for work that starts when something happens."""
    given = entry(when=dict(NEW_ITEM)) | over
    del given["schedule"]
    return given


def with_form(name: str = "Survey") -> dict:
    """The helper's grants, and a form."""
    return helper_block()["grants"] | {"forms": [{"id": FORM, "name": name}]}


def with_folder(*templates: dict) -> dict:
    """The helper's grants, and a folder, with templates whose copies go there."""
    drive = {"folders": [{"id": FOLDER, "name": "Team folder"}], "templates": list(templates)}
    return helper_block()["grants"] | {"drive": drive}


def with_all() -> dict:
    """A list, a form and a folder: something of every kind that work can wait for."""
    return with_folder() | {"forms": with_form()["forms"]}


def block(*triggers: dict, **over) -> dict:
    audience = {"channels": ["C_IT", "C_HR"], "dm": "everyone"}
    return {
        **helper_block(),
        "actions": [],
        "audience": audience,
        "triggers": list(triggers),
        **over,
    }
