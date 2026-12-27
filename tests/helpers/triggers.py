"""A definition with work the agent does by itself."""

from tests.helpers.agents import helper_block

MONDAY = {"days": ["mon"], "time": "09:00", "timezone": "Asia/Singapore"}


def entry(**over) -> dict:
    """What somebody writes for a new one: no ID and no owner."""
    return {"schedule": dict(MONDAY), "ask": "Summarise open requests", "post_to": "C_IT"} | over


def block(*triggers: dict, **over) -> dict:
    audience = {"channels": ["C_IT", "C_HR"], "dm": "everyone"}
    return {
        **helper_block(),
        "actions": [],
        "audience": audience,
        "triggers": list(triggers),
        **over,
    }
