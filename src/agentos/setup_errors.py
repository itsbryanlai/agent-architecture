"""Why setup by conversation refuses. Each message is a sentence for the person."""

from __future__ import annotations

# Why setup is paused.
TURNED_OFF = "turned off"
SPEND_UNKNOWN = "spend unknown"
ORGANISATION = "organisation"
MEMBER = "person"
BUDGET = "budget"

_PAUSED = {
    TURNED_OFF: "Setup by conversation is turned off.",
    SPEND_UNKNOWN: (
        "What was spent this month can't be measured, so setup by conversation is paused until "
        "{resets}, or until the people who run this service add the missing price."
    ),
    ORGANISATION: (
        "Your organisation has used its share of setup by conversation for this month, so it is "
        "paused until {resets}. Messages that got no answer may count too. The people who run "
        "this service can raise the limit."
    ),
    MEMBER: (
        "You have used your share of setup by conversation for this month, so it is paused for "
        "you until {resets}. Messages that got no answer may count too. The people who run this "
        "service can raise the limit."
    ),
    BUDGET: (
        "Your organisation has reached its monthly budget, so setup by conversation is paused "
        "until {resets}, or until an admin raises the budget."
    ),
}


class SetupRefused(Exception):
    """The message cannot be taken now. Nothing was stored."""


class SetupPaused(SetupRefused):
    """A monthly limit is reached, or what was spent is not known. ``resets`` is the day the
    next month starts; ``has_agent`` is whether there is an agent whose page the person can use."""

    def __init__(self, cause: str, resets: str, has_agent: bool = True):
        meanwhile = (
            "You can still change the agent on its page."
            if has_agent
            else "You can still make an agent on the Agents page."
        )
        super().__init__(f"{_PAUSED[cause].format(resets=resets)} {meanwhile}")


class SetupBusy(SetupRefused):
    """A turn of this person is still running. ``on`` is what it answers; None when its
    conversation was started again, so its answer will not be shown. A turn is given up after
    five minutes, so waiting that long is always enough."""

    def __init__(self, on: str | None):
        super().__init__(
            "You started again while I was still answering, and that answer has to end first. "
            "Send this again in a moment. It takes five minutes at most."
            if on is None
            else f"I'm still working on {on}. Send this when that is answered, which takes five "
            "minutes at most."
        )


class TurnMoved(Exception):
    """The turn this work belongs to has ended, so its write is refused."""
