"""Why setup by conversation refuses. Each message is a sentence for the person."""

from __future__ import annotations


class SetupRefused(Exception):
    """The message cannot be taken now. Nothing was stored."""


class SetupPaused(SetupRefused):
    """A monthly limit is reached, or what was spent is not known."""

    def __init__(self, until: str):
        super().__init__(
            f"Setup by conversation is paused until {until}. You can still change the agent on "
            "its page."
        )


class SetupBusy(SetupRefused):
    """The thread is still answering the message before this one."""

    def __init__(self) -> None:
        super().__init__("I'm still working on your last message.")


class TurnMoved(Exception):
    """The turn this work belongs to has ended, so its write is refused."""
