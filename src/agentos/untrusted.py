"""Text other people wrote, made safe to put between tags the model is told are data."""

from __future__ import annotations


def escape_untrusted(text: str) -> str:
    """``&``, ``<`` and ``>`` escaped, so no marker inside the text can close or open a tag."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def escape_attribute(value: str) -> str:
    """Make a one-line value safe to put in a tag attribute: escaped as text, quotes
    escaped, and newlines folded to spaces so it cannot start a line of its own."""
    return escape_untrusted(" ".join(value.split())).replace('"', "&quot;")
