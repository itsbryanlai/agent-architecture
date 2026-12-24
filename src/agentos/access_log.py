"""The web processes' access log keeps method, path and status, never a query string.

The Slack, Notion and Google sign-in callbacks carry a one-time code and state in the
query, which uvicorn's access log would otherwise write out.
"""

from __future__ import annotations

import logging


class _NoQueryString(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        # uvicorn's access record: (client, method, path with query, HTTP version, status).
        if isinstance(record.args, tuple) and len(record.args) == 5:
            client, method, path, version, status = record.args
            record.args = (client, method, str(path).partition("?")[0], version, status)
        return True


_FILTER = _NoQueryString()


def hide_query_strings() -> None:
    """Install the filter on uvicorn's access logger; calling it again adds nothing."""
    logging.getLogger("uvicorn.access").addFilter(_FILTER)
