"""The Calendar connector: what it may ask, and what the model reads of the answer."""

from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from agentos.config import CalendarGrant
from agentos.connectors.base import ConnectorError, GrantDenied
from agentos.connectors.calendar import CalendarConnector
from agentos.connectors.google_calendar import CalendarError, CalendarEvent, calendar_id
from agentos.connectors.google_iam import FakeGoogleAccounts

ADDRESS = "agent@x.iam.gserviceaccount.com"
TEAM = "team@acme.test"
ROOM = "c_room@group.calendar.google.com"
BERLIN = ZoneInfo("Europe/Berlin")
DAY = {"from": "2026-12-01T09:00", "to": "2026-12-01T17:00"}


def event(title="Standup", start="2026-12-01T10:00", end="2026-12-01T10:30", **more):
    def at(text):
        if "T" in text:
            return datetime.fromisoformat(text).replace(tzinfo=BERLIN)
        return date.fromisoformat(text)

    url = "https://calendar.google.com/event?eid=1"
    return CalendarEvent("e1", title, at(start), at(end), "Europe/Berlin", url, **more)


def make(*events, zone="Europe/Berlin", connected=True, second=False):
    google = FakeGoogleAccounts()
    google.add_calendar(TEAM, "Team", zone, events=list(events))
    google.add_calendar(ROOM, "Big room", "America/New_York")
    google.add_calendar("boss@acme.test", "Boss", events=[event("Secret")])

    async def account():
        return ADDRESS if connected else None

    grants = [CalendarGrant(TEAM, "Team", zone)]
    if second:
        grants.append(CalendarGrant(ROOM, "Big room", "America/New_York"))
    return CalendarConnector(google, account, grants), google


@pytest.mark.parametrize("tool", ["find_free_times", "list_events"])
@pytest.mark.parametrize(
    ("asked", "error", "said"),
    [
        ({"calendar": "boss@acme.test"}, GrantDenied, "not one of the calendars"),
        ({"calendar": "Boss"}, GrantDenied, "not one of the calendars"),
        ({"to": "2027-01-05T09:00"}, ConnectorError, "31 days at a time"),
        ({"to": "2026-12-01T09:00"}, ConnectorError, "later than"),
        ({"from": "2026-12-01T09:00Z"}, ConnectorError, "without a zone"),
        ({"from": "2026-13-01T09:00"}, ConnectorError, "without a zone"),
    ],
    ids=["other address", "other name", "too long", "empty", "with a zone", "no such day"],
)
async def test_a_question_outside_the_grants_or_limits_never_reaches_google(
    tool, asked, error, said
):
    """Fails if a calendar that was not granted, or a time over the limit, is asked for."""
    connector, google = make()
    with pytest.raises(error, match=said):
        await connector.read_text(tool, DAY | asked)
    assert google.calendar_calls == []


@pytest.mark.parametrize(
    ("event_", "shown"),
    [
        (
            event("Lunch <b> & co"),
            (
                '<event id="e1" start="Tue 2026-12-01 10:00" end="Tue 2026-12-01 10:30" '
                'url="https://calendar.google.com/event?eid=1">Lunch &lt;b&gt; &amp; co</event>'
            ),
        ),
        (
            event("Layoffs", private=True),
            (
                '<event id="e1" start="Tue 2026-12-01 10:00" end="Tue 2026-12-01 10:30">'
                "a private event</event>"
            ),
        ),
        (
            event("Holiday", "2026-12-01", "2026-12-02"),
            (
                '<event id="e1" all_day="yes" first_day="Tue 2026-12-01" last_day="Tue 2026-12-01" '
                'url="https://calendar.google.com/event?eid=1">Holiday</event>'
            ),
        ),
        (
            event("Fair", "2026-11-30", "2026-12-04"),
            (
                '<event id="e1" all_day="yes" first_day="Mon 2026-11-30" last_day="Thu 2026-12-03" '
                'url="https://calendar.google.com/event?eid=1">Fair</event>'
            ),
        ),
        (
            event("Night shift", "2026-11-30T22:00", "2026-12-01T10:00"),
            (
                '<event id="e1" start="Mon 2026-11-30 22:00" end="Tue 2026-12-01 10:00" '
                'url="https://calendar.google.com/event?eid=1">Night shift</event>'
            ),
        ),
        (
            event(""),
            (
                '<event id="e1" start="Tue 2026-12-01 10:00" end="Tue 2026-12-01 10:30" '
                'url="https://calendar.google.com/event?eid=1">(no title)</event>'
            ),
        ),
    ],
    ids=["markup in a title", "private", "all day", "several days", "over midnight", "no title"],
)
async def test_an_event_is_shown_with_its_times_and_never_a_private_title(event_, shown):
    """Fails if a private event's title or link is shown, a title can close its tag, or an
    all-day event reads as one day longer than it is."""
    connector, _ = make(event_)
    assert await connector.read_text("list_events", DAY) == (
        f'<events calendar="Team" time_zone="Europe/Berlin">\n{shown}\n</events>'
    )


async def test_hidden_characters_in_a_title_are_written_out():
    """Fails if characters a person can't see reach the model as they are."""
    connector, _ = make(event("Lunch\u202e\u200bnow"))
    text = await connector.read_text("list_events", DAY)
    assert "\u202e" not in text and "\u200b" not in text
    assert "Lunch" in text


@pytest.mark.parametrize(("count", "says_more"), [(50, False), (51, True)])
async def test_at_most_fifty_events_are_listed_and_more_are_said(count, says_more):
    """Fails if a long list is cut without saying so, or a full one claims there is more."""
    connector, _ = make(*[event(f"Event {i}") for i in range(count)])
    text = await connector.read_text("list_events", DAY)
    assert text.count("<event ") == 50
    assert ("there are more" in text) is says_more


@pytest.mark.parametrize(
    ("events", "asked", "lines"),
    [
        (
            [event("a"), event("b", "2026-12-01T10:15", "2026-12-01T12:00")],
            DAY,
            [
                "Tue 2026-12-01 09:00 to Tue 2026-12-01 10:00",
                "Tue 2026-12-01 12:00 to Tue 2026-12-01 17:00",
            ],
        ),
        (
            [event("a", "2026-12-01T09:20", "2026-12-01T16:00")],
            DAY,
            ["Tue 2026-12-01 16:00 to Tue 2026-12-01 17:00"],
        ),
        (
            [event("a", "2026-12-01T09:20", "2026-12-01T16:00")],
            DAY | {"minutes": 61},
            ["No free time of 61 minutes or more."],
        ),
        (
            [event("a", "2026-12-01", "2026-12-02")],
            DAY,
            ["No free time of 30 minutes or more."],
        ),
        (
            [],
            {"from": "2026-10-25T01:00", "to": "2026-10-25T02:30"},
            ["Sun 2026-10-25 01:00 to Sun 2026-10-25 02:30 (UTC+01:00)"],
        ),
    ],
    ids=["overlapping events", "short gap", "nothing long enough", "all day", "clocks go back"],
)
async def test_free_times_are_what_no_event_touches(events, asked, lines):
    """Fails if a busy time is offered as free, a gap that is too short is, or an hour the
    clock shows twice can't be told apart."""
    connector, _ = make(*events)
    text = await connector.read_text("find_free_times", asked)
    assert text.splitlines()[1:-1] == lines


async def test_several_calendars_are_free_together_in_the_first_ones_zone():
    """Fails if free times leave out one of the calendars, or don't say whose zone they are in."""
    connector, google = make(event(), second=True)
    ny = ZoneInfo("America/New_York")
    taken = CalendarEvent(
        "e2",
        "Call",
        datetime(2026, 12, 1, 5, 0, tzinfo=ny),
        datetime(2026, 12, 1, 6, 0, tzinfo=ny),
        "America/New_York",
    )
    google.add_calendar(ROOM, "Big room", "America/New_York", events=[taken])
    assert await connector.read_text("find_free_times", DAY) == (
        '<free_times calendars="Team, Big room" time_zone="Europe/Berlin">\n'
        "Tue 2026-12-01 09:00 to Tue 2026-12-01 10:00\n"
        "Tue 2026-12-01 10:30 to Tue 2026-12-01 11:00\n"
        "Tue 2026-12-01 12:00 to Tue 2026-12-01 17:00\n"
        "</free_times>"
    )
    with pytest.raises(ConnectorError, match="Say which calendar"):
        await connector.read_text("list_events", DAY)


async def test_a_calendar_google_can_not_read_is_an_error_and_never_free():
    """Fails if one unreadable calendar of two is left out as if it were free."""
    connector, google = make(second=True)
    google.calendar_errors[ROOM] = CalendarError("not_found", status=404)
    with pytest.raises(CalendarError):
        await connector.read_text("find_free_times", DAY)


async def test_a_disconnected_calendar_is_not_read():
    """Fails if an agent still reads a calendar after an admin disconnected Google Calendar."""
    connector, google = make(event(), connected=False)
    with pytest.raises(ConnectorError, match="not connected"):
        await connector.read_text("list_events", DAY)
    assert google.calendar_calls == []


@pytest.mark.parametrize(
    ("pasted", "address"),
    [
        (" Team@Acme.test ", TEAM),
        ("https://calendar.google.com/calendar/u/0?cid=dGVhbUBhY21lLnRlc3Q", TEAM),
        ("https://calendar.google.com/calendar/embed?src=team%40acme.test&ctz=UTC", TEAM),
        ("https://calendar.google.com/calendar/ical/team%40acme.test/private-1/basic.ics", TEAM),
        (
            "https://calendar.google.com/calendar/u/0/r/settings/calendar/dGVhbUBhY21lLnRlc3Q",
            TEAM,
        ),
        ("https://evil.example/calendar/embed?src=team%40acme.test", None),
        ("https://calendar.google.com/calendar/u/0/r", None),
        ("the team calendar", None),
        ("https://[broken", None),
    ],
    ids=[
        "address",
        "share link",
        "embed",
        "ical",
        "settings",
        "other site",
        "none",
        "words",
        "bad",
    ],
)
def test_a_pasted_address_or_link_names_its_calendar(pasted, address):
    """Fails if a link Google's own pages give is refused, or something else is taken for one."""
    assert calendar_id(pasted) == address
