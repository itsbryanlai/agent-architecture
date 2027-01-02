"""The draft of a calendar change: its dates, its guests and the events that may be moved."""

from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

import pytest

from agentos.connectors.base import ConnectorError
from agentos.connectors.calendar_drafts import event_times, guest_list, when_text
from agentos.connectors.google_calendar import DeletedEvent
from agentos.connectors.google_iam import FakeGoogleAccounts
from tests.helpers.calendar import (
    BUILT_IN,
    INPUTS,
    NOW,
    OWN_USER,
    TEAM_CALENDAR,
    team_connector,
    there,
)


@pytest.mark.parametrize(
    ("zone", "start", "end", "shown"),
    [
        (
            "Europe/Berlin",
            "2027-01-11T10:00",
            "2027-01-11T11:00",
            "Monday, 11 January 2027, 10:00 to 11:00 (Europe/Berlin, UTC+01:00)",
        ),
        (
            "America/New_York",
            "2027-07-01 22:00",
            "2027-07-02 01:00",
            (
                "Thursday, 1 July 2027, 22:00 (UTC-04:00) to Friday, 2 July 2027, 01:00 "
                "(UTC-04:00), America/New_York"
            ),
        ),
        (
            "Asia/Kolkata",
            "2027-01-11T10:00",
            "2027-01-11T10:30",
            "Monday, 11 January 2027, 10:00 to 10:30 (Asia/Kolkata, UTC+05:30)",
        ),
        # The clock is put forward at 02:00 on 28 March 2027, and back at 03:00 on 31 October.
        (
            "Europe/Berlin",
            "2027-03-28T01:30",
            "2027-03-28T03:30",
            (
                "Sunday, 28 March 2027, 01:30 (UTC+01:00) to Sunday, 28 March 2027, 03:30 "
                "(UTC+02:00), Europe/Berlin"
            ),
        ),
        ("Europe/Berlin", "2027-03-28T02:30", "2027-03-28T04:00", ("start", "skips")),
        ("Europe/Berlin", "2027-10-31T01:00", "2027-10-31T02:30", ("end", "twice")),
        ("Europe/Berlin", "2027-01-01T00:30", "2027-01-01T01:00", ("start", "in the past")),
        ("Europe/Berlin", "2027-01-11T10:00", "2027-01-11T10:00", ("end", "later than")),
        ("Europe/Berlin", "2027-01-11T10:00", "2027-01-11T09:00", ("end", "later than")),
        ("Europe/Berlin", "2027-01-11", "2027-01-12", ("start", "all-day")),
        ("Europe/Berlin", "2027-01-11T10:00Z", "2027-01-11T11:00Z", ("start", "without a zone")),
        ("Europe/Berlin", "2027-02-30T10:00", "2027-02-30T11:00", ("start", "date and time")),
        ("Europe/Berlin", None, "2027-01-11T11:00", ("start", "date and time")),
        ("Asia/Tokyo", "0001-01-01T00:00", "2027-01-11T11:00", ("start", "can't use the date")),
    ],
)
def test_a_local_time_becomes_one_instant_or_is_refused(zone, start, end, shown):
    """Fails if a time the clock skips or shows twice is guessed, a past, empty or all-day event
    is drafted, or the card shows another day, time or offset than the instant has."""
    values = {"start": start, "end": end}
    try:
        times = event_times(values, ZoneInfo(zone), NOW)
    except ConnectorError as err:
        field, said = shown
        assert err.field == field and said in str(err)
        return
    assert when_text(times["start"], times["end"], zone) == shown


@pytest.mark.parametrize(
    ("asked", "outcome"),
    [
        ([" Dana@other.test ", "dana@OTHER.test", "erin@acme.test"], 2),
        ([f"p{n}@acme.test" for n in range(20)], 20),
        ([f"p{n}@acme.test" for n in range(21)], "at most 20"),
        ([], "at least one"),
        ("dana@other.test", "at least one"),
        (["dana@other.test", "Dana <dana@other.test>"], "Guest 2"),
        (["dаna@other.test"], "Guest 1"),
        (["dana@other.test\u200b"], "Guest 1"),
        (["dana@localhost"], "Guest 1"),
        ([f"{'p' * 64}@{'a' * 60}.{'b' * 60}{n}.test" for n in range(20)], "characters"),
    ],
    ids=[
        "twice",
        "twenty",
        "too many",
        "none",
        "not a list",
        "with a name",
        "look-alike letter",
        "hidden character",
        "no domain",
        "too long for the card",
    ],
)
def test_guests_are_plain_addresses_each_once(asked, outcome):
    """Fails if a guest the card can't show plainly is invited, one is invited twice, or a
    refusal repeats an address."""
    try:
        assert len(guest_list(asked)) == outcome
    except ConnectorError as err:
        assert outcome in str(err) and "@" not in str(err)


NO_GUESTS = there(guests=())


@pytest.mark.parametrize(
    ("event", "address", "said"),
    [
        (NO_GUESTS, BUILT_IN, None),
        (there(), OWN_USER, None),
        (there(), BUILT_IN, "own Google Workspace"),
        (there(series=True), OWN_USER, "repeated event"),
        (there(guests_hidden=True), OWN_USER, "who all the guests"),
        (there(movable=False), OWN_USER, "organised"),
        (
            there(
                start=datetime(2027, 1, 12, 13, tzinfo=UTC),
                end=datetime(2027, 1, 12, 14, tzinfo=UTC),
            ),
            OWN_USER,
            "already at that time",
        ),
        (DeletedEvent("ev-there"), OWN_USER, "deleted"),
    ],
    ids=[
        "no guests",
        "guests, own user",
        "guests, built-in",
        "series",
        "hidden guests",
        "somebody else's",
        "same time",
        "deleted",
    ],
)
async def test_only_an_event_the_card_can_show_whole_is_drafted_to_move(event, address, said):
    """Fails if a whole series, somebody else's event, or one whose guests can't all be shown or
    told gets a card."""
    google = FakeGoogleAccounts()
    google.add_calendar(TEAM_CALENDAR, "Team", role="writer", events=[event])
    draft = team_connector(google, address).draft_event(
        "move_event", INPUTS["move_event"], "unused", NOW
    )
    if said is None:
        assert (await draft)["event_id"] == "ev-there"
    else:
        with pytest.raises(ConnectorError, match=said):
            await draft


async def test_an_all_day_event_is_not_moved():
    """Fails if an all-day event is given a time of day."""
    google = FakeGoogleAccounts()
    day = there(start=date(2027, 1, 11), end=date(2027, 1, 12))
    google.add_calendar(TEAM_CALENDAR, "Team", role="writer", events=[day])
    with pytest.raises(ConnectorError, match="all-day"):
        await team_connector(google).draft_event("move_event", INPUTS["move_event"], "x", NOW)


async def test_a_private_event_is_moved_without_telling_its_title_or_link():
    """Fails if the draft of a private event, which the card and the thread are written from,
    holds its title or its link."""
    google = FakeGoogleAccounts()
    google.add_calendar(TEAM_CALENDAR, "Team", role="writer", events=[there(private=True)])
    draft = await team_connector(google).draft_event("move_event", INPUTS["move_event"], "x", NOW)
    assert (draft["title"], draft["event_url"]) == ("a private event", "")
    assert "Zebra" not in str(draft)


@pytest.mark.parametrize("kind", ["create_event", "move_event"])
@pytest.mark.parametrize("role", ["reader", "freeBusyReader"])
async def test_a_calendar_shared_only_to_look_gets_no_card(kind, role):
    """Fails if somebody approves a change Google would then refuse."""
    google = FakeGoogleAccounts()
    google.add_calendar(TEAM_CALENDAR, "Team", role=role, events=[there()])
    with pytest.raises(ConnectorError, match="Make changes and see all event details"):
        await team_connector(google).draft_event(kind, INPUTS[kind], "x", NOW)


async def test_guests_are_not_drafted_on_the_built_in_address():
    """Fails if a card promises invitations that Google does not let the account send."""
    google = FakeGoogleAccounts()
    google.add_calendar(TEAM_CALENDAR, "Team", role="writer")
    with pytest.raises(ConnectorError, match="own Google Workspace"):
        await team_connector(google, BUILT_IN).draft_event(
            "invite_to_event", INPUTS["invite_to_event"], "x", NOW
        )
