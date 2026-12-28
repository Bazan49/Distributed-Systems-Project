"""How the CLI shows things: plain functions, checked directly."""

from __future__ import annotations

from datetime import date, timezone

import pytest

from source.adapters.cli.render import (
    ADD_OUTCOME,
    STATE_LABEL,
    STATUS_MARK,
    conversation_line,
    day_label,
    describe_error,
    format_time,
    history_lines,
    short_id,
)
from source.adapters.cli.style import error, muted, plain, tick
from source.application.ports.errors import CorruptedStoreError, WrongPasswordError
from source.application.use_cases.client_app import EntryKind, HistoryEntry
from source.application.use_cases.contacts import (
    AddOutcome,
    InvalidLinkError,
    NoPendingRequestError,
)
from source.application.use_cases.identity import WeakPasswordError
from source.domain.contacts import ContactState
from source.domain.identifiers import UserId
from source.domain.outgoing_status import OutgoingStatus

UTC = timezone.utc
NOON = 12 * 3600 * 1000  # 12:00 UTC on the first day of 1970
DAY = 24 * 3600 * 1000
FIRST_DAY = date(1970, 1, 1)


def entry(
    kind: EntryKind,
    seq: int,
    minute: int,
    body: str = "",
    status: OutgoingStatus | None = None,
) -> HistoryEntry:
    # By name: HistoryEntry gains fields (``lamport``), and a value passed by
    # position could silently land in the wrong one.
    return HistoryEntry(
        kind=kind,
        seq=seq,
        sent_at_ms=NOON + minute * 60_000,
        lamport=minute + 1,
        body=body,
        status=status,
    )


def test_every_status_state_and_outcome_has_a_label() -> None:
    assert set(STATUS_MARK) == set(OutgoingStatus)
    assert set(STATE_LABEL) == set(ContactState)
    assert set(ADD_OUTCOME) == set(AddOutcome)


def test_the_ticks_are_blue_and_carry_no_words() -> None:
    assert STATUS_MARK[OutgoingStatus.ACCEPTED] == tick("✓")
    assert STATUS_MARK[OutgoingStatus.DELIVERED] == tick("✓✓")
    assert STATUS_MARK[OutgoingStatus.QUEUED] == muted("◷")
    assert STATUS_MARK[OutgoingStatus.EXPIRED] == error("✗")


def test_ids_times_and_days_are_short() -> None:
    assert short_id(UserId("ab" * 32)) == "abababab"
    assert format_time(NOON + 5 * 60_000, UTC) == "12:05"
    assert day_label(date(2026, 12, 27), date(2026, 12, 27)) == "Today"
    assert day_label(date(2026, 12, 26), date(2026, 12, 27)) == "Yesterday"
    assert day_label(date(2026, 12, 20), date(2026, 12, 27)) == "December 20"
    assert day_label(date(2025, 3, 1), date(2026, 12, 27)) == "March 1, 2025"


def test_a_conversation_shows_both_sides_marks_gaps_and_the_day() -> None:
    entries = [
        entry(EntryKind.RECEIVED, 1, 0, body="hi"),
        entry(EntryKind.MISSING, 2, 0),
        entry(EntryKind.RECEIVED, 3, 1, body="are you there?"),
        entry(EntryKind.SENT, 1, 2, body="yes", status=OutgoingStatus.DELIVERED),
        entry(EntryKind.SENT, 2, 3, body="and you?", status=OutgoingStatus.QUEUED),
    ]
    lines = history_lines(entries, "Bob", UTC, today=FIRST_DAY)
    assert [plain(line) for line in lines] == [
        "  ── Today ──",
        "  12:00  Bob  hi",
        "              A message from Bob is missing; it will appear here when it arrives.",
        "  12:01  Bob  are you there?",
        "  12:02  You  yes  ✓✓",
        "  12:03  You  and you?  ◷",
    ]


def test_a_new_day_is_written_and_long_texts_keep_their_lines_aligned() -> None:
    yesterday = entry(EntryKind.RECEIVED, 1, 0, body="good night")
    today = entry(EntryKind.SENT, 1, 0, body="good\nmorning")
    today = HistoryEntry(
        kind=today.kind,
        seq=today.seq,
        sent_at_ms=today.sent_at_ms + DAY,
        lamport=2,
        body=today.body,
        status=OutgoingStatus.ACCEPTED,
    )
    lines = history_lines([yesterday, today], "Carol", UTC, today=date(1970, 1, 2))
    assert [plain(line) for line in lines] == [
        "  ── Yesterday ──",
        "  12:00  Carol  good night",
        "  ── Today ──",
        "  12:00  You    good\n                morning  ✓",
    ]


def test_an_empty_conversation_invites_to_write() -> None:
    assert [plain(line) for line in history_lines([], "Bob")] == [
        "  No messages yet. Write the first one."
    ]


def test_the_list_of_conversations_shows_the_last_message() -> None:
    mine = entry(EntryKind.SENT, 1, 5, body="see you", status=OutgoingStatus.DELIVERED)
    theirs = entry(EntryKind.RECEIVED, 1, 0, body="x" * 60)

    def line(last: HistoryEntry | None, today: date = FIRST_DAY) -> str:
        return plain(conversation_line(1, "Bob", last, width=5, tz=UTC, today=today))

    assert line(mine) == "   1  Bob    12:05      ✓✓ see you"
    assert line(theirs) == "   1  Bob    12:00      " + "x" * 40 + "…"
    assert line(mine, today=date(1970, 1, 2)) == "   1  Bob    Yesterday  ✓✓ see you"
    assert line(mine, today=date(1970, 2, 1)) == "   1  Bob    Jan 1      ✓✓ see you"
    assert line(None) == "   1  Bob    No messages yet"


@pytest.mark.parametrize(
    ("error_raised", "invalid_value", "expected"),
    [
        (WrongPasswordError("x"), None, "Wrong password."),
        (WeakPasswordError("x"), None, "between 8 and 1024 characters"),
        (InvalidLinkError("this is your own contact link"), None, "your own link"),
        (InvalidLinkError("invalid contact link: x"), None, "not valid"),
        (NoPendingRequestError("x"), None, "no longer pending"),
        (CorruptedStoreError("x"), None, "Could not read or save"),
        (ValueError("x"), "Invalid alias.", "Invalid alias."),
    ],
)
def test_expected_errors_are_told_in_words(
    error_raised: Exception, invalid_value: str | None, expected: str
) -> None:
    message = describe_error(error_raised, invalid_value)
    assert message is not None and expected in message


def test_other_errors_are_not_described() -> None:
    assert describe_error(RuntimeError("bug")) is None
    assert describe_error(ValueError("x")) is None  # no screen explained it
