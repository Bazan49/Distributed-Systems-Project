"""How every piece of the app is shown: plain functions from data to text.

The texts are in English: they are what the user reads. They carry their
colours (``style``); the console decides whether they reach the terminal.
Nothing here talks to the client or the terminal, so it is all tested
directly.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime, timedelta, tzinfo

from source.adapters.cli.style import (
    error,
    key,
    link,
    me,
    muted,
    peer,
    plain,
    strong,
    success,
    tick,
    title,
    warning,
)
from source.application.ports.errors import StoreError, WrongPasswordError
from source.application.use_cases.client_app import (
    EntryKind,
    HistoryEntry,
    NotLoggedInError,
    Profile,
)
from source.application.use_cases.contacts import (
    AddOutcome,
    ContactView,
    InvalidLinkError,
    NoPendingRequestError,
)
from source.application.use_cases.identity import (
    MAX_PASSWORD_LENGTH,
    MIN_PASSWORD_LENGTH,
    AlreadyRegisteredError,
    NotRegisteredError,
    WeakPasswordError,
)
from source.application.use_cases.send_message import (
    ContactNotActiveError,
    UnknownContactError,
    UnknownMessageError,
)
from source.domain.contacts import ContactState
from source.domain.identifiers import UserId
from source.domain.outgoing_status import OutgoingStatus

__all__ = [
    "ADD_OUTCOME",
    "ME",
    "STATE_LABEL",
    "STATUS_MARK",
    "contact_line",
    "contact_name",
    "conversation_line",
    "day_label",
    "describe_error",
    "done",
    "failed",
    "format_time",
    "header",
    "history_lines",
    "look_alike_warning",
    "menu_line",
    "message_line",
    "name_width",
    "pad",
    "profile_lines",
    "short_id",
]

ME = "You"
"""How the local user is named in a conversation."""

MAX_NAME_WIDTH = 12
"""Names are padded to the longest one up to this width, so the texts align."""

SNIPPET_LENGTH = 40
"""Characters of the last message shown in the list of conversations."""

STATUS_MARK = {
    OutgoingStatus.QUEUED: muted("◷"),
    OutgoingStatus.ACCEPTED: tick("✓"),
    OutgoingStatus.DELIVERED: tick("✓✓"),
    OutgoingStatus.EXPIRED: error("✗"),
}
"""The mark after each message of mine: a clock, one tick, two ticks, or a cross."""

STATE_LABEL = {
    ContactState.ACTIVE: "contact",
    ContactState.OUTGOING_REQUEST: "waiting for them to accept your request",
    ContactState.INCOMING_REQUEST: "wants to add you: see your requests",
}

ADD_OUTCOME = {
    AddOutcome.REQUEST_SENT: "Request sent to {alias}. You can chat once they accept it.",
    AddOutcome.ALREADY_REQUESTED: "You already sent a request to {alias}; it is still pending.",
    AddOutcome.ACCEPTED: "{alias} had already sent you a request: you are now contacts.",
    AddOutcome.ALREADY_CONTACT: "{alias} is already one of your contacts.",
}

_MONTHS = (
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)


def short_id(user_id: UserId) -> str:
    """The first 8 characters of an id: enough to tell users apart on screen."""
    return user_id.value[:8]


def format_time(ms: int, tz: tzinfo | None = None) -> str:
    """``HH:MM`` of a wall-clock time in milliseconds (local time by default)."""
    return datetime.fromtimestamp(ms / 1000, tz).strftime("%H:%M")


def day_label(day: date, today: date) -> str:
    """``Today``, ``Yesterday``, or the date in words (with the year if not this one)."""
    if day == today:
        return "Today"
    if day == today - timedelta(days=1):
        return "Yesterday"
    label = f"{_MONTHS[day.month - 1]} {day.day}"
    return label if day.year == today.year else f"{label}, {day.year}"


def header(text: str, subtitle: str = "") -> str:
    """A screen title, with an optional line under it, and a rule."""
    width = max(44, len(text), len(subtitle))
    lines = ["", f"  {title(text)}"]
    if subtitle:
        lines.append(f"  {muted(subtitle)}")
    lines.append(f"  {muted('─' * width)}")
    return "\n".join(lines)


def menu_line(choice: str, label: str, extra: str = "") -> str:
    """One option of a menu: what to type, and what it does."""
    line = f"  {key(f'{choice:>2}')}  {label}"
    return f"{line}  {extra}" if extra else line


def done(text: str) -> str:
    """Something the user asked for was done."""
    return f"  {success('✓')} {text}"


def failed(text: str) -> str:
    """Something the user asked for could not be done."""
    return f"  {error('✗')} {text}"


def profile_lines(profile: Profile, *, include_identity: bool = True) -> list[str]:
    """The user's alias (and id and fingerprint), then the link to share.

    The link goes alone on its line and without indent, so that it can be
    copied as it is; its colour, like a link's, is not copied with it.
    """
    rows = [("Alias", profile.alias.value)]
    if include_identity:
        rows += [("Id", profile.user_id.value), ("Fingerprint", profile.fingerprint)]
    lines = [f"  {muted(label.ljust(13))}{value}" for label, value in rows]
    lines += [
        "",
        "  Your contact link. Share it with anyone who wants to add you:",
        link(profile.link),
    ]
    return lines


def contact_line(number: int, view: ContactView) -> str:
    """A contact in the requests screen: alias, short id and fingerprint."""
    contact = view.contact
    details = muted(f"({short_id(contact.user_id)}) · fingerprint {view.fingerprint}")
    line = f"  {key(f'{number:>2}')}  {strong(contact.alias.value)}  {details}"
    return line + (f"  {warning('⚠')}" if view.look_alikes else "")


def look_alike_warning(view: ContactView) -> list[str]:
    """A warning if other contacts have the same alias.

    Shown when the contact is added or its request is answered, which is when
    the user decides whether to trust it; afterwards its short id tells the
    two apart (``contact_name``).
    """
    if not view.look_alikes:
        return []
    others = ", ".join(short_id(c.user_id) for c in view.look_alikes)
    count = len(view.look_alikes)
    whom = "a contact" if count == 1 else f"{count} contacts"
    alias = view.contact.alias.value
    return [
        f"  {warning('⚠')} {warning(f'You already have {whom} called “{alias}” ({others}).')}",
        "    It may be a different person with the same name, the same person with a",
        "    new account, or someone impersonating them: compare the fingerprint",
        "    through another channel before trusting it.",
    ]


def contact_name(view: ContactView) -> str:
    """The contact's alias, followed by its short id if another contact has it too."""
    name = strong(view.contact.alias.value)
    if view.look_alikes:
        name += f" {muted(f'({short_id(view.contact.user_id)})')}"
    return name


def pad(text: str, width: int) -> str:
    """``text`` filled with spaces up to ``width`` visible characters."""
    return text + " " * max(0, width - len(plain(text)))


def name_width(*names: str) -> int:
    """The width that aligns ``names`` (and ``You``), up to ``MAX_NAME_WIDTH``."""
    return min(max(len(name) for name in (ME, *names)), MAX_NAME_WIDTH)


def message_line(
    when: str, name: str, body: str, *, mine: bool, width: int, mark: str = ""
) -> str:
    """One message: time, name and text, and my message's mark after it.

    A text of several lines keeps them under its first one.
    """
    painted = me(name.ljust(width)) if mine else peer(name.ljust(width))
    text = body.replace("\n", "\n" + _text_indent(width))
    line = f"  {muted(when)}  {painted}  {text}"
    return f"{line}  {mark}" if mark else line


def _text_indent(width: int) -> str:
    """The spaces before the text of a message: margin, time and name."""
    return " " * (2 + 5 + 2 + width + 2)


def history_lines(
    entries: Sequence[HistoryEntry],
    contact_alias: str,
    tz: tzinfo | None = None,
    *,
    today: date | None = None,
) -> list[str]:
    """A conversation, oldest first, with the day written where it changes."""
    if not entries:
        return [muted("  No messages yet. Write the first one.")]
    today = today or datetime.now(tz).date()
    width = name_width(contact_alias)
    indent = _text_indent(width)
    lines: list[str] = []
    shown_day: date | None = None
    for entry in entries:
        if entry.kind is EntryKind.MISSING:
            lines.append(
                indent
                + muted(
                    f"A message from {contact_alias} is missing; it will appear here when it arrives."
                )
            )
            continue
        day = datetime.fromtimestamp(entry.sent_at_ms / 1000, tz).date()
        if day != shown_day:
            lines.append(muted(f"  ── {day_label(day, today)} ──"))
            shown_day = day
        when = format_time(entry.sent_at_ms, tz)
        if entry.kind is EntryKind.SENT:
            mark = STATUS_MARK[entry.status] if entry.status is not None else ""
            lines.append(
                message_line(when, ME, entry.body, mine=True, width=width, mark=mark)
            )
        else:
            lines.append(
                message_line(when, contact_alias, entry.body, mine=False, width=width)
            )
    return lines


def conversation_line(
    number: int,
    name: str,
    last: HistoryEntry | None,
    *,
    width: int,
    tz: tzinfo | None = None,
    today: date | None = None,
) -> str:
    """A conversation in the list: the contact, and when and what was said last.

    ``name`` is the contact as ``contact_name`` shows it, padded to ``width``.
    """
    start = f"  {key(f'{number:>2}')}  {pad(name, width)}"
    if last is None:
        return f"{start}  {muted('No messages yet')}"
    today = today or datetime.now(tz).date()
    sent = datetime.fromtimestamp(last.sent_at_ms / 1000, tz)
    if sent.date() == today:
        when = sent.strftime("%H:%M")
    elif sent.date() == today - timedelta(days=1):
        when = "Yesterday"
    else:
        when = f"{_MONTHS[sent.month - 1][:3]} {sent.day}"
    if last.kind is EntryKind.MISSING:
        preview = muted("A message is missing")
    elif last.kind is EntryKind.SENT and last.status is not None:
        preview = f"{STATUS_MARK[last.status]} {_snippet(last.body)}"
    else:
        preview = _snippet(last.body)
    return f"{start}  {muted(when.ljust(9))}  {preview}"


def _snippet(body: str) -> str:
    """The first line of ``body``, cut to ``SNIPPET_LENGTH`` characters."""
    first = body.split("\n", 1)[0]
    if len(first) > SNIPPET_LENGTH or "\n" in body:
        return first[:SNIPPET_LENGTH].rstrip() + "…"
    return first


def describe_error(exc: Exception, invalid_value: str | None = None) -> str | None:
    """What to tell the user about ``exc``; None if it is not an expected error.

    ``invalid_value`` explains a plain ``ValueError`` (an invalid alias, an
    empty message...), which only the screen that asked for it can name.
    """
    known: list[tuple[type[Exception], str]] = [
        (WrongPasswordError, "Wrong password."),
        (
            WeakPasswordError,
            f"The password must be between {MIN_PASSWORD_LENGTH} and "
            f"{MAX_PASSWORD_LENGTH} characters long.",
        ),
        (
            AlreadyRegisteredError,
            "This device already has an account: log in.",
        ),
        (NotRegisteredError, "This device has no account yet."),
        (NoPendingRequestError, "That request is no longer pending."),
        (UnknownContactError, "That person is not one of your contacts."),
        (
            ContactNotActiveError,
            "That person has not accepted your request yet.",
        ),
        (UnknownMessageError, "That message is no longer on this device."),
        (NotLoggedInError, "Your session was closed. Please log in again."),
        (StoreError, "Could not read or save data on this device."),
    ]
    if isinstance(exc, InvalidLinkError):
        if "own" in str(exc):
            return "That is your own link."
        return "The link is not valid. Check that you copied all of it."
    for kind, text in known:
        if isinstance(exc, kind):
            return text
    if isinstance(exc, ValueError) and invalid_value is not None:
        return invalid_value
    return None
