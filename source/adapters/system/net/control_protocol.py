"""The device's control protocol: the ``ClientApi`` as RPC methods, in bytes.

A device's client (``ClientHost``) and its interfaces (CLI, web,
experiments) are separate processes. ``control_server.py`` serves the client
and ``tcp_remote_client.py`` calls it, both over ``rpc.py``. This module is
what they share, so the two sides can never disagree on a format: one
``Operation`` per ``ClientApi`` method, saying how its arguments and its
result are written and strictly read back. With Ray all of this was pickle.

Each RPC method has the name of the ``ClientApi`` method.

- ``args``: canonical JSON object with exactly the operation's keys; empty
  bytes for an operation without arguments.
- ``result``: canonical JSON with ``v`` (1) and exactly one of:

  - ``value``: what the method returned;
  - ``error``: ``{"name": ..., "message": ...}``, an error of the client
    (wrong password, unknown contact...). For the RPC the call went well:
    the method ran, and this is its answer. ``ERRORS`` names each one, and
    the caller raises that class with the same text, so the interfaces
    react as with a client in their own process. A subclass arrives as the
    listed class it belongs to: a ``CorruptedStoreError`` as a
    ``StoreError``.

- An RPC error (``rpc.py``) is left for a call that could not be served:
  ``args`` that cannot be read, an unknown method, or an unexpected failure
  (``internal``, without details). Nothing decides on its ``message``
  (``formato-rpc.md``, section 4).

``args`` and ``result`` fit in one frame (``formato-rpc.md``, section 4.1).
Arguments that would not are refused by the caller before sending them, with
the error the client gives for such a value of that argument. The caller
does not know the device's state, so this may differ from what the client
would say first. A``history`` that would not fit sends the most recent
entries that fit (``fit_history``).

``wait_for_change`` waits at most ``MAX_WAIT_MS`` per call, and the caller
gives its answer ``ANSWER_MARGIN_MS`` more; it makes a longer wait of several
calls in a row.

Reading is strict, as for every other format: exact keys, canonical base64,
valid identifiers, and what is read writes back to the same bytes. The
protocol adds no signature or authentication of its own: the control port
only listens on the device's own machine (``control_server.py``).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from source.adapters.system.net.framing import IDLE_TIMEOUT_S
from source.adapters.system.net.rpc import CLIENT_IDLE_S
from source.application.ports.errors import StoreError, WrongPasswordError
from source.application.use_cases.client_app import (
    EntryKind,
    HistoryEntry,
    NotLoggedInError,
    Profile,
)
from source.application.use_cases.contacts import (
    AddOutcome,
    AddResult,
    ContactView,
    InvalidLinkError,
    NoPendingRequestError,
)
from source.application.use_cases.identity import (
    AlreadyRegisteredError,
    NotRegisteredError,
    WeakPasswordError,
)
from source.application.use_cases.send_message import (
    ContactNotActiveError,
    UnknownContactError,
    UnknownMessageError,
)
from source.domain.canonical import (
    FormatError,
    b64d,
    b64e,
    canonical_json,
    is_int,
    parse_json_object,
    require_keys,
)
from source.domain.contacts import Contact, ContactState
from source.domain.envelope import Envelope, MessageKind
from source.domain.identifiers import Alias, ConversationId, MessageId, UserId
from source.domain.messages import OutgoingMessage
from source.domain.node_replies import MAX_RESULT_BYTES
from source.domain.outgoing_status import OutgoingStatus

__all__ = [
    "ANSWER_MARGIN_MS",
    "CONTROL_FORMAT",
    "ERRORS",
    "MAX_ARGS_BYTES",
    "MAX_WAIT_MS",
    "OPERATIONS",
    "Answer",
    "ClientErrorKind",
    "Operation",
    "encode_error",
    "fit_history",
]

CONTROL_FORMAT = 1

# How long ONE ``wait_for_change`` call may last. The server closes a
# connection that sends nothing for IDLE_TIMEOUT_S, counted from the request,
# even with a call still running; the caller reuses it for CLIENT_IDLE_S,
# counted from the answer. A call that lasts less than the difference never
# meets that close. Half of it is the wait on the device (MAX_WAIT_MS), half
# the margin the caller gives the answer to arrive (ANSWER_MARGIN_MS): with
# no margin, a wait that ends without changes would always be given up just
# before its answer came. A longer wait is made of several calls in a row
# (``TcpRemoteClient.wait_for_change``).
_WAIT_CALL_MS = int((IDLE_TIMEOUT_S - CLIENT_IDLE_S) * 1000)
MAX_WAIT_MS = _WAIT_CALL_MS // 2
ANSWER_MARGIN_MS = _WAIT_CALL_MS - MAX_WAIT_MS

# ``args`` travel in base64 inside the request frame, as a result does inside
# its response: the same room.
MAX_ARGS_BYTES = MAX_RESULT_BYTES


# errors
@dataclass(frozen=True)
class ClientErrorKind:
    """One exception of the client that travels by name."""

    name: str
    exception: type[Exception]


# Order matters: a subclass before its base (WeakPasswordError and
# InvalidLinkError are ValueErrors too), the plain ValueError last.
ERRORS: tuple[ClientErrorKind, ...] = (
    ClientErrorKind("wrong_password", WrongPasswordError),
    ClientErrorKind("weak_password", WeakPasswordError),
    ClientErrorKind("already_registered", AlreadyRegisteredError),
    ClientErrorKind("not_registered", NotRegisteredError),
    ClientErrorKind("invalid_link", InvalidLinkError),
    ClientErrorKind("no_pending_request", NoPendingRequestError),
    ClientErrorKind("unknown_contact", UnknownContactError),
    ClientErrorKind("contact_not_active", ContactNotActiveError),
    ClientErrorKind("unknown_message", UnknownMessageError),
    ClientErrorKind("not_logged_in", NotLoggedInError),
    ClientErrorKind("store", StoreError),
    ClientErrorKind("invalid", ValueError),
)
_ERROR_BY_NAME = {kind.name: kind for kind in ERRORS}


def encode_error(exc: Exception) -> bytes | None:
    """The answer that carries ``exc`` to the caller; None if it does not travel."""
    for kind in ERRORS:
        if isinstance(exc, kind.exception):
            error = {"name": kind.name, "message": str(exc)}
            return canonical_json({"v": CONTROL_FORMAT, "error": error})
    return None


def _error_in(value: Any) -> Exception:
    obj = _object_in(value, {"name", "message"})
    kind = _ERROR_BY_NAME.get(_text_in(obj["name"]))
    if kind is None:
        raise FormatError("unknown error name")
    return kind.exception(_text_in(obj["message"]))


# values
@dataclass(frozen=True)
class Codec:
    """How one value is written as JSON, and strictly read back.

    ``too_long`` is the error the client gives for an argument of this kind
    that is far too long: the caller raises it for an argument that would not
    fit in a frame, without sending it.
    """

    write: Callable[[Any], Any]
    read: Callable[[Any], Any]
    too_long: type[Exception] = ValueError


def _text_in(value: Any) -> str:
    if not isinstance(value, str):
        raise FormatError("expected text")
    return value


def _int_in(value: Any, minimum: int = 0) -> int:
    if not is_int(value) or value < minimum:
        raise FormatError(f"expected an integer of at least {minimum}")
    return int(value)


def _bool_in(value: Any) -> bool:
    if not isinstance(value, bool):
        raise FormatError("expected true or false")
    return value


def _list_in(value: Any) -> list[Any]:
    if not isinstance(value, list):
        raise FormatError("expected a list")
    return value


def _object_in(value: Any, keys: set[str]) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise FormatError("expected an object")
    require_keys(value, keys)
    return value


def _none_in(value: Any) -> None:
    if value is not None:
        raise FormatError("expected null")


def _same(value: Any) -> Any:
    return value


def _profile_out(profile: Profile) -> dict[str, Any]:
    return {
        "user": profile.user_id.value,
        "alias": profile.alias.value,
        "fingerprint": profile.fingerprint,
        "link": profile.link,
    }


def _profile_in(value: Any) -> Profile:
    obj = _object_in(value, {"user", "alias", "fingerprint", "link"})
    return Profile(
        user_id=UserId(_text_in(obj["user"])),
        alias=Alias(_text_in(obj["alias"])),
        fingerprint=_text_in(obj["fingerprint"]),
        link=_text_in(obj["link"]),
    )


def _contact_out(contact: Contact) -> dict[str, Any]:
    return {
        "user": contact.user_id.value,
        "pk": b64e(contact.public_key),
        "alias": contact.alias.value,
        "state": contact.state.value,
        "created_at_ms": contact.created_at_ms,
    }


def _contact_in(value: Any) -> Contact:
    obj = _object_in(value, {"user", "pk", "alias", "state", "created_at_ms"})
    return Contact(
        user_id=UserId(_text_in(obj["user"])),
        public_key=b64d(obj["pk"]),
        alias=Alias(_text_in(obj["alias"])),
        state=ContactState(_text_in(obj["state"])),
        created_at_ms=_int_in(obj["created_at_ms"]),
    )


def _view_out(view: ContactView) -> dict[str, Any]:
    return {
        "contact": _contact_out(view.contact),
        "fingerprint": view.fingerprint,
        "look_alikes": [_contact_out(c) for c in view.look_alikes],
    }


def _view_in(value: Any) -> ContactView:
    obj = _object_in(value, {"contact", "fingerprint", "look_alikes"})
    return ContactView(
        contact=_contact_in(obj["contact"]),
        fingerprint=_text_in(obj["fingerprint"]),
        look_alikes=tuple(_contact_in(c) for c in _list_in(obj["look_alikes"])),
    )


def _add_result_out(result: AddResult) -> dict[str, Any]:
    return {"outcome": result.outcome.value, "view": _view_out(result.view)}


def _add_result_in(value: Any) -> AddResult:
    obj = _object_in(value, {"outcome", "view"})
    return AddResult(
        outcome=AddOutcome(_text_in(obj["outcome"])), view=_view_in(obj["view"])
    )


_OUTGOING_KEYS = {
    "envelope",
    "conv",
    "seq",
    "kind",
    "body",
    "sent_at_ms",
    "lamport",
    "status",
    "attempts",
    "next_attempt_at_ms",
}


def _outgoing_out(message: OutgoingMessage) -> dict[str, Any]:
    return {
        "envelope": b64e(message.envelope.to_bytes()),
        "conv": message.conversation_id.value,
        "seq": message.seq,
        "kind": message.kind.value,
        "body": message.body,
        "sent_at_ms": message.sent_at_ms,
        "lamport": message.lamport,
        "status": message.status.value,
        "attempts": message.attempts,
        "next_attempt_at_ms": message.next_attempt_at_ms,
    }


def _outgoing_in(value: Any) -> OutgoingMessage:
    obj = _object_in(value, _OUTGOING_KEYS)
    retry = obj["next_attempt_at_ms"]
    return OutgoingMessage(
        envelope=Envelope.from_bytes(b64d(obj["envelope"])),
        conversation_id=ConversationId(_text_in(obj["conv"])),
        seq=_int_in(obj["seq"]),
        kind=MessageKind(_text_in(obj["kind"])),
        body=_text_in(obj["body"]),
        sent_at_ms=_int_in(obj["sent_at_ms"]),
        lamport=_int_in(obj["lamport"]),
        status=OutgoingStatus(_text_in(obj["status"])),
        attempts=_int_in(obj["attempts"]),
        next_attempt_at_ms=None if retry is None else _int_in(retry),
    )


def _entry_out(entry: HistoryEntry) -> dict[str, Any]:
    return {
        "kind": entry.kind.value,
        "seq": entry.seq,
        "sent_at_ms": entry.sent_at_ms,
        "lamport": entry.lamport,
        "body": entry.body,
        "status": None if entry.status is None else entry.status.value,
        "msg": None if entry.message_id is None else entry.message_id.value,
    }


def _entry_in(value: Any) -> HistoryEntry:
    obj = _object_in(
        value, {"kind", "seq", "sent_at_ms", "lamport", "body", "status", "msg"}
    )
    status, msg = obj["status"], obj["msg"]
    return HistoryEntry(
        kind=EntryKind(_text_in(obj["kind"])),
        seq=_int_in(obj["seq"]),
        sent_at_ms=_int_in(obj["sent_at_ms"]),
        lamport=_int_in(obj["lamport"]),
        body=_text_in(obj["body"]),
        status=None if status is None else OutgoingStatus(_text_in(status)),
        message_id=None if msg is None else MessageId(_text_in(msg)),
    )


def _wait_ms_in(value: Any) -> int:
    wait_ms = _int_in(value)
    if wait_ms > MAX_WAIT_MS:
        raise FormatError(f"a wait is at most {MAX_WAIT_MS} ms")
    return wait_ms


def _many(codec: Codec) -> Codec:
    return Codec(
        write=lambda values: [codec.write(v) for v in values],
        read=lambda value: [codec.read(v) for v in _list_in(value)],
    )


def _optional(codec: Codec) -> Codec:
    return Codec(
        write=lambda value: None if value is None else codec.write(value),
        read=lambda value: None if value is None else codec.read(value),
    )


NOTHING = Codec(write=lambda _value: None, read=_none_in)
BOOL = Codec(write=_same, read=_bool_in)
TEXT = Codec(write=_same, read=_text_in)
NEW_PASSWORD = Codec(write=_same, read=_text_in, too_long=WeakPasswordError)
PASSWORD = Codec(write=_same, read=_text_in, too_long=WrongPasswordError)
LINK = Codec(write=_same, read=_text_in, too_long=InvalidLinkError)
COUNT = Codec(write=_same, read=_int_in)
USER = Codec(write=lambda user: user.value, read=lambda v: UserId(_text_in(v)))
MESSAGE = Codec(
    write=lambda message: message.value, read=lambda v: MessageId(_text_in(v))
)
STATE = Codec(write=lambda state: state.value, read=lambda v: ContactState(_text_in(v)))
PROFILE = Codec(write=_profile_out, read=_profile_in)
VIEW = Codec(write=_view_out, read=_view_in)
ADD_RESULT = Codec(write=_add_result_out, read=_add_result_in)
OUTGOING = Codec(write=_outgoing_out, read=_outgoing_in)
ENTRY = Codec(write=_entry_out, read=_entry_in)
VERSION = Codec(write=_same, read=lambda v: _int_in(v, minimum=-1))
WAIT_MS = Codec(write=_same, read=_wait_ms_in)


def _strict(read: Callable[[Any], Any], value: Any) -> Any:
    """``read(value)``, with any invalid value reported as a ``FormatError``.

    Reading a value can fail in two ways. Our readers (``_text_in``,
    ``_object_in``...) raise ``FormatError``; the domain types they build
    (``UserId``, ``ContactState``, ``Envelope.from_bytes``...) raise a plain
    ``ValueError``, as they do anywhere else. Here both mean the same: the
    bytes that arrived are not valid. This turns the second into the first,
    so whoever reads catches one error and classifies it right: ``malformed``
    on the device (``decode_args``), an unreadable answer in the caller
    (``decode_answer``). Without it, a ``ValueError`` would escape: the
    device would answer ``internal``, and the interface would take it for an
    invalid value typed by the user.
    """
    try:
        return read(value)
    except FormatError:
        raise
    except ValueError as exc:  # an identifier, an enum or an envelope said no
        raise FormatError(str(exc)) from exc


# operations
@dataclass(frozen=True)
class Answer:
    """What a method answered: its value, or the client's error to raise."""

    value: Any = None
    error: Exception | None = None


@dataclass(frozen=True)
class Operation:
    """One ``ClientApi`` method over RPC.

    ``args`` names the keys of the arguments object, in the order the method
    takes them, each with its codec; ``result`` is the codec of its value.
    """

    name: str
    args: tuple[tuple[str, Codec], ...]
    result: Codec

    def encode_args(self, *values: Any) -> bytes:
        """The ``args`` bytes of a call with ``values``.

        Raises:
            TypeError: the wrong number of values (a bug of the caller).
            Exception: arguments that would not fit in a frame raise the
                ``too_long`` error of the longest one, the error the client
                gives for such a value; the interfaces react as with a client
                in their own process.
        """
        if len(values) != len(self.args):
            raise TypeError(f"{self.name} takes {len(self.args)} arguments")
        if not self.args:
            return b""
        written = {
            key: codec.write(value)
            for (key, codec), value in zip(self.args, values, strict=True)
        }
        data = canonical_json(written)
        if len(data) > MAX_ARGS_BYTES:
            key, codec = max(
                self.args, key=lambda arg: len(canonical_json({"": written[arg[0]]}))
            )
            raise codec.too_long(f"the {key} is too long")
        return data

    def decode_args(self, data: bytes) -> tuple[Any, ...]:
        """The method's arguments.

        Raises:
            FormatError: not exactly this operation's arguments.
        """
        if not self.args:
            if data:
                raise FormatError(f"{self.name} takes no arguments")
            return ()
        obj = parse_json_object(data, MAX_ARGS_BYTES)
        require_keys(obj, {key for key, _ in self.args})
        values = tuple(_strict(codec.read, obj[key]) for key, codec in self.args)
        _same_bytes(self.encode_args(*values), data)
        return values

    def encode_result(self, value: Any) -> bytes:
        return canonical_json({"v": CONTROL_FORMAT, "value": self.result.write(value)})

    def decode_answer(self, data: bytes) -> Answer:
        """The value, or the client's error, that a ``result`` carries.

        Raises:
            FormatError: not exactly a valid answer of this operation.
        """
        obj = parse_json_object(data, MAX_RESULT_BYTES)
        if set(obj) not in ({"v", "value"}, {"v", "error"}):
            raise FormatError("an answer has v and either value or error")
        if not is_int(obj["v"]) or obj["v"] != CONTROL_FORMAT:
            raise FormatError("unsupported control format")
        if "error" in obj:
            error = _error_in(obj["error"])
            _same_bytes(encode_error(error), data)
            return Answer(error=error)
        value = _strict(self.result.read, obj["value"])
        _same_bytes(self.encode_result(value), data)
        return Answer(value=value)


def _same_bytes(written: bytes | None, data: bytes) -> None:
    """Reading must be exact: what was read writes back to the same bytes."""
    if written != data:
        raise FormatError("not in canonical form")


def _op(name: str, result: Codec, **args: Codec) -> Operation:
    return Operation(name, tuple(args.items()), result)


OPERATIONS: dict[str, Operation] = {
    op.name: op
    for op in (
        # account
        _op("is_registered", BOOL),
        _op("logged_in", BOOL),
        _op("register", PROFILE, alias=TEXT, password=NEW_PASSWORD),
        _op("login", PROFILE, password=PASSWORD),
        _op("logout", NOTHING),
        _op("profile", PROFILE),
        # contacts
        _op("add_contact", ADD_RESULT, link=LINK),
        _op("contacts", _many(VIEW), state=_optional(STATE)),
        _op("pending_requests", _many(VIEW)),
        _op("accept", VIEW, user=USER),
        _op("reject", NOTHING, user=USER),
        _op("remove_contact", BOOL, user=USER),
        # conversations
        _op("send", OUTGOING, to=USER, body=TEXT),
        _op("retry", OUTGOING, message=MESSAGE),
        _op("history", _many(ENTRY), contact=USER, limit=COUNT),
        # network: the interfaces only ask for a round, they never read it
        _op("tick", NOTHING),
        # changes
        _op("wait_for_change", VERSION, after=VERSION, wait_ms=WAIT_MS),
    )
}


def fit_history(entries: list[HistoryEntry]) -> list[HistoryEntry]:
    """The most recent ``entries`` whose ``history`` result fits in one frame.

    ``history`` comes oldest first. When long texts would not all fit, the
    oldest are left out: a screen shows the end of a conversation, and
    nothing is lost, it stays on the device. Reading further back would need
    paging (``history`` from a given point) in every layer: ``ClientApp``,
    ``ClientApi``, this protocol and the interfaces. Not done yet.
    """
    size = len(OPERATIONS["history"].encode_result([]))
    kept = 0
    for entry in reversed(entries):
        size += len(canonical_json(_entry_out(entry))) + 1  # and a comma
        if size > MAX_RESULT_BYTES:
            break
        kept += 1
    return entries[len(entries) - kept :]
