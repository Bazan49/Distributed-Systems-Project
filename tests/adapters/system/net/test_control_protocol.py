"""The control protocol's formats: values come back equal, and reading is strict."""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest

from source.adapters.cli.client_api import ClientApi
from source.adapters.system.net.control_protocol import (
    ANSWER_MARGIN_MS,
    ERRORS,
    MAX_WAIT_MS,
    OPERATIONS,
    encode_error,
    fit_history,
)
from source.adapters.system.net.framing import IDLE_TIMEOUT_S
from source.adapters.system.net.rpc import CLIENT_IDLE_S
from source.application.ports.errors import (
    CorruptedStoreError,
    DecryptionError,
    WrongPasswordError,
)
from source.application.use_cases.client_app import EntryKind, HistoryEntry
from source.application.use_cases.contacts import InvalidLinkError
from source.application.use_cases.identity import WeakPasswordError
from source.domain.canonical import FormatError, canonical_json
from source.domain.contacts import ContactState
from source.domain.identifiers import MessageId, UserId
from source.domain.node_replies import MAX_RESULT_BYTES
from source.domain.outgoing_status import OutgoingStatus
from tests.adapters.cli.support import World, befriend


def round_trip(name: str, value: Any) -> Any:
    op = OPERATIONS[name]
    answer = op.decode_answer(op.encode_result(value))
    assert answer.error is None
    return answer.value


def test_there_is_one_operation_per_method_of_the_client_api() -> None:
    methods = {name for name in vars(ClientApi) if not name.startswith("_")}
    assert set(OPERATIONS) == methods


def test_a_wait_and_its_margin_end_before_the_server_closes_an_idle_connection() -> (
    None
):
    assert MAX_WAIT_MS > 0
    assert ANSWER_MARGIN_MS > 0
    assert MAX_WAIT_MS + ANSWER_MARGIN_MS <= (IDLE_TIMEOUT_S - CLIENT_IDLE_S) * 1000


# ---------------- results ----------------
def test_every_result_of_a_real_client_comes_back_equal() -> None:
    world = World()
    alice, bob, carol = world.user("Alice"), world.user("Bob"), world.user("Carol")
    befriend(alice, bob)
    bob_id = bob.profile().user_id
    sent = alice.send(bob_id, "hola, Bob ñ ✓")
    bob.send(alice.profile().user_id, "hola")
    added = alice.add_contact(carol.profile().link)

    assert round_trip("profile", alice.profile()) == alice.profile()
    assert round_trip("add_contact", added) == added
    for state in (None, ContactState.ACTIVE, ContactState.OUTGOING_REQUEST):
        views = alice.contacts(state)
        assert round_trip("contacts", views) == views
    pending = carol.pending_requests()
    assert pending and round_trip("pending_requests", pending) == pending
    assert round_trip("send", sent) == sent
    retried = dataclasses.replace(sent, attempts=2, next_attempt_at_ms=12_345)
    assert round_trip("send", retried) == retried
    assert round_trip("retry", retried) == retried
    history = alice.history(bob_id)
    assert len(history) == 2 and round_trip("history", history) == history
    for value in (True, False):
        assert round_trip("is_registered", value) is value
    assert round_trip("wait_for_change", 7) == 7
    assert round_trip("logout", None) is None


def test_a_round_report_does_not_travel() -> None:
    alice = World().user("Alice")
    assert round_trip("tick", alice.tick()) is None


@pytest.mark.parametrize(
    ("name", "data"),
    [
        ("logged_in", b'{"v":1,"value":1}'),  # not a bool
        ("logged_in", b'{"v":2,"value":true}'),  # another format
        ("logged_in", b'{"value":true}'),
        ("logged_in", b'{"extra":0,"v":1,"value":true}'),
        ("logged_in", b'{"v":true,"value":true}'),
        ("logout", b'{"v":1,"value":false}'),
        ("wait_for_change", b'{"v":1,"value":true}'),  # a bool is not an int
        ("wait_for_change", b'{"v":1,"value":-2}'),
        ("contacts", b'{"v":1,"value":{}}'),
        ("profile", b'{"v":1,"value":{"user":"x"}}'),
        ("profile", b'{"v":1,"value":[]}'),
        ("profile", b"not json"),
        ("logged_in", b'{"error":{"message":"","name":"store"},"v":1,"value":true}'),
        ("logged_in", b'{"error":{"message":"x","name":"mystery"},"v":1}'),
        ("logged_in", b'{"error":{"message":5,"name":"store"},"v":1}'),
        ("logged_in", b'{"error":{"name":"store"},"v":1}'),
        ("logged_in", b'{"error":"store","v":1}'),
        # valid JSON, but not the canonical bytes
        ("logged_in", b'{"value":true,"v":1}'),
        ("logged_in", b'{"v":1, "value":true}'),
        ("logged_in", b'{"v":1,"value":true}\n'),
        ("wait_for_change", b'{"v":1,"value":-0}'),  # reads as 0
        ("logged_in", b'{"error":{"name":"store","message":"x"},"v":1}'),
        ("logged_in", b'{"error":{"message":"\\u0078","name":"store"},"v":1}'),
    ],
)
def test_a_result_that_is_not_exactly_valid_is_rejected(name: str, data: bytes) -> None:
    with pytest.raises(FormatError):
        OPERATIONS[name].decode_answer(data)


def test_an_invalid_identifier_in_a_result_is_a_format_error() -> None:
    alice = World().user("Alice")
    encoded = OPERATIONS["profile"].encode_result(alice.profile())
    broken = encoded.replace(alice.profile().user_id.value.encode(), b"not-an-id")
    with pytest.raises(FormatError):
        OPERATIONS["profile"].decode_answer(broken)


# ---------------- arguments ----------------
def test_the_arguments_come_back_equal() -> None:
    alice = World().user("Alice")
    user = alice.profile().user_id
    cases: list[tuple[str, tuple[Any, ...]]] = [
        ("register", ("Alice", "contraseña larga")),
        ("contacts", (None,)),
        ("contacts", (ContactState.INCOMING_REQUEST,)),
        ("accept", (user,)),
        ("send", (user, "hola")),
        ("retry", (MessageId("ab" * 16),)),
        ("history", (user, 50)),
        ("wait_for_change", (-1, MAX_WAIT_MS)),
        ("profile", ()),
    ]
    for name, args in cases:
        op = OPERATIONS[name]
        assert op.decode_args(op.encode_args(*args)) == args


def test_an_operation_without_arguments_sends_nothing() -> None:
    assert OPERATIONS["tick"].encode_args() == b""


def test_the_wrong_number_of_arguments_is_a_bug_of_the_caller() -> None:
    with pytest.raises(TypeError):
        OPERATIONS["login"].encode_args()


@pytest.mark.parametrize(
    ("name", "args"),
    [
        ("login", {"password": 5}),
        ("login", {}),
        ("login", {"password": "x", "extra": 1}),
        ("history", {"contact": "x", "limit": 5}),  # not a user id
        ("retry", {"message": "x"}),  # not a message id
        ("retry", {"message": 5}),
        ("contacts", {"state": "friend"}),
        ("wait_for_change", {"after": -1, "wait_ms": MAX_WAIT_MS + 1}),
        ("wait_for_change", {"after": -1, "wait_ms": True}),
    ],
)
def test_arguments_that_are_not_exactly_valid_are_rejected(
    name: str, args: dict[str, Any]
) -> None:
    with pytest.raises(FormatError):
        OPERATIONS[name].decode_args(canonical_json(args))


@pytest.mark.parametrize(
    "data",
    [
        b'{ "password":"pw"}',
        b'{"password" : "pw"}',
        b'{"password":"\\u0070w"}',
        b'{"password":"pw"}\n',
    ],
)
def test_arguments_that_are_not_the_canonical_bytes_are_rejected(data: bytes) -> None:
    assert OPERATIONS["login"].decode_args(b'{"password":"pw"}') == ("pw",)
    with pytest.raises(FormatError):
        OPERATIONS["login"].decode_args(data)


def test_arguments_in_another_key_order_are_rejected() -> None:
    with pytest.raises(FormatError):
        OPERATIONS["register"].decode_args(b'{"password":"long enough","alias":"A"}')


def test_arguments_for_an_operation_without_them_are_rejected() -> None:
    with pytest.raises(FormatError):
        OPERATIONS["profile"].decode_args(b"{}")


# ---------------- errors ----------------
def test_every_error_kind_travels_as_its_own_class_with_its_text() -> None:
    for kind in ERRORS:
        data = encode_error(kind.exception("why"))
        assert data is not None
        error = OPERATIONS["login"].decode_answer(data).error
        assert type(error) is kind.exception and str(error) == "why"


def test_an_error_travels_inside_the_result_by_its_name() -> None:
    assert encode_error(InvalidLinkError("this is your own contact link")) == (
        canonical_json(
            {
                "v": 1,
                "error": {
                    "name": "invalid_link",
                    "message": "this is your own contact link",
                },
            }
        )
    )


def test_a_long_text_arrives_whole() -> None:
    text = "x" * 1_000  # an RPC error message would be cut at 200
    data = encode_error(ValueError(text))
    assert data is not None
    assert str(OPERATIONS["send"].decode_answer(data).error) == text


def test_a_subclass_travels_as_the_class_the_interfaces_know() -> None:
    for exc, name in [
        (CorruptedStoreError("bad"), "store"),
        (WeakPasswordError("short"), "weak_password"),  # not "invalid"
        (InvalidLinkError("own"), "invalid_link"),
    ]:
        assert f'"name":"{name}"'.encode() in (encode_error(exc) or b"")


def test_other_errors_do_not_travel() -> None:
    assert encode_error(RuntimeError("bug")) is None
    assert encode_error(DecryptionError("no")) is None


# ---------------- what fits in a frame ----------------
def sent(body: str) -> HistoryEntry:
    return HistoryEntry(
        kind=EntryKind.SENT,
        seq=1,
        sent_at_ms=1,
        lamport=1,
        body=body,
        status=OutgoingStatus.DELIVERED,
        message_id=MessageId("ab" * 16),
    )


def test_a_history_that_fits_is_sent_whole() -> None:
    entries = [sent(f"hola {i}") for i in range(500)]
    assert fit_history(entries) == entries


def test_a_history_that_does_not_fit_keeps_the_most_recent_entries() -> None:
    entries = [sent(f"{i}" + "ñ" * 8_000) for i in range(40)]  # ~48 KB each
    fitted = fit_history(entries)
    assert 0 < len(fitted) < len(entries)
    assert fitted == entries[-len(fitted) :]
    history = OPERATIONS["history"]
    assert len(history.encode_result(fitted)) <= MAX_RESULT_BYTES
    one_more = entries[-len(fitted) - 1 :]
    assert len(history.encode_result(one_more)) > MAX_RESULT_BYTES


HUGE = "x" * MAX_RESULT_BYTES


@pytest.mark.parametrize(
    ("name", "args", "error"),
    [
        ("register", (HUGE, "a long password"), ValueError),
        ("register", ("Ana", HUGE), WeakPasswordError),
        ("login", (HUGE,), WrongPasswordError),
        ("add_contact", (HUGE,), InvalidLinkError),
        ("send", (UserId("a" * 64), HUGE), ValueError),
    ],
)
def test_arguments_that_would_not_fit_raise_the_error_of_the_client(
    name: str, args: tuple[Any, ...], error: type[Exception]
) -> None:
    with pytest.raises(error) as raised:
        OPERATIONS[name].encode_args(*args)
    assert type(raised.value) is error


def test_the_longest_arguments_that_fit_are_sent_and_read() -> None:
    login = OPERATIONS["login"]
    password = "x" * (MAX_RESULT_BYTES - len(login.encode_args("")))
    assert login.decode_args(login.encode_args(password)) == (password,)
    with pytest.raises(WrongPasswordError):
        login.encode_args(password + "x")
