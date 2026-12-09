"""Tests for the signed acknowledgement of a direct delivery (pure domain).

Whether an acknowledgement confirms a delivery, signature included, is tested
with ``check_direct_ack`` in the application layer.
"""

import json
from dataclasses import replace
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from source.adapters.memory.crypto import FakeCrypto
from source.domain.canonical import FormatError
from source.domain.direct_ack import DirectAck
from source.domain.directory import signing_bytes as directory_signing_bytes
from source.domain.identifiers import MessageId
from tests.support.builders import BOB, CARLA, Person, signed_by, signed_record

NOW = 1_700_000_000_000
crypto = FakeCrypto()
MESSAGE = MessageId("ab" * 16)


def ack_by(person: Person, message_id: MessageId = MESSAGE) -> DirectAck:
    return DirectAck.build(
        message_id=message_id, public_key=person.keys.public_key, sign=signed_by(person)
    )


# ---------------- building ----------------
def test_build_derives_the_receiver_from_the_key() -> None:
    ack = ack_by(BOB)
    assert ack.receiver == BOB.user_id and ack.identity_matches()


def test_build_signs_the_signing_bytes() -> None:
    ack = ack_by(BOB)
    assert crypto.verify(BOB.keys.public_key, ack.signing_bytes(), ack.signature)


def test_a_key_that_is_not_the_receivers_breaks_the_identity() -> None:
    assert not replace(ack_by(BOB), public_key=CARLA.keys.public_key).identity_matches()


def test_ack_signatures_cannot_be_confused_with_directory_signatures() -> None:
    ack = ack_by(BOB)
    record = signed_record(BOB, NOW)
    assert ack.signing_bytes().startswith(b"mensajeria/direct-ack/v1\0")
    assert not directory_signing_bytes(record).startswith(b"mensajeria/direct-ack/")
    assert not crypto.verify(BOB.keys.public_key, ack.signing_bytes(), record.signature)


# ---------------- shape ----------------
@pytest.mark.parametrize(
    "changes",
    [
        {"version": 2},
        {"version": True},
        {"message_id": "ab" * 16},
        {"receiver": "a-plain-string"},
        {"public_key": b""},
        {"public_key": b"k" * 257},
        {"public_key": "not bytes"},
        {"signature": b""},
        {"signature": "not bytes"},
    ],
)
def test_malformed_acks_are_rejected(changes: dict[str, Any]) -> None:
    with pytest.raises(FormatError):
        replace(ack_by(BOB), **changes)


# ---------------- wire format ----------------
@given(raw=st.binary(min_size=16, max_size=16))
def test_round_trip(raw: bytes) -> None:
    ack = ack_by(BOB, MessageId(raw.hex()))
    assert DirectAck.from_bytes(ack.to_bytes()) == ack


@pytest.mark.parametrize(
    "mutate",
    [
        lambda o: o.pop("sig"),
        lambda o: o.update(extra=1),
        lambda o: o.update(v=2),
        lambda o: o.update(msg="nope"),
        lambda o: o.update(to="nope"),
        lambda o: o.update(pk="not base64!"),
        lambda o: o.update(sig=""),
    ],
)
def test_from_bytes_rejects_anything_inexact(mutate: Any) -> None:
    obj = json.loads(ack_by(BOB).to_bytes())
    mutate(obj)
    with pytest.raises(FormatError):
        DirectAck.from_bytes(json.dumps(obj).encode())


@pytest.mark.parametrize("data", [b"", b"\xff", b"[]", b"x" * 10_000])
def test_from_bytes_rejects_garbage(data: bytes) -> None:
    with pytest.raises(FormatError):
        DirectAck.from_bytes(data)
