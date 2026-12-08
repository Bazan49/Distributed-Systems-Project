"""Tests for ``check_direct_ack``: when a direct send counts as delivered."""

from dataclasses import replace

from hypothesis import given
from hypothesis import strategies as st

from source.adapters.memory.crypto import FakeCrypto
from source.application.use_cases.direct_ack import check_direct_ack
from source.domain.canonical import FormatError
from source.domain.direct_ack import DirectAck
from source.domain.identifiers import MessageId
from tests.support.builders import BOB, CARLA, Person, signed_by

crypto = FakeCrypto()
MESSAGE = MessageId("ab" * 16)
OTHER_MESSAGE = MessageId("cd" * 16)


def ack_by(person: Person, message_id: MessageId = MESSAGE) -> DirectAck:
    return DirectAck.build(
        message_id=message_id, public_key=person.keys.public_key, sign=signed_by(person)
    )


def confirms(
    ack: DirectAck, person: Person = BOB, message_id: MessageId = MESSAGE
) -> bool:
    return check_direct_ack(
        ack, message_id=message_id, receiver=person.user_id, crypto=crypto
    )


def test_the_receivers_ack_of_the_sent_message_confirms_it() -> None:
    assert confirms(ack_by(BOB))


def test_an_ack_of_another_message_does_not_confirm() -> None:
    assert not confirms(ack_by(BOB, OTHER_MESSAGE))


def test_an_ack_by_someone_else_does_not_confirm() -> None:
    """Whoever answers at the endpoint cannot claim delivery for the receiver."""
    assert not confirms(ack_by(CARLA))


def test_someone_else_cannot_sign_in_the_receivers_name() -> None:
    forged = DirectAck.build(
        message_id=MESSAGE, public_key=BOB.keys.public_key, sign=signed_by(CARLA)
    )
    assert not confirms(forged)


def test_an_ack_with_a_key_that_is_not_the_receivers_does_not_confirm() -> None:
    assert not confirms(replace(ack_by(BOB), public_key=CARLA.keys.public_key))


def test_an_ack_moved_to_another_message_does_not_confirm() -> None:
    moved = replace(ack_by(BOB), message_id=OTHER_MESSAGE)
    assert not confirms(moved, message_id=OTHER_MESSAGE)


@given(raw=st.binary(min_size=16, max_size=16))
def test_an_ack_still_confirms_after_crossing_the_wire(raw: bytes) -> None:
    ack = ack_by(BOB, MessageId(raw.hex()))
    assert confirms(DirectAck.from_bytes(ack.to_bytes()), message_id=ack.message_id)


def test_every_altered_byte_is_rejected() -> None:
    """Changing any byte either breaks the format or stops confirming."""
    data = ack_by(BOB).to_bytes()
    for i in range(len(data)):
        altered = data[:i] + bytes([data[i] ^ 0x01]) + data[i + 1 :]
        try:
            ack = DirectAck.from_bytes(altered)
        except FormatError:
            continue
        assert not confirms(ack)
