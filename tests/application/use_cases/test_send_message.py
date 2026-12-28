"""Tests for the send-message use case."""

from __future__ import annotations

from dataclasses import replace

import pytest

from source.adapters.memory.clock import ManualClock
from source.adapters.memory.crypto import FakeCrypto
from source.adapters.memory.local_store import MemoryLocalStore
from source.application.ports.crypto import CryptoPort
from source.application.ports.errors import AlreadyExistsError, DecryptionError
from source.application.use_cases.identity import UnlockedIdentity
from source.application.use_cases.send_message import (
    ContactNotActiveError,
    SendMessageService,
    UnknownContactError,
    UnknownMessageError,
)
from source.domain.canonical import FormatError
from source.domain.contacts import Contact, ContactState
from source.domain.envelope import (
    MAX_BODY_BYTES,
    MAX_LAMPORT,
    Envelope,
    MessageContent,
    MessageKind,
)
from source.domain.identifiers import Alias, ConversationId, MessageId, UserId
from source.domain.messages import OutgoingMessage
from source.domain.outgoing_status import OutgoingStatus
from tests.support.builders import (
    ALICE,
    BOB,
    CARLA,
    Person,
    conversation_of,
    make_contact,
    make_identity,
    make_received,
)

WITH_BOB = conversation_of(ALICE, BOB)


def session_of(person: Person) -> UnlockedIdentity:
    return UnlockedIdentity(make_identity(person), person.keys.private_key)


def open_as_receiver(
    crypto: CryptoPort,
    envelope: Envelope,
    sender_public_key: bytes,
    receiver_private_key: bytes,
) -> MessageContent:
    """What the receiving side does with an envelope it was handed."""
    assert crypto.verify(
        sender_public_key, envelope.signing_bytes(), envelope.signature
    )
    content = MessageContent.from_bytes(
        crypto.decrypt(receiver_private_key, envelope.ciphertext)
    )
    envelope.ensure_content_matches(content)
    return content


class RacingStore(MemoryLocalStore):
    """Another sender used the next seq between our read and our write."""

    def last_outgoing_seq(self, conversation_id: ConversationId) -> int:
        return 0


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
def store() -> MemoryLocalStore:
    store = MemoryLocalStore()
    store.save_contact(make_contact(BOB, state=ContactState.ACTIVE))
    return store


@pytest.fixture
def crypto() -> FakeCrypto:
    return FakeCrypto()


@pytest.fixture
def service(
    crypto: FakeCrypto, store: MemoryLocalStore, clock: ManualClock
) -> SendMessageService:
    return SendMessageService(crypto, store, clock)


ALICE_SESSION = session_of(ALICE)


# ---------------- the message that is queued ----------------


def test_a_text_is_queued_ready_to_be_delivered(
    service: SendMessageService, store: MemoryLocalStore, clock: ManualClock
) -> None:
    message = service.send_text(ALICE_SESSION, BOB.user_id, "hola")

    assert message.kind is MessageKind.TEXT
    assert message.body == "hola"
    assert message.conversation_id == WITH_BOB
    assert message.seq == 1
    assert message.sent_at_ms == clock.now_ms()
    assert message.status is OutgoingStatus.QUEUED
    assert message.attempts == 0
    assert message.next_attempt_at_ms is None
    assert store.get_outgoing(message.message_id) == message
    assert store.list_due_outgoing(clock.now_ms()) == [message]


def test_the_envelope_names_sender_and_receiver(service: SendMessageService) -> None:
    envelope = service.send_text(ALICE_SESSION, BOB.user_id, "hola").envelope

    assert envelope.sender == ALICE.user_id
    assert envelope.receiver == BOB.user_id


def test_seq_counts_up_per_conversation(
    service: SendMessageService, store: MemoryLocalStore
) -> None:
    store.save_contact(make_contact(CARLA, state=ContactState.ACTIVE))

    to_bob = [
        service.send_text(ALICE_SESSION, BOB.user_id, f"b{i}").seq for i in range(3)
    ]
    to_carla = service.send_text(ALICE_SESSION, CARLA.user_id, "c").seq

    assert to_bob == [1, 2, 3]
    assert to_carla == 1


def test_every_message_gets_its_own_id(service: SendMessageService) -> None:
    ids = {
        service.send_text(ALICE_SESSION, BOB.user_id, "x").message_id for _ in range(20)
    }
    assert len(ids) == 20


def test_the_same_text_twice_gives_two_different_envelopes(
    service: SendMessageService,
) -> None:
    first = service.send_text(ALICE_SESSION, BOB.user_id, "same")
    second = service.send_text(ALICE_SESSION, BOB.user_id, "same")
    assert first.envelope.ciphertext != second.envelope.ciphertext


# ---------------- the receiver can verify and decrypt it ----------------


def test_the_receiver_verifies_and_decrypts_the_envelope(
    service: SendMessageService, crypto: FakeCrypto, clock: ManualClock
) -> None:
    message = service.send_text(ALICE_SESSION, BOB.user_id, "¿nos vemos mañana?")

    content = open_as_receiver(
        crypto, message.envelope, ALICE.keys.public_key, BOB.keys.private_key
    )

    assert content == MessageContent(
        MessageKind.TEXT, WITH_BOB, 1, clock.now_ms(), "¿nos vemos mañana?", 1
    )


def test_nobody_else_can_decrypt_it(
    service: SendMessageService, crypto: FakeCrypto
) -> None:
    envelope = service.send_text(ALICE_SESSION, BOB.user_id, "secreto").envelope
    with pytest.raises(DecryptionError):
        crypto.decrypt(CARLA.keys.private_key, envelope.ciphertext)


def test_the_signature_is_the_senders_and_covers_the_ciphertext(
    service: SendMessageService, crypto: FakeCrypto
) -> None:
    envelope = service.send_text(ALICE_SESSION, BOB.user_id, "firmado").envelope
    signed = envelope.signing_bytes()

    assert crypto.verify(ALICE.keys.public_key, signed, envelope.signature)
    assert not crypto.verify(CARLA.keys.public_key, signed, envelope.signature)
    tampered = Envelope(
        envelope.message_id,
        envelope.sender,
        envelope.receiver,
        envelope.ciphertext[:-1] + bytes([envelope.ciphertext[-1] ^ 1]),
        envelope.signature,
    )
    assert not crypto.verify(
        ALICE.keys.public_key, tampered.signing_bytes(), envelope.signature
    )


# ---------------- who you can write to ----------------


def test_an_unknown_receiver_is_refused(
    service: SendMessageService, store: MemoryLocalStore
) -> None:
    with pytest.raises(UnknownContactError):
        service.send_text(ALICE_SESSION, CARLA.user_id, "hola")
    assert store.list_outgoing() == []


@pytest.mark.parametrize(
    "state", [ContactState.OUTGOING_REQUEST, ContactState.INCOMING_REQUEST]
)
def test_a_contact_not_yet_accepted_is_refused(
    service: SendMessageService, store: MemoryLocalStore, state: ContactState
) -> None:
    store.save_contact(make_contact(CARLA, state=state))
    with pytest.raises(ContactNotActiveError):
        service.send_text(ALICE_SESSION, CARLA.user_id, "hola")
    assert store.list_outgoing() == []


def test_you_cannot_write_to_yourself(service: SendMessageService) -> None:
    with pytest.raises(ValueError):
        service.send_text(ALICE_SESSION, ALICE.user_id, "hola")


# ---------------- invalid bodies consume nothing ----------------


@pytest.mark.parametrize(
    "body", ["", "x" * (MAX_BODY_BYTES + 1), "ñ" * (MAX_BODY_BYTES // 2 + 1)]
)
def test_an_invalid_body_is_refused_before_anything_is_stored(
    service: SendMessageService, store: MemoryLocalStore, body: str
) -> None:
    with pytest.raises(FormatError):
        service.send_text(ALICE_SESSION, BOB.user_id, body)
    assert store.list_outgoing() == []
    assert store.last_outgoing_seq(WITH_BOB) == 0


def test_a_body_at_the_size_limit_is_accepted(service: SendMessageService) -> None:
    message = service.send_text(ALICE_SESSION, BOB.user_id, "x" * MAX_BODY_BYTES)
    assert len(message.body) == MAX_BODY_BYTES


def test_a_failed_send_does_not_burn_a_seq(service: SendMessageService) -> None:
    with pytest.raises(FormatError):
        service.send_text(ALICE_SESSION, BOB.user_id, "")
    assert service.send_text(ALICE_SESSION, BOB.user_id, "ok").seq == 1


# ---------------- the lower-level queue (used by contact requests) ----------------


def test_queue_sends_contact_messages_before_the_contact_is_active(
    service: SendMessageService, crypto: FakeCrypto
) -> None:
    pending = make_contact(CARLA, state=ContactState.OUTGOING_REQUEST)

    message = service.queue(ALICE_SESSION, pending, MessageKind.CONTACT_REQUEST, "")

    content = open_as_receiver(
        crypto, message.envelope, ALICE.keys.public_key, CARLA.keys.private_key
    )
    assert content.kind is MessageKind.CONTACT_REQUEST


def test_contact_messages_and_text_share_the_seq_space(
    service: SendMessageService,
) -> None:
    bob = make_contact(BOB)
    first = service.queue(ALICE_SESSION, bob, MessageKind.CONTACT_ACCEPT, "")
    second = service.send_text(ALICE_SESSION, BOB.user_id, "hola")
    assert (first.seq, second.seq) == (1, 2)


def test_queue_refuses_a_contact_that_is_yourself(service: SendMessageService) -> None:
    me = make_contact(ALICE)
    with pytest.raises(ValueError):
        service.queue(ALICE_SESSION, me, MessageKind.TEXT, "hola")


def test_queue_checks_its_argument_types(service: SendMessageService) -> None:
    with pytest.raises(TypeError):
        service.queue("session", make_contact(BOB), MessageKind.TEXT, "x")
    with pytest.raises(TypeError):
        service.queue(ALICE_SESSION, BOB.user_id, MessageKind.TEXT, "x")


def test_a_malformed_contact_key_is_refused_and_nothing_is_queued(
    service: SendMessageService, store: MemoryLocalStore
) -> None:
    bad_key = b"not a key"
    contact = Contact(
        UserId.from_public_key(bad_key), bad_key, Alias("Bad"), ContactState.ACTIVE, 0
    )
    with pytest.raises(ValueError):
        service.queue(ALICE_SESSION, contact, MessageKind.TEXT, "hola")
    assert store.list_outgoing() == []


# ---------------- Lamport timestamps ----------------


def test_the_first_message_of_a_conversation_has_timestamp_1(
    service: SendMessageService,
) -> None:
    assert service.send_text(ALICE_SESSION, BOB.user_id, "hola").lamport == 1


def test_each_message_is_stamped_after_everything_before_it(
    service: SendMessageService, crypto: FakeCrypto
) -> None:
    stamps = [
        service.send_text(ALICE_SESSION, BOB.user_id, f"m{i}").lamport for i in range(3)
    ]
    last = service.send_text(ALICE_SESSION, BOB.user_id, "fin")

    assert stamps == [1, 2, 3]
    content = open_as_receiver(
        crypto, last.envelope, ALICE.keys.public_key, BOB.keys.private_key
    )
    assert content.lamport == last.lamport == 4  # what travels is what is stored


def test_a_reply_is_stamped_after_the_message_it_answers(
    service: SendMessageService, store: MemoryLocalStore
) -> None:
    """Bob's clock ran ahead: Alice's answer must still come after his message."""
    service.send_text(ALICE_SESSION, BOB.user_id, "¿qué tal?")
    store.save_incoming_message(make_received(sender=BOB, seq=1, lamport=40))

    assert service.send_text(ALICE_SESSION, BOB.user_id, "bien").lamport == 41


def test_contact_messages_move_the_clock_too(service: SendMessageService) -> None:
    contact = make_contact(CARLA, state=ContactState.OUTGOING_REQUEST)
    service.queue(ALICE_SESSION, contact, MessageKind.CONTACT_REQUEST, "link")

    assert service.queue(ALICE_SESSION, contact, MessageKind.TEXT, "hola").lamport == 2


def test_each_conversation_has_its_own_clock(
    service: SendMessageService, store: MemoryLocalStore
) -> None:
    store.save_contact(make_contact(CARLA, state=ContactState.ACTIVE))
    store.save_incoming_message(make_received(sender=BOB, seq=1, lamport=90))

    assert service.send_text(ALICE_SESSION, CARLA.user_id, "hola").lamport == 1


def test_a_conversation_at_the_timestamp_limit_cannot_go_on(
    service: SendMessageService, store: MemoryLocalStore
) -> None:
    """A peer that sent the largest timestamp blocks only its own conversation."""
    store.save_incoming_message(make_received(sender=BOB, seq=1, lamport=MAX_LAMPORT))
    store.save_contact(make_contact(CARLA, state=ContactState.ACTIVE))

    with pytest.raises(ValueError):
        service.send_text(ALICE_SESSION, BOB.user_id, "hola")
    assert store.list_outgoing() == []
    assert service.send_text(ALICE_SESSION, CARLA.user_id, "hola").lamport == 1


# ---------------- concurrency ----------------


def test_a_seq_taken_meanwhile_is_refused_by_the_store(
    crypto: FakeCrypto, clock: ManualClock
) -> None:
    store = RacingStore()
    store.save_contact(make_contact(BOB))
    service = SendMessageService(crypto, store, clock)
    first = service.send_text(ALICE_SESSION, BOB.user_id, "one")

    with pytest.raises(AlreadyExistsError):
        service.send_text(ALICE_SESSION, BOB.user_id, "two")
    assert store.list_outgoing() == [first]


# ---------------- retrying an expired text ----------------


def expire(store: MemoryLocalStore, message: OutgoingMessage) -> OutgoingMessage:
    """The sender gives up on ``message``, as delivery does after its last attempt."""
    expired = replace(message, status=OutgoingStatus.EXPIRED, attempts=12)
    store.update_outgoing(expired)
    return expired


def test_an_expired_text_goes_back_to_the_queue_exactly_as_it_was(
    service: SendMessageService, store: MemoryLocalStore, clock: ManualClock
) -> None:
    sent = expire(store, service.send_text(ALICE_SESSION, BOB.user_id, "hola"))
    clock.advance(60_000)

    again = service.requeue(sent.message_id)

    # The same envelope (id, seq, bytes): only its delivery state starts over.
    assert again == replace(sent, status=OutgoingStatus.QUEUED, attempts=0)
    assert store.get_outgoing(sent.message_id) == again
    assert store.list_due_outgoing(clock.now_ms()) == [again]


@pytest.mark.parametrize(
    "status",
    [OutgoingStatus.QUEUED, OutgoingStatus.ACCEPTED, OutgoingStatus.DELIVERED],
)
def test_a_text_that_did_not_expire_is_left_as_it_is(
    service: SendMessageService, store: MemoryLocalStore, status: OutgoingStatus
) -> None:
    sent = service.send_text(ALICE_SESSION, BOB.user_id, "hola")
    current = replace(sent, status=status, attempts=3)
    store.update_outgoing(current)

    assert service.requeue(sent.message_id) is None
    assert store.get_outgoing(sent.message_id) == current


def test_retrying_a_message_never_sent_is_refused(service: SendMessageService) -> None:
    with pytest.raises(UnknownMessageError):
        service.requeue(MessageId("ab" * 16))


def test_only_a_text_can_be_retried(
    service: SendMessageService, store: MemoryLocalStore
) -> None:
    request = service.queue(
        ALICE_SESSION,
        make_contact(CARLA, state=ContactState.OUTGOING_REQUEST),
        MessageKind.CONTACT_REQUEST,
        "",
    )
    expire(store, request)
    with pytest.raises(UnknownMessageError):
        service.requeue(request.message_id)


def test_a_text_to_someone_no_longer_a_contact_is_not_retried(
    service: SendMessageService, store: MemoryLocalStore
) -> None:
    sent = expire(store, service.send_text(ALICE_SESSION, BOB.user_id, "hola"))
    store.delete_contact(BOB.user_id)

    with pytest.raises(UnknownContactError):
        service.requeue(sent.message_id)
    assert store.get_outgoing(sent.message_id) == sent


def test_a_text_to_a_contact_not_active_any_more_is_not_retried(
    service: SendMessageService, store: MemoryLocalStore
) -> None:
    sent = expire(store, service.send_text(ALICE_SESSION, BOB.user_id, "hola"))
    store.save_contact(make_contact(BOB, state=ContactState.INCOMING_REQUEST))

    with pytest.raises(ContactNotActiveError):
        service.requeue(sent.message_id)
    assert store.get_outgoing(sent.message_id) == sent
