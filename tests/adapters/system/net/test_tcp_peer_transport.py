"""TcpPeerTransport: direct delivery between devices over real sockets.

Acceptance criterion: it passes the contract of the port (the same
``PeerTransportContract`` as the in-memory and Ray transports), and over it
an acknowledgement signed by someone else does not count as delivered.

Plus what the contract cannot see: the deadline, bytes that are not an
envelope, an answer that is not an acknowledgement, the guard and where the
device is announced.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field

import pytest

from source.adapters.memory.clock import ManualClock
from source.adapters.memory.crypto import FakeCrypto
from source.adapters.memory.local_store import MemoryLocalStore
from source.adapters.system.net.rpc import RpcClient, RpcServer
from source.adapters.system.net.tcp_peer_transport import (
    DELIVER,
    TcpPeerTransport,
    check_hosts,
)
from source.application.use_cases.delivery import DeliveryOutcome, DeliveryService
from source.application.use_cases.identity import UnlockedIdentity
from source.application.use_cases.send_message import SendMessageService
from source.domain.direct_ack import DirectAck
from source.domain.endpoint import Endpoint
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from source.domain.node_replies import ErrorCode
from source.domain.outgoing_status import OutgoingStatus
from tests.contracts.mailbox_store_contract import ALICE, BOB, make_envelope
from tests.contracts.peer_transport_contract import (
    PeerTransportContract,
    TransportFactory,
    acknowledging,
)
from tests.support import builders

TIMEOUT_MS = 2_000


@pytest.fixture
def transports() -> Iterator[list[TcpPeerTransport]]:
    """Every transport made by a test; all closed at the end."""
    made: list[TcpPeerTransport] = []
    yield made
    for transport in made:
        transport.close()


@pytest.fixture
def make_transport(transports: list[TcpPeerTransport]) -> TransportFactory:
    def make(_user: UserId) -> TcpPeerTransport:
        transport = TcpPeerTransport()
        transports.append(transport)
        return transport

    return make


@pytest.fixture
def rpc() -> Iterator[RpcClient]:
    with RpcClient() as client:
        yield client


def bobs_ack(envelope: Envelope) -> DirectAck:
    return builders.direct_ack_by(builders.BOB, envelope.message_id)


# ================= acceptance criterion: the contract =================
class TestTcpPeerTransport(PeerTransportContract):
    """Uses the module's ``make_transport`` fixture."""


# ============ acceptance criterion: only the receiver's ack counts ============
@dataclass
class Accepted:
    accepted: bool = True


@dataclass
class Mailbox:
    deposited: list[Envelope] = field(default_factory=list)

    def deposit(self, envelope: Envelope) -> Accepted:
        self.deposited.append(envelope)
        return Accepted()


@dataclass
class Presence:
    endpoint: Endpoint

    def direct_endpoint(self, user_id: UserId) -> Endpoint | None:
        return self.endpoint


def deliver_one(
    sender: TcpPeerTransport, endpoint: Endpoint
) -> tuple[DeliveryOutcome | None, OutgoingStatus, Mailbox]:
    """Alice queues one message to Bob, whose presence points at ``endpoint``,
    and runs one delivery round through ``sender``."""
    clock, store, mailbox = ManualClock(), MemoryLocalStore(), Mailbox()
    store.save_contact(builders.make_contact(builders.BOB))
    session = UnlockedIdentity(
        builders.make_identity(builders.ALICE), builders.ALICE.keys.private_key
    )
    message = SendMessageService(FakeCrypto(), store, clock).send_text(
        session, BOB, "hola"
    )
    delivery = DeliveryService(
        store, sender, mailbox, Presence(endpoint), clock, FakeCrypto()
    )
    outcome = delivery.deliver_due().of(message.message_id)
    stored = store.get_outgoing(message.message_id)
    assert stored is not None
    return outcome, stored.status, mailbox


def test_the_receivers_ack_over_tcp_marks_the_message_delivered(
    make_transport: TransportFactory,
) -> None:
    bobs = make_transport(BOB).start_listening(bobs_ack)
    sender = make_transport(ALICE)
    assert isinstance(sender, TcpPeerTransport)

    outcome, status, mailbox = deliver_one(sender, bobs)

    assert outcome is DeliveryOutcome.DELIVERED_DIRECT
    assert status is OutgoingStatus.DELIVERED
    assert mailbox.deposited == []


def test_an_ack_signed_by_someone_else_is_not_a_delivery(
    make_transport: TransportFactory,
) -> None:
    """Carla listens where Bob's presence points and answers with her own,
    genuine, acknowledgement: the message must still go to the mailboxes."""
    carlas = make_transport(BOB).start_listening(acknowledging(builders.CARLA, []))
    sender = make_transport(ALICE)
    assert isinstance(sender, TcpPeerTransport)

    outcome, status, mailbox = deliver_one(sender, carlas)

    assert outcome is DeliveryOutcome.ACCEPTED_BY_MAILBOX
    assert status is OutgoingStatus.ACCEPTED
    assert len(mailbox.deposited) == 1


# ================= beyond the contract =================
def test_bytes_that_are_not_an_envelope_are_malformed_and_never_reach_the_client(
    make_transport: TransportFactory, rpc: RpcClient
) -> None:
    received: list[Envelope] = []
    endpoint = make_transport(BOB).start_listening(
        acknowledging(builders.BOB, received)
    )

    outcome = rpc.call(endpoint, DELIVER, b"not an envelope", TIMEOUT_MS)

    assert outcome.error is not None
    assert outcome.error.code is ErrorCode.MALFORMED
    assert received == []


def test_a_client_that_does_not_store_it_refuses_the_call(
    make_transport: TransportFactory, rpc: RpcClient
) -> None:
    def refusing(_envelope: Envelope) -> DirectAck:
        raise RuntimeError("not settled")

    endpoint = make_transport(BOB).start_listening(refusing)

    outcome = rpc.call(endpoint, DELIVER, make_envelope(BOB).to_bytes(), TIMEOUT_MS)

    assert outcome.error is not None
    assert outcome.error.code is ErrorCode.DENIED


def test_an_answer_that_is_not_an_acknowledgement_gives_none(
    make_transport: TransportFactory,
) -> None:
    with RpcServer(
        "127.0.0.1", 0, {DELIVER: lambda _args: b"stored, trust me"}
    ) as fake:
        endpoint = Endpoint(*fake.address)
        ack = make_transport(ALICE).send_direct(
            BOB, endpoint, make_envelope(BOB), TIMEOUT_MS
        )
    assert ack is None


def test_nobody_listening_gives_none(make_transport: TransportFactory) -> None:
    bob = make_transport(BOB)
    endpoint = bob.start_listening(bobs_ack)
    bob.stop_listening()
    ack = make_transport(ALICE).send_direct(BOB, endpoint, make_envelope(BOB), 500)
    assert ack is None


def test_a_slow_receiver_gives_none_after_the_deadline(
    make_transport: TransportFactory,
) -> None:
    release = threading.Event()

    def slow(envelope: Envelope) -> DirectAck:
        release.wait(10)
        return bobs_ack(envelope)

    endpoint = make_transport(BOB).start_listening(slow)
    started = time.monotonic()
    ack = make_transport(ALICE).send_direct(BOB, endpoint, make_envelope(BOB), 300)
    elapsed = time.monotonic() - started
    release.set()

    assert ack is None
    assert elapsed < 2


def test_a_wait_of_zero_gives_none_and_a_negative_one_is_a_bug(
    make_transport: TransportFactory,
) -> None:
    received: list[Envelope] = []
    endpoint = make_transport(BOB).start_listening(
        acknowledging(builders.BOB, received)
    )
    alice = make_transport(ALICE)

    assert alice.send_direct(BOB, endpoint, make_envelope(BOB), 0) is None
    assert received == []
    with pytest.raises(ValueError):
        alice.send_direct(BOB, endpoint, make_envelope(BOB), -1)


def test_the_guard_is_held_while_the_client_takes_the_envelope() -> None:
    guard = threading.Lock()
    held: list[bool] = []

    def handler(envelope: Envelope) -> DirectAck:
        held.append(guard.locked())
        return bobs_ack(envelope)

    with TcpPeerTransport(guard=guard) as bob, TcpPeerTransport() as alice:
        endpoint = bob.start_listening(handler)
        assert alice.send_direct(BOB, endpoint, make_envelope(BOB), TIMEOUT_MS)
    assert held == [True]


def test_on_every_interface_it_announces_the_advertised_host() -> None:
    with pytest.raises(ValueError, match="advertise"):
        TcpPeerTransport(host="0.0.0.0")  # noqa: S104 - checked, never bound
    with TcpPeerTransport(host="0.0.0.0", advertised_host="dev-bob") as bob:  # noqa: S104
        endpoint = bob.start_listening(bobs_ack)
    assert endpoint.host == "dev-bob"


def test_a_host_that_cannot_be_announced_is_refused_before_listening() -> None:
    with pytest.raises(ValueError):
        TcpPeerTransport(advertised_host="Not A Host")
    with pytest.raises(ValueError):
        check_hosts("Not A Host", None)
    check_hosts("0.0.0.0", "dev-bob")  # noqa: S104 - checked, never bound
    check_hosts("127.0.0.1", None)


def test_closing_leaves_a_shared_rpc_client_open(rpc: RpcClient) -> None:
    with TcpPeerTransport() as bob:
        endpoint = bob.start_listening(bobs_ack)
        alice = TcpPeerTransport(rpc=rpc)
        alice.close()
        assert alice.send_direct(BOB, endpoint, make_envelope(BOB), TIMEOUT_MS)


def test_stop_listening_twice_is_harmless(make_transport: TransportFactory) -> None:
    bob = make_transport(BOB)
    bob.stop_listening()
    bob.start_listening(bobs_ack)
    bob.stop_listening()
    bob.stop_listening()
