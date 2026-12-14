"""Contract every PeerTransportPort implementation must satisfy.

``make_transport(user)`` returns the transport of one client; all transports
made by the same fixture share the same "network". A sender always uses the
endpoint the receiver got from ``start_listening``, as it would read it from
the receiver's presence.

A transport carries the envelope one way and the acknowledgement back, and
judges neither: whether an acknowledgement is genuine is checked by the
application (``check_direct_ack``, tested with ``DeliveryService``).
"""

from collections.abc import Callable

from source.application.ports import PeerTransportPort
from source.domain.direct_ack import DirectAck
from source.domain.endpoint import Endpoint
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from tests.contracts.mailbox_store_contract import ALICE, BOB, CAROL, make_envelope
from tests.support import builders

TIMEOUT_MS = 1_000
TransportFactory = Callable[[UserId], PeerTransportPort]


def acknowledging(
    person: builders.Person, received: list[Envelope]
) -> Callable[[Envelope], DirectAck]:
    """A handler that keeps each envelope and acknowledges it as ``person``."""

    def handler(envelope: Envelope) -> DirectAck:
        received.append(envelope)
        return builders.direct_ack_by(person, envelope.message_id)

    return handler


class PeerTransportContract:
    """Subclass it and override the ``make_transport`` fixture."""

    def test_listening_gives_an_endpoint(
        self, make_transport: TransportFactory
    ) -> None:
        endpoint = make_transport(BOB).start_listening(acknowledging(builders.BOB, []))
        assert isinstance(endpoint, Endpoint)

    def test_delivers_to_a_listening_peer_and_brings_back_its_ack(
        self, make_transport: TransportFactory
    ) -> None:
        received: list[Envelope] = []
        endpoint = make_transport(BOB).start_listening(
            acknowledging(builders.BOB, received)
        )
        envelope = make_envelope(BOB)
        ack = make_transport(ALICE).send_direct(BOB, endpoint, envelope, TIMEOUT_MS)
        assert ack == builders.direct_ack_by(builders.BOB, envelope.message_id)
        assert received == [envelope]

    def test_each_send_is_delivered_exactly_once(
        self, make_transport: TransportFactory
    ) -> None:
        received: list[Envelope] = []
        endpoint = make_transport(BOB).start_listening(
            acknowledging(builders.BOB, received)
        )
        make_transport(ALICE).send_direct(BOB, endpoint, make_envelope(BOB), TIMEOUT_MS)
        assert len(received) == 1

    def test_no_ack_after_stop_listening(
        self, make_transport: TransportFactory
    ) -> None:
        received: list[Envelope] = []
        bob = make_transport(BOB)
        endpoint = bob.start_listening(acknowledging(builders.BOB, received))
        bob.stop_listening()
        ack = make_transport(ALICE).send_direct(
            BOB, endpoint, make_envelope(BOB), TIMEOUT_MS
        )
        assert ack is None
        assert received == []

    def test_can_listen_again_after_stopping(
        self, make_transport: TransportFactory
    ) -> None:
        bob = make_transport(BOB)
        bob.start_listening(acknowledging(builders.BOB, []))
        bob.stop_listening()
        endpoint = bob.start_listening(acknowledging(builders.BOB, []))
        ack = make_transport(ALICE).send_direct(
            BOB, endpoint, make_envelope(BOB), TIMEOUT_MS
        )
        assert ack is not None

    def test_a_failing_receiver_means_no_ack_not_an_exception(
        self, make_transport: TransportFactory
    ) -> None:
        def broken(_envelope: Envelope) -> DirectAck:
            raise RuntimeError("receiver crashed")

        endpoint = make_transport(BOB).start_listening(broken)
        ack = make_transport(ALICE).send_direct(
            BOB, endpoint, make_envelope(BOB), TIMEOUT_MS
        )
        assert ack is None

    def test_messages_go_only_to_the_listener_at_the_endpoint(
        self, make_transport: TransportFactory
    ) -> None:
        bob_got: list[Envelope] = []
        carol_got: list[Envelope] = []
        endpoint = make_transport(BOB).start_listening(
            acknowledging(builders.BOB, bob_got)
        )
        make_transport(CAROL).start_listening(acknowledging(builders.CARLA, carol_got))
        make_transport(ALICE).send_direct(BOB, endpoint, make_envelope(BOB), TIMEOUT_MS)
        assert len(bob_got) == 1 and carol_got == []

    def test_the_ack_of_whoever_listens_comes_back_unjudged(
        self, make_transport: TransportFactory
    ) -> None:
        """A stale or forged endpoint where another user listens: the
        transport brings back that user's acknowledgement as it is. Telling
        it from the receiver's is the caller's job."""
        carols = make_transport(CAROL).start_listening(
            acknowledging(builders.CARLA, [])
        )
        envelope = make_envelope(BOB)
        ack = make_transport(ALICE).send_direct(BOB, carols, envelope, TIMEOUT_MS)
        assert ack == builders.direct_ack_by(builders.CARLA, envelope.message_id)
