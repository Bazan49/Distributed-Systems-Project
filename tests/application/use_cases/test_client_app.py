"""Tests for ClientApp, the client's public API.

The full flow works with in-memory
adapters. Every device here is a real ``ClientApp`` with its own store, and
they share an in-memory cluster (real node services) and an in-memory peer
network, so the whole stack runs: identity, contacts, sending, delivery
(direct and mailbox), receiving, ordering, presence and quorum.
"""

from __future__ import annotations

import random
from collections.abc import Callable

import pytest

from source.adapters.memory.clock import ManualClock
from source.adapters.memory.crypto import FakeCrypto
from source.adapters.memory.local_store import MemoryLocalStore
from source.adapters.memory.node_gateway import InMemoryNodeGateway
from source.adapters.memory.peer_transport import InMemoryPeerNetwork
from source.application.ports.errors import WrongPasswordError
from source.application.ports.peer_transport import DirectHandler
from source.application.use_cases.client_app import (
    ClientApp,
    ClientPolicy,
    EntryKind,
    HistoryEntry,
    NotLoggedInError,
)
from source.application.use_cases.contacts import AddOutcome, NoPendingRequestError
from source.application.use_cases.identity import (
    AlreadyRegisteredError,
    NotRegisteredError,
)
from source.application.use_cases.receive_messages import GapReport
from source.application.use_cases.send_message import (
    UnknownContactError,
    UnknownMessageError,
)
from source.domain.contact_link import ContactLink
from source.domain.contacts import ContactState
from source.domain.direct_ack import DirectAck
from source.domain.endpoint import Endpoint
from source.domain.envelope import Envelope, MessageKind, receipt_body
from source.domain.identifiers import Alias, ConversationId, MessageId, UserId
from source.domain.messages import ReceivedMessage
from source.domain.node_id import NodeId
from source.domain.ordering import StreamSnapshot
from source.domain.outgoing_status import OutgoingStatus
from source.domain.placement import rank_nodes

NODES = [NodeId(f"node-{i}") for i in (1, 2, 3)]
PASSWORD = "contraseña larga"
LEASE_PAST_MS = 60_000  # longer than the 30 s default presence lease


class World:
    """One clock, one in-memory cluster and one peer network for every device."""

    def __init__(self) -> None:
        self.clock = ManualClock()
        self.crypto = FakeCrypto()
        self.gateway = InMemoryNodeGateway(NODES, self.clock, self.crypto)
        self.network = InMemoryPeerNetwork()
        self.stores: dict[str, MemoryLocalStore] = {}

    def device(self, name: str, policy: ClientPolicy | None = None) -> ClientApp:
        """A device (store + ClientApp). Reusing a name reuses its store: a restart."""
        store = self.stores.setdefault(name, MemoryLocalStore())
        return ClientApp(
            crypto=self.crypto,
            store=store,
            clock=self.clock,
            gateway=self.gateway,
            peers_for=self.network.transport_for,
            policy=policy,
            rng=random.Random(0),
        )

    def user(self, name: str) -> ClientApp:
        app = self.device(name)
        app.register(name.capitalize(), PASSWORD)
        return app

    def pass_time(self, ms: int, *apps: ClientApp, step_ms: int = 1_000) -> None:
        """Let time pass while the given apps keep ticking, like their main loops."""
        for _ in range(ms // step_ms):
            self.clock.advance(step_ms)
            for app in apps:
                if app.logged_in:
                    app.tick()


@pytest.fixture
def world() -> World:
    return World()


def befriend(a: ClientApp, b: ClientApp) -> None:
    a.add_contact(b.profile().link)
    b.accept(a.profile().user_id)


def texts(entries: list[HistoryEntry]) -> list[tuple[EntryKind, str]]:
    return [(e.kind, e.body) for e in entries]


# ---------------- account ----------------


def test_register_logs_in_and_shows_the_profile(world: World) -> None:
    app = world.device("alice")
    assert not app.is_registered()

    profile = app.register("Alice", PASSWORD)

    assert app.logged_in and app.is_registered()
    assert profile.alias == Alias("Alice")
    assert ContactLink.from_text(profile.link).user_id == profile.user_id
    assert profile.fingerprint == world.crypto.fingerprint(
        ContactLink.from_text(profile.link).public_key
    )
    assert app.profile() == profile


def test_logging_in_announces_presence(world: World) -> None:
    alice = world.user("alice")
    bob = world.user("bob")
    befriend(alice, bob)

    # Bob is reachable directly: the request and acceptance never touched a mailbox.
    message = alice.send(bob.profile().user_id, "hola")
    assert message.status is OutgoingStatus.DELIVERED


def test_logout_then_login_with_the_password(world: World) -> None:
    app = world.user("alice")
    before = app.profile()
    app.logout()

    assert not app.logged_in
    with pytest.raises(WrongPasswordError):
        app.login("otra contraseña")
    assert app.login(PASSWORD) == before


def test_logout_is_idempotent(world: World) -> None:
    app = world.user("alice")
    app.logout()
    app.logout()
    assert not app.logged_in


def test_the_identity_survives_a_restart_of_the_device(world: World) -> None:
    profile = world.user("alice").profile()

    restarted = world.device("alice")  # same store, new process

    assert restarted.is_registered() and not restarted.logged_in
    assert restarted.login(PASSWORD) == profile


def test_a_device_cannot_register_twice(world: World) -> None:
    app = world.user("alice")
    with pytest.raises(AlreadyRegisteredError):
        app.register("Otra", PASSWORD)


def test_login_without_an_identity_fails(world: World) -> None:
    with pytest.raises(NotRegisteredError):
        world.device("nadie").login(PASSWORD)


@pytest.mark.parametrize(
    "call",
    [
        lambda app: app.profile(),
        lambda app: app.contacts(),
        lambda app: app.pending_requests(),
        lambda app: app.add_contact("p08:contact:x"),
        lambda app: app.accept(UserId("0" * 64)),
        lambda app: app.reject(UserId("0" * 64)),
        lambda app: app.remove_contact(UserId("0" * 64)),
        lambda app: app.send(UserId("0" * 64), "hola"),
        lambda app: app.history(UserId("0" * 64)),
        lambda app: app.tick(),
    ],
)
def test_everything_but_the_account_needs_a_login(
    world: World, call: Callable[[ClientApp], object]
) -> None:
    with pytest.raises(NotLoggedInError):
        call(world.device("alice"))


# ---------------- the full flow ----------------


def test_the_full_flow_with_in_memory_adapters(world: World) -> None:
    """Register, add a contact, accept, chat both ways, read the history."""
    alice, bob = world.user("alice"), world.user("bob")
    alice_id, bob_id = alice.profile().user_id, bob.profile().user_id

    added = alice.add_contact(bob.profile().link)
    assert added.outcome is AddOutcome.REQUEST_SENT
    (request,) = bob.pending_requests()
    assert request.contact.user_id == alice_id
    assert request.fingerprint == alice.profile().fingerprint

    bob.accept(alice_id)
    assert [v.contact.state for v in alice.contacts()] == [ContactState.ACTIVE]

    alice.send(bob_id, "hola Bob")
    world.clock.advance(1_000)
    bob.send(alice_id, "hola Alice")
    world.clock.advance(1_000)
    alice.send(bob_id, "¿nos vemos mañana?")

    expected = [
        (EntryKind.SENT, "hola Bob"),
        (EntryKind.RECEIVED, "hola Alice"),
        (EntryKind.SENT, "¿nos vemos mañana?"),
    ]
    assert texts(alice.history(bob_id)) == expected
    assert texts(bob.history(alice_id)) == [
        (EntryKind.RECEIVED, "hola Bob"),
        (EntryKind.SENT, "hola Alice"),
        (EntryKind.RECEIVED, "¿nos vemos mañana?"),
    ]


def test_an_offline_contact_gets_the_messages_from_the_mailboxes(
    world: World,
) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    bob_id = bob.profile().user_id
    bob.logout()
    world.pass_time(LEASE_PAST_MS, alice)  # Bob's presence expires

    sent = [alice.send(bob_id, "uno"), alice.send(bob_id, "dos")]
    assert [m.status for m in sent] == [OutgoingStatus.ACCEPTED] * 2

    bob.login(PASSWORD)
    report = bob.tick()

    assert report.collected is not None
    assert [m.body for m in report.stored] == ["uno", "dos"]
    assert texts(bob.history(alice.profile().user_id)) == [
        (EntryKind.RECEIVED, "uno"),
        (EntryKind.RECEIVED, "dos"),
    ]


def test_collected_messages_are_acknowledged_on_the_nodes(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    bob_id = bob.profile().user_id
    bob.logout()
    world.pass_time(LEASE_PAST_MS, alice)
    alice.send(bob_id, "uno")

    bob.login(PASSWORD)
    bob.tick()
    world.clock.advance(ClientPolicy().collect_interval_ms)
    again = bob.tick()

    assert again.collected is not None
    assert again.collected.results == ()  # the nodes deleted what was confirmed


def test_a_request_to_an_offline_user_is_answered_when_they_return(
    world: World,
) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    link = bob.profile().link
    bob.logout()
    world.pass_time(LEASE_PAST_MS, alice)

    alice.add_contact(link)
    bob.login(PASSWORD)
    bob.tick()
    bob.accept(alice.profile().user_id)
    world.pass_time(ClientPolicy().collect_interval_ms, alice)

    assert [v.contact.state for v in alice.contacts()] == [ContactState.ACTIVE]


def test_messages_queued_while_the_mailboxes_are_down_go_out_later(
    world: World,
) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    bob_id = bob.profile().user_id
    bob.logout()
    world.pass_time(LEASE_PAST_MS, alice)
    down = rank_nodes(bob_id, NODES)[:2]
    for node in down:
        world.gateway.set_down(node)

    queued = alice.send(bob_id, "hola")
    assert queued.status is OutgoingStatus.QUEUED

    for node in down:
        world.gateway.set_up(node)
    world.pass_time(30_000, alice)
    bob.login(PASSWORD)
    bob.tick()

    assert texts(bob.history(alice.profile().user_id)) == [(EntryKind.RECEIVED, "hola")]


def test_sending_to_a_stranger_fails(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    with pytest.raises(UnknownContactError):
        alice.send(bob.profile().user_id, "hola")


def test_reject_and_remove(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    alice_id = alice.profile().user_id
    alice.add_contact(bob.profile().link)

    bob.reject(alice_id)

    assert bob.pending_requests() == []
    with pytest.raises(NoPendingRequestError):
        bob.accept(alice_id)
    assert alice.remove_contact(bob.profile().user_id) is True
    assert alice.contacts() == []


# ---------------- direct delivery ----------------


def test_a_logged_out_user_does_not_take_direct_envelopes(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    bob_id = bob.profile().user_id
    bob.logout()  # presence still valid for a while, but nobody listens

    message = alice.send(bob_id, "hola")

    assert message.status is OutgoingStatus.ACCEPTED  # fell back to the mailboxes


def test_receive_direct_returns_the_receive_result(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    queued = alice.send(bob.profile().user_id, "hola")
    envelope = world.stores["alice"].get_outgoing(queued.message_id)
    assert envelope is not None

    again = bob.receive_direct(envelope.envelope)

    assert again.acknowledge and again.message_id == queued.message_id


def test_logout_stops_listening_for_direct_envelopes(world: World) -> None:
    """Checked on the transport itself: a listener left behind would keep the
    device reachable even though nobody is logged in."""
    calls: list[str] = []

    class SpyTransport:
        def __init__(self, user: UserId) -> None:
            self._inner = world.network.transport_for(user)

        def send_direct(
            self,
            receiver: UserId,
            endpoint: Endpoint,
            envelope: Envelope,
            timeout_ms: int,
        ) -> DirectAck | None:
            return self._inner.send_direct(receiver, endpoint, envelope, timeout_ms)

        def start_listening(self, on_envelope: DirectHandler) -> Endpoint:
            calls.append("start")
            return self._inner.start_listening(on_envelope)

        def stop_listening(self) -> None:
            calls.append("stop")
            self._inner.stop_listening()

    app = ClientApp(
        crypto=world.crypto,
        store=MemoryLocalStore(),
        clock=world.clock,
        gateway=world.gateway,
        peers_for=SpyTransport,
    )
    app.register("Alice", PASSWORD)
    app.logout()
    app.login(PASSWORD)
    app.login(PASSWORD)  # logging in again replaces the session

    assert calls == ["start", "stop", "start", "stop", "start"]


def test_a_direct_envelope_that_is_not_accepted_falls_back_to_the_mailbox(
    world: World,
) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    alice_id, bob_id = alice.profile().user_id, bob.profile().user_id
    bob.remove_contact(alice_id)  # Bob no longer knows Alice: unknown sender

    message = alice.send(bob_id, "hola")

    assert message.status is OutgoingStatus.ACCEPTED
    assert bob.history(alice_id) == []


# ---------------- history ----------------


def from_contact(
    conversation: ConversationId,
    sender: UserId,
    seq: int,
    body: str,
    kind: MessageKind = MessageKind.TEXT,
    lamport: int | None = None,
) -> ReceivedMessage:
    """A message of ``sender``, with its seq as its times and, by default, Lamport."""
    stamp = seq if lamport is None else lamport
    return ReceivedMessage(
        MessageId.new(), conversation, sender, seq, kind, body, seq, seq, stamp
    )


def released(
    store: MemoryLocalStore, message: ReceivedMessage, next_seq: int, skipped: set[int]
) -> None:
    """Store ``message`` as the ordering does: in one step with the stream's new
    state, which expects ``next_seq`` and gave up waiting for ``skipped``."""
    store.commit_inbound(
        message.conversation_id,
        message.sender,
        [message],
        StreamSnapshot(next_seq=next_seq, pending=(), skipped=frozenset(skipped)),
    )


def test_history_shows_a_missing_message_and_fills_it_when_it_arrives(
    world: World,
) -> None:
    alice = world.user("alice")
    bob = world.user("bob")
    befriend(alice, bob)
    bob_id = bob.profile().user_id
    conversation = ConversationId.between(alice.profile().user_id, bob_id)
    store = world.stores["alice"]
    last_seq = max(m.seq for m in store.list_received(conversation))
    gap, after = last_seq + 1, last_seq + 2

    # The ordering gave up waiting for ``gap`` and released the one after it.
    second = from_contact(conversation, bob_id, after, "segundo")
    released(store, second, next_seq=after + 1, skipped={gap})
    assert texts(alice.history(bob_id)) == [
        (EntryKind.MISSING, ""),
        (EntryKind.RECEIVED, "segundo"),
    ]

    first = from_contact(conversation, bob_id, gap, "primero")
    released(store, first, next_seq=after + 1, skipped=set())  # late, in its place
    assert texts(alice.history(bob_id)) == [
        (EntryKind.RECEIVED, "primero"),
        (EntryKind.RECEIVED, "segundo"),
    ]


def test_history_with_someone_who_never_wrote_is_empty(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    alice.add_contact(bob.profile().link)
    assert alice.history(bob.profile().user_id) == []


def test_history_hides_contact_messages(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    assert alice.history(bob.profile().user_id) == []


def test_history_reports_the_delivery_state_of_sent_messages(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    alice.send(bob.profile().user_id, "hola")

    (entry,) = alice.history(bob.profile().user_id)

    assert entry.kind is EntryKind.SENT
    assert entry.status is OutgoingStatus.DELIVERED


def test_history_limit(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    for i in range(5):
        world.clock.advance(10)
        alice.send(bob.profile().user_id, f"m{i}")

    assert [e.body for e in alice.history(bob.profile().user_id, limit=2)] == [
        "m3",
        "m4",
    ]
    with pytest.raises(ValueError):
        alice.history(bob.profile().user_id, limit=0)


def test_the_last_texts_are_found_after_a_contact_is_added_again(
    world: World,
) -> None:
    """Re-adding a contact leaves contact messages as the newest of both sides.
    They do not count, so ``limit=1`` (a conversation preview) still finds the
    last text of each side."""
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    world.pass_time(2_000, alice, bob)
    alice_id, bob_id = alice.profile().user_id, bob.profile().user_id
    alice.send(bob_id, "hola bob")
    world.pass_time(2_000, alice, bob)
    bob.send(alice_id, "hola alice")
    world.pass_time(2_000, alice, bob)
    bob.remove_contact(alice_id)
    bob.add_contact(alice.profile().link)
    world.pass_time(2_000, alice, bob)
    assert world.stores["bob"].list_outgoing()[-1].kind is MessageKind.CONTACT_REQUEST

    assert texts(bob.history(alice_id, limit=1)) == [
        (EntryKind.RECEIVED, "hola bob"),
        (EntryKind.SENT, "hola alice"),
    ]
    assert texts(alice.history(bob_id, limit=1)) == [
        (EntryKind.SENT, "hola bob"),
        (EntryKind.RECEIVED, "hola alice"),
    ]


def test_receipts_do_not_count_in_the_history_limit(world: World) -> None:
    """Bob's receipt for "uno" is the newest message of his side and of Alice's
    received side; ``limit=1`` still returns the last text of each side."""
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    world.pass_time(2_000, alice, bob)
    alice_id, bob_id = alice.profile().user_id, bob.profile().user_id
    bob.send(alice_id, "hola")
    bob.logout()
    alice.send(bob_id, "uno")  # waits in the mailboxes
    bob.login(PASSWORD)
    world.pass_time(20_000, alice, bob)  # Bob collects it and sends his receipt
    conversation = ConversationId.between(alice_id, bob_id)
    assert world.stores["bob"].list_outgoing()[-1].kind is MessageKind.RECEIPT
    assert world.stores["alice"].list_received(conversation)[-1].kind is (
        MessageKind.RECEIPT
    )

    assert texts(bob.history(alice_id, limit=1)) == [
        (EntryKind.SENT, "hola"),
        (EntryKind.RECEIVED, "uno"),
    ]
    assert texts(alice.history(bob_id, limit=1)) == [
        (EntryKind.RECEIVED, "hola"),
        (EntryKind.SENT, "uno"),
    ]


def test_a_gap_before_the_texts_read_is_not_shown(world: World) -> None:
    """Seq 2 was given up on. Reading only the last two of Bob's texts (4 and 5)
    leaves it out; reading them all shows it before seq 3."""
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    bob_id = bob.profile().user_id
    conversation = ConversationId.between(alice.profile().user_id, bob_id)
    store = world.stores["alice"]
    for seq, body in ((3, "tres"), (4, "cuatro"), (5, "cinco")):
        message = from_contact(conversation, bob_id, seq, body)
        released(store, message, next_seq=seq + 1, skipped={2})

    assert texts(alice.history(bob_id, limit=2)) == [
        (EntryKind.RECEIVED, "cuatro"),
        (EntryKind.RECEIVED, "cinco"),
    ]
    assert texts(alice.history(bob_id)) == [
        (EntryKind.MISSING, ""),
        (EntryKind.RECEIVED, "tres"),
        (EntryKind.RECEIVED, "cuatro"),
        (EntryKind.RECEIVED, "cinco"),
    ]


# ---------------- delivery receipts ----------------


def receipts_in_outbox(app: ClientApp) -> int:
    return sum(m.kind is MessageKind.RECEIPT for m in app._store.list_outgoing())


def test_a_message_collected_from_the_mailboxes_ends_up_delivered(
    world: World,
) -> None:
    """Bob was offline: the message waits in the mailboxes (✓). When he
    collects it, his receipt reaches Alice and it becomes delivered (✓✓)."""
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    world.pass_time(2_000, alice, bob)
    bob_id = bob.profile().user_id
    bob.logout()

    sent = alice.send(bob_id, "¿lo recibiste?")
    assert sent.status is OutgoingStatus.ACCEPTED

    bob.login(PASSWORD)
    world.pass_time(20_000, alice, bob)

    [entry] = [e for e in alice.history(bob_id) if e.body == "¿lo recibiste?"]
    assert entry.status is OutgoingStatus.DELIVERED
    assert receipts_in_outbox(bob) == 1
    assert receipts_in_outbox(alice) == 0  # a receipt is never answered


def test_messages_delivered_directly_need_no_receipt(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    world.pass_time(2_000, alice, bob)

    sent = alice.send(bob.profile().user_id, "hola")
    world.pass_time(20_000, alice, bob)

    assert sent.status is OutgoingStatus.DELIVERED
    assert receipts_in_outbox(bob) == 0


def test_receipts_are_not_shown_in_the_history(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    world.pass_time(2_000, alice, bob)
    alice_id, bob_id = alice.profile().user_id, bob.profile().user_id
    bob.logout()
    alice.send(bob_id, "uno")
    bob.login(PASSWORD)
    world.pass_time(20_000, alice, bob)

    assert texts(alice.history(bob_id)) == [(EntryKind.SENT, "uno")]
    assert texts(bob.history(alice_id)) == [(EntryKind.RECEIVED, "uno")]


# ---------------- retrying an expired text ----------------


def test_a_retried_text_arrives_once_and_fills_the_gap_it_left(world: World) -> None:
    """What it does: Alice writes "primero" while no node answers and Bob is
    offline, so it expires; then the nodes come back and she writes
    "segundo", which Bob gets with a gap before it. Alice retries "primero".

    What it checks: the retry sends the very same message (same id), Bob
    gets it once, in its place before "segundo", and both end up delivered.
    """
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    alice_id, bob_id = alice.profile().user_id, bob.profile().user_id
    bob.logout()
    for node in NODES:
        world.gateway.set_down(node)
    lost = alice.send(bob_id, "primero")
    world.pass_time(60 * 60_000, alice, step_ms=60_000)  # every attempt fails
    assert [e.status for e in alice.history(bob_id)] == [OutgoingStatus.EXPIRED]

    for node in NODES:
        world.gateway.set_up(node)
    world.pass_time(10_000, alice)  # the membership sees the nodes again
    assert alice.send(bob_id, "segundo").status is OutgoingStatus.ACCEPTED
    bob.login(PASSWORD)
    world.pass_time(130_000, alice, bob)  # the gap timeout is 2 minutes
    assert texts(bob.history(alice_id)) == [
        (EntryKind.MISSING, ""),
        (EntryKind.RECEIVED, "segundo"),
    ]
    changes: list[None] = []
    alice.add_change_listener(lambda: changes.append(None))

    retried = alice.retry(lost.message_id)

    assert retried.envelope == lost.envelope
    assert retried.status is OutgoingStatus.DELIVERED  # Bob is online: direct
    assert changes
    world.pass_time(20_000, alice, bob)
    assert texts(bob.history(alice_id)) == [
        (EntryKind.RECEIVED, "primero"),
        (EntryKind.RECEIVED, "segundo"),
    ]
    assert [e.status for e in alice.history(bob_id)] == [
        OutgoingStatus.DELIVERED,
        OutgoingStatus.DELIVERED,
    ]


def test_retrying_a_text_that_did_not_expire_changes_nothing(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    sent = alice.send(bob.profile().user_id, "hola")
    assert sent.status is OutgoingStatus.DELIVERED
    changes: list[None] = []
    alice.add_change_listener(lambda: changes.append(None))

    assert alice.retry(sent.message_id) == sent
    assert changes == []


def test_retrying_needs_a_text_sent_and_a_session(world: World) -> None:
    alice = world.user("alice")
    with pytest.raises(UnknownMessageError):
        alice.retry(MessageId("ab" * 16))
    alice.logout()
    with pytest.raises(NotLoggedInError):
        alice.retry(MessageId("ab" * 16))


# ---------------- Lamport order ----------------


class ClockBehind:
    """A device whose wall clock is ``behind_ms`` late; time passes as for everyone."""

    def __init__(self, clock: ManualClock, behind_ms: int) -> None:
        self._clock = clock
        self._behind_ms = behind_ms

    def now_ms(self) -> int:
        return self._clock.now_ms() - self._behind_ms

    def monotonic_ms(self) -> int:
        return self._clock.monotonic_ms()

    def sleep_ms(self, duration_ms: int) -> None:
        self._clock.sleep_ms(duration_ms)


def bodies(app: ClientApp, contact: ClientApp) -> list[str]:
    return [e.body for e in app.history(contact.profile().user_id)]


def test_a_reply_comes_after_the_question_even_if_its_clock_is_behind(
    world: World,
) -> None:
    """Bob's clock is 2 minutes late, so his reply carries an EARLIER send
    time than the question. Both histories still show question, then reply."""
    alice = world.user("alice")
    bob = ClientApp(
        crypto=world.crypto,
        store=MemoryLocalStore(),
        clock=ClockBehind(world.clock, 120_000),
        gateway=world.gateway,
        peers_for=world.network.transport_for,
        rng=random.Random(0),
    )
    bob.register("Bob", PASSWORD)
    # His presence expires before it is published (late clock), so everything
    # goes through the mailboxes: let both collect between steps.
    alice.add_contact(bob.profile().link)
    world.pass_time(20_000, alice, bob)
    bob.accept(alice.profile().user_id)
    world.pass_time(20_000, alice, bob)

    question = alice.send(bob.profile().user_id, "¿vienes?")
    world.pass_time(20_000, alice, bob)
    reply = bob.send(alice.profile().user_id, "sí")
    world.pass_time(20_000, alice, bob)

    assert reply.sent_at_ms < question.sent_at_ms  # the wall clocks disagree
    assert reply.lamport > question.lamport
    assert bodies(alice, bob) == ["¿vienes?", "sí"]
    assert bodies(bob, alice) == ["¿vienes?", "sí"]


def test_messages_written_at_the_same_time_are_in_the_same_order_on_both_sides(
    world: World,
) -> None:
    """Neither had seen the other's message: equal timestamps, broken by sender
    id, so both devices agree on one order."""
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    world.pass_time(2_000, alice, bob)
    alice_id, bob_id = alice.profile().user_id, bob.profile().user_id

    bob.logout()
    from_alice = alice.send(bob_id, "de Alice")  # waits in the mailboxes
    alice.logout()
    bob.login(PASSWORD)
    from_bob = bob.send(alice_id, "de Bob")  # before collecting Alice's
    alice.login(PASSWORD)
    world.pass_time(20_000, alice, bob)

    assert from_alice.lamport == from_bob.lamport  # concurrent
    first, second = sorted([(alice_id.value, "de Alice"), (bob_id.value, "de Bob")])
    assert bodies(alice, bob) == [first[1], second[1]]
    assert bodies(bob, alice) == [first[1], second[1]]


def test_a_missing_entry_takes_the_timestamp_of_the_message_after_it(
    world: World,
) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    world.pass_time(2_000, alice, bob)
    bob_id = bob.profile().user_id
    conversation = ConversationId.between(alice.profile().user_id, bob_id)
    third = from_contact(conversation, bob_id, 3, "tres", lamport=9)
    released(world.stores["alice"], third, next_seq=4, skipped={2})  # 2 never came

    missing, shown = alice.history(bob_id)[-2:]
    assert (missing.kind, missing.lamport) == (EntryKind.MISSING, 9)
    assert (shown.body, shown.lamport) == ("tres", 9)


def test_a_missing_entry_after_the_contacts_last_text_goes_at_the_end(
    world: World,
) -> None:
    """No text of Bob follows the gap (only a receipt did): the MISSING entry has
    no next text to stand before, so it is shown last, after newer texts too."""
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    world.pass_time(2_000, alice, bob)
    alice_id, bob_id = alice.profile().user_id, bob.profile().user_id
    conversation = ConversationId.between(alice_id, bob_id)
    store = world.stores["alice"]
    released(store, from_contact(conversation, bob_id, 2, "uno"), 3, set())
    receipt = from_contact(
        conversation,
        bob_id,
        4,
        receipt_body([MessageId.new()]),
        kind=MessageKind.RECEIPT,
    )
    released(store, receipt, next_seq=5, skipped={3})
    alice.send(bob_id, "¿sigues ahí?")

    history = alice.history(bob_id)

    assert texts(history) == [
        (EntryKind.RECEIVED, "uno"),
        (EntryKind.SENT, "¿sigues ahí?"),
        (EntryKind.MISSING, ""),
    ]
    assert history[-1].seq == 3


# ---------------- tick ----------------


def test_tick_throttles_its_network_work(world: World) -> None:
    alice = world.user("alice")
    policy = ClientPolicy()

    first = alice.tick()
    second = alice.tick()
    world.clock.advance(policy.collect_interval_ms)
    third = alice.tick()

    assert first.collected is not None  # the first tick after login collects
    assert not first.membership_refreshed  # login itself just refreshed
    assert second.collected is None and not second.membership_refreshed
    assert third.collected is not None and third.membership_refreshed


def test_tick_renews_the_presence_before_it_expires(world: World) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)

    # Both loops run, as on a device: Bob's keeps his presence alive, and
    # Alice's keeps her view of the nodes (a send uses it and never pings).
    world.pass_time(5 * LEASE_PAST_MS, alice, bob)

    assert alice.send(bob.profile().user_id, "sigues ahí?").status is (
        OutgoingStatus.DELIVERED
    )


def test_tick_skips_an_expired_gap_and_the_late_message_takes_its_place(
    world: World,
) -> None:
    alice, bob = world.user("alice"), world.user("bob")
    befriend(alice, bob)
    alice_id, bob_id = alice.profile().user_id, bob.profile().user_id
    alice.logout()
    world.pass_time(LEASE_PAST_MS, bob)  # Alice's presence expires
    for node in NODES:
        world.gateway.set_down(node)
    bob.send(alice_id, "primero")
    bob.send(alice_id, "segundo")
    first, second = (
        m.envelope
        for m in world.stores["bob"].list_outgoing(statuses=(OutgoingStatus.QUEUED,))
    )
    bob.logout()  # both stay in Bob's outbox
    for node in NODES:
        world.gateway.set_up(node)

    alice.login(PASSWORD)
    assert alice.receive_direct(second).status.value == "buffered"
    gaps: list[GapReport] = []
    for _ in range(130):  # the default gap timeout is 2 minutes
        world.clock.advance(1_000)
        gaps.extend(alice.tick().gaps)

    (gap,) = gaps
    assert (gap.sender, len(gap.skipped)) == (bob_id, 1)
    assert texts(alice.history(bob_id)) == [
        (EntryKind.MISSING, ""),
        (EntryKind.RECEIVED, "segundo"),
    ]

    assert alice.receive_direct(first).status.value == "late"
    assert texts(alice.history(bob_id)) == [
        (EntryKind.RECEIVED, "primero"),
        (EntryKind.RECEIVED, "segundo"),
    ]


# ---------------- policy ----------------


@pytest.mark.parametrize(
    "kwargs",
    [
        {"membership_refresh_ms": 0},
        {"collect_interval_ms": -1},
        {"collect_limit": 0},
        {"collect_limit": 10_000},
        {"collect_limit": True},
    ],
)
def test_the_client_policy_rejects_invalid_values(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        ClientPolicy(**kwargs)
