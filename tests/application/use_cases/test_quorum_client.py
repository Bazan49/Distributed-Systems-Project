"""Tests for the QuorumClient, on the in-memory gateway.

Acceptance criterion (task 2.1, decision D5: 5 replicas, accepted with 3): with
2 nodes down a message is still accepted; with 3 down it is not, and it stays
in the send queue.
"""

from __future__ import annotations

import itertools
import logging
from collections.abc import Callable, Sequence
from dataclasses import replace

import pytest

from source.adapters.memory.clock import ManualClock
from source.adapters.memory.crypto import FakeCrypto
from source.adapters.memory.local_store import MemoryLocalStore
from source.adapters.memory.node_gateway import InMemoryNodeGateway
from source.application.use_cases.membership import MembershipService
from source.application.use_cases.quorum import (
    QuorumClient,
    QuorumPolicy,
    WriteKind,
    WriteOutcome,
)
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from source.domain.mailbox_access import MailboxRequest
from source.domain.membership import NodeState
from source.domain.node_id import NodeId
from source.domain.outgoing_status import OutgoingStatus
from source.domain.placement import rank_nodes
from source.domain.records import DirectoryRecord, NodeReply
from tests.support.builders import (
    ALICE,
    BOB,
    ack_request,
    collect_request,
    make_outgoing,
    signed_record,
)
from tests.support.logs import event_names, events, has_event

FIVE = [NodeId(f"node-{i}") for i in range(1, 6)]
SEVEN = [NodeId(f"node-{i}") for i in range(1, 8)]  # a dead node has a replacement
DEAD_AFTER_MS = 300


class Cluster:
    """A client (QuorumClient) talking to an in-memory cluster."""

    def __init__(self, nodes: list[NodeId]) -> None:
        self.clock = ManualClock()
        self.gateway = InMemoryNodeGateway(nodes, self.clock, FakeCrypto())
        self.membership = MembershipService(
            self.clock, suspect_timeout_ms=100, dead_timeout_ms=DEAD_AFTER_MS
        )
        self.client = QuorumClient(
            self.gateway, self.membership, FakeCrypto(), self.clock
        )
        self.nodes = nodes

    def ranked_for(self, user: UserId) -> list[NodeId]:
        return rank_nodes(user, self.nodes)

    def declare_dead(self, node: NodeId) -> None:
        """Make the client's membership see ``node`` as DEAD."""
        self.gateway.set_down(node)
        self.membership.report_failure(node)
        self.clock.advance(DEAD_AFTER_MS)
        assert self.membership.get_state(node) is NodeState.DEAD

    def bob_collects(self) -> list[Envelope]:
        return list(
            self.client.collect(collect_request(BOB, self.clock.now_ms())).envelopes
        )


@pytest.fixture
def cluster() -> Cluster:
    return Cluster(FIVE)


# ================= acceptance criterion =================
def test_two_nodes_down_do_not_stop_the_message_from_being_accepted(
    cluster: Cluster,
) -> None:
    store = MemoryLocalStore()
    message = make_outgoing(sender=ALICE, receiver=BOB)
    store.enqueue_outgoing(message)
    for node in cluster.ranked_for(BOB.user_id)[:2]:
        cluster.gateway.set_down(node)

    sent = cluster.client.deposit_outgoing(message)
    store.update_outgoing(sent)

    assert sent.status is OutgoingStatus.ACCEPTED
    assert store.list_due_outgoing(cluster.clock.now_ms()) == []  # left the queue


def test_with_three_nodes_down_the_message_is_not_accepted_and_stays_queued(
    cluster: Cluster,
) -> None:
    store = MemoryLocalStore()
    message = make_outgoing(sender=ALICE, receiver=BOB)
    store.enqueue_outgoing(message)
    for node in cluster.ranked_for(BOB.user_id)[:3]:
        cluster.gateway.set_down(node)

    sent = cluster.client.deposit_outgoing(message)
    store.update_outgoing(sent)

    assert sent.status is OutgoingStatus.QUEUED
    assert sent.attempts == 1
    [due] = store.list_due_outgoing(cluster.clock.now_ms())
    assert due.message_id == message.message_id  # still in the send queue


def test_the_queued_message_is_accepted_on_retry_once_nodes_are_back(
    cluster: Cluster,
) -> None:
    message = make_outgoing(sender=ALICE, receiver=BOB)
    for node in FIVE[:3]:
        cluster.gateway.set_down(node)
    first = cluster.client.deposit_outgoing(message)
    assert first.status is OutgoingStatus.QUEUED
    for node in FIVE[:3]:
        cluster.gateway.set_up(node)

    retried = cluster.client.deposit_outgoing(first)

    assert retried.status is OutgoingStatus.ACCEPTED
    assert retried.attempts == 2
    assert retried.envelope == message.envelope  # the very same bytes
    assert cluster.bob_collects() == [message.envelope]  # no duplicate


# ================= deposit =================
def test_deposit_with_every_node_up_is_accepted(cluster: Cluster) -> None:
    result = cluster.client.deposit(make_outgoing().envelope)
    assert result.accepted
    assert len(result.confirmed_by) >= 3
    assert set(result.asked) == set(FIVE)


def test_a_node_that_does_not_answer_becomes_suspect(cluster: Cluster) -> None:
    down = cluster.ranked_for(BOB.user_id)[0]
    cluster.gateway.set_down(down)
    result = cluster.client.deposit(make_outgoing().envelope)
    assert down not in result.confirmed_by
    assert cluster.membership.get_state(down) is NodeState.SUSPECT
    for node in result.confirmed_by:
        assert cluster.membership.get_state(node) is NodeState.ALIVE


def test_only_queued_messages_are_sent(cluster: Cluster) -> None:
    for node in FIVE:
        cluster.gateway.set_down(node)  # any call would fail
    for status in (
        OutgoingStatus.ACCEPTED,
        OutgoingStatus.DELIVERED,
        OutgoingStatus.EXPIRED,
    ):
        message = make_outgoing(status=status)
        assert cluster.client.deposit_outgoing(message) is message
    assert all(cluster.membership.get_state(n) is NodeState.SUSPECT for n in FIVE)


def test_a_dead_node_is_skipped_and_the_next_node_takes_its_place() -> None:
    cluster = Cluster(SEVEN)
    ranked = cluster.ranked_for(BOB.user_id)
    cluster.declare_dead(ranked[0])

    result = cluster.client.deposit(make_outgoing().envelope)

    assert result.accepted
    assert result.asked == tuple(ranked[1:6])


def test_with_every_node_dead_only_acknowledge_is_sent(cluster: Cluster) -> None:
    """Writes and reads skip DEAD nodes; an acknowledge goes to them anyway."""
    for node in FIVE:
        cluster.declare_dead(node)
    message = make_outgoing()

    result = cluster.client.deposit(message.envelope)

    assert not result.accepted
    assert result.asked == () and result.confirmed_by == ()
    assert cluster.client.deposit_outgoing(message).status is OutgoingStatus.QUEUED
    assert (
        cluster.client.collect(collect_request(BOB, cluster.clock.now_ms())).asked == ()
    )
    acked = cluster.client.acknowledge(
        ack_request(BOB, cluster.clock.now_ms(), [message.message_id])
    )
    assert set(acked) == set(FIVE)
    assert (
        cluster.client.publish_record(
            signed_record(ALICE, cluster.clock.now_ms())
        ).asked
        == ()
    )
    assert cluster.client.resolve(ALICE.user_id) is None


# ================= collect / acknowledge =================
def test_collect_joins_what_each_node_has_without_duplicates(
    cluster: Cluster,
) -> None:
    first, second = make_outgoing(seq=1), make_outgoing(seq=2)
    cluster.client.deposit(first.envelope)
    cluster.gateway.set_down(FIVE[0])  # the second goes to other nodes
    cluster.client.deposit(second.envelope)
    cluster.gateway.set_up(FIVE[0])

    envelopes = cluster.bob_collects()

    assert sorted(e.message_id.value for e in envelopes) == sorted(
        [first.message_id.value, second.message_id.value]
    )


def test_an_accepted_message_survives_the_loss_of_any_two_nodes(
    cluster: Cluster,
) -> None:
    message = make_outgoing()
    assert cluster.client.deposit(message.envelope).accepted
    for lost in itertools.combinations(FIVE, 2):
        for node in lost:
            cluster.gateway.set_down(node)
        assert cluster.bob_collects() == [message.envelope], lost
        for node in lost:
            cluster.gateway.set_up(node)


def test_collect_reaches_a_copy_on_the_replacement_node() -> None:
    # Two clients with different views. The sender saw every node alive and
    # wrote to Bob's normal nodes. Bob's client believes the first one is dead,
    # so it asks its replacement too, and finds the message on another copy.
    cluster = Cluster(SEVEN)
    ranked = cluster.ranked_for(BOB.user_id)
    message = make_outgoing()
    assert cluster.client.deposit(message.envelope).accepted

    bob_view = MembershipService(
        cluster.clock, suspect_timeout_ms=100, dead_timeout_ms=DEAD_AFTER_MS
    )
    bob_view.report_failure(ranked[0])
    cluster.clock.advance(DEAD_AFTER_MS)
    bob = QuorumClient(cluster.gateway, bob_view, FakeCrypto(), cluster.clock)

    result = bob.collect(collect_request(BOB, cluster.clock.now_ms()))

    assert result.asked == tuple(ranked[1:6])
    assert list(result.envelopes) == [message.envelope]


def test_acknowledge_deletes_the_messages_from_every_live_node(
    cluster: Cluster,
) -> None:
    message = make_outgoing()
    cluster.client.deposit(message.envelope)

    asked = cluster.client.acknowledge(
        ack_request(BOB, cluster.clock.now_ms(), [message.message_id])
    )

    assert set(asked) == set(FIVE)
    assert cluster.bob_collects() == []


def test_acknowledge_with_a_dead_node_returns_and_tells_membership_nothing(
    cluster: Cluster,
) -> None:
    """It does not wait for answers, so it cannot judge who is alive."""
    message = make_outgoing()
    dead = cluster.client.deposit(message.envelope).confirmed_by[0]  # has a copy
    cluster.gateway.set_down(dead)
    before = {n: cluster.membership.get_state(n) for n in FIVE}

    asked = cluster.client.acknowledge(
        ack_request(BOB, cluster.clock.now_ms(), [message.message_id])
    )

    assert set(asked) == set(FIVE)
    assert {n: cluster.membership.get_state(n) for n in FIVE} == before
    cluster.gateway.set_up(dead)
    # The dead node kept its copy: it comes back at the next collect.
    assert cluster.bob_collects() == [message.envelope]


def test_a_node_wrongly_believed_dead_also_deletes_its_copy(
    cluster: Cluster,
) -> None:
    message = make_outgoing()
    holder = cluster.ranked_for(BOB.user_id)[0]  # gets a copy
    assert holder in cluster.client.deposit(message.envelope).confirmed_by
    cluster.declare_dead(holder)
    cluster.gateway.set_up(holder)  # back, but this client still thinks it dead

    asked = cluster.client.acknowledge(
        ack_request(BOB, cluster.clock.now_ms(), [message.message_id])
    )

    assert holder in asked
    request = collect_request(BOB, cluster.clock.now_ms())
    [reply] = cluster.gateway.collect([holder], request, 1, 1_000)
    assert reply.ok and reply.value == []  # deleted: it will not hand it over again


def test_a_node_that_refuses_a_request_stays_alive(cluster: Cluster) -> None:
    request = collect_request(BOB, cluster.clock.now_ms())
    cluster.gateway.collect(FIVE, request, len(FIVE), 1_000)  # every node saw it
    cluster.clock.advance(50)

    replayed = cluster.client.collect(request)  # same nonce: every node refuses

    assert replayed.answered_by == ()
    assert all(cluster.membership.get_state(n) is NodeState.ALIVE for n in FIVE)


def test_collect_and_acknowledge_check_the_kind_of_request(
    cluster: Cluster,
) -> None:
    now = cluster.clock.now_ms()
    ack = ack_request(BOB, now, [make_outgoing().message_id])
    with pytest.raises(ValueError):
        cluster.client.collect(ack)
    with pytest.raises(ValueError):
        cluster.client.acknowledge(collect_request(BOB, now))


# ================= directory =================
def test_publish_is_accepted_with_two_nodes_down_but_not_with_three(
    cluster: Cluster,
) -> None:
    for node in FIVE[:2]:
        cluster.gateway.set_down(node)
    assert cluster.client.publish_record(
        signed_record(ALICE, cluster.clock.now_ms(), version=1)
    ).accepted
    cluster.gateway.set_down(FIVE[2])
    assert not cluster.client.publish_record(
        signed_record(ALICE, cluster.clock.now_ms(), version=2)
    ).accepted


def test_resolve_returns_the_highest_version_even_if_a_node_is_behind(
    cluster: Cluster,
) -> None:
    now = cluster.clock.now_ms()
    behind = cluster.ranked_for(ALICE.user_id)[0]
    for node in FIVE:  # v1 everywhere (a write may stop after 3 nodes)
        cluster.gateway.publish_record([node], signed_record(ALICE, now), 1, 1_000)
    cluster.gateway.set_down(behind)
    v2 = signed_record(ALICE, now, version=2)
    assert cluster.client.publish_record(v2).accepted
    cluster.gateway.set_up(behind)  # still holds v1

    assert cluster.client.resolve(ALICE.user_id) == v2


def test_resolve_of_an_unknown_user_is_none(cluster: Cluster) -> None:
    assert cluster.client.resolve(BOB.user_id) is None


def test_resolve_with_every_node_down_is_none(cluster: Cluster) -> None:
    cluster.client.publish_record(signed_record(ALICE, cluster.clock.now_ms()))
    for node in FIVE:
        cluster.gateway.set_down(node)
    assert cluster.client.resolve(ALICE.user_id) is None


class _LyingGateway(InMemoryNodeGateway):
    """Every node answers ``resolve_record`` with the same given record."""

    def __init__(
        self, nodes: list[NodeId], clock: ManualClock, lie: DirectoryRecord
    ) -> None:
        super().__init__(nodes, clock, FakeCrypto())
        self._lie = lie

    def resolve_record(
        self,
        nodes: Sequence[NodeId],
        user_id: UserId,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[DirectoryRecord | None]]:
        return [NodeReply(node=n, ok=True, value=self._lie) for n in nodes]


Lie = Callable[[DirectoryRecord], DirectoryRecord]


def _resolve_with_lie(make_lie: Lie | None) -> DirectoryRecord | None:
    clock = ManualClock()
    now = clock.now_ms()
    real = signed_record(ALICE, now, version=1)
    lie = make_lie(real) if make_lie is not None else real
    gateway = _LyingGateway(FIVE, clock, lie)
    client = QuorumClient(gateway, MembershipService(clock), FakeCrypto(), clock)
    return client.resolve(ALICE.user_id)


def test_the_client_accepts_a_genuine_record_from_the_nodes() -> None:
    assert _resolve_with_lie(None) is not None


@pytest.mark.parametrize(
    "make_lie",
    [
        pytest.param(lambda r: replace(r, version=99), id="altered version"),
        pytest.param(lambda r: replace(r, signature=b"forged"), id="bad signature"),
        pytest.param(
            lambda r: signed_record(BOB, r.expires_at_ms - 60_000, version=9),
            id="another user's record",
        ),
        pytest.param(
            lambda r: replace(r, expires_at_ms=r.expires_at_ms - 60_000),
            id="expired (and so altered)",
        ),
    ],
)
def test_the_client_ignores_records_a_node_cannot_prove(make_lie: Lie) -> None:
    assert _resolve_with_lie(make_lie) is None


def test_the_client_ignores_a_genuine_but_expired_record() -> None:
    clock = ManualClock()
    expired = signed_record(ALICE, clock.now_ms() - 120_000)  # lease ended 60 s ago
    gateway = _LyingGateway(FIVE, clock, expired)
    client = QuorumClient(gateway, MembershipService(clock), FakeCrypto(), clock)
    assert client.resolve(ALICE.user_id) is None


# ================= membership upkeep =================
def test_refresh_membership_revives_a_dead_node_that_came_back(
    cluster: Cluster,
) -> None:
    node = FIVE[0]
    cluster.declare_dead(node)
    assert node not in cluster.membership.get_active_nodes(FIVE)
    cluster.gateway.set_up(node)

    alive = cluster.client.refresh_membership()

    assert set(alive) == set(FIVE)
    assert cluster.membership.get_state(node) is NodeState.ALIVE


def test_a_ping_changes_nothing_until_its_replies_are_observed(
    cluster: Cluster,
) -> None:
    """``ping_all`` may run outside the client's lock: only ``observe_pings`` writes."""
    node = FIVE[0]
    cluster.declare_dead(node)
    cluster.gateway.set_up(node)

    replies = cluster.client.ping_all()
    assert cluster.membership.get_state(node) is NodeState.DEAD  # untouched

    assert set(cluster.client.observe_pings(replies)) == set(FIVE)
    assert cluster.membership.get_state(node) is NodeState.ALIVE


@pytest.mark.parametrize(
    "kwargs",
    [
        {"replicas": 0},
        {"write_quorum": 0},
        {"timeout_ms": 0},
        {"replicas": 3, "write_quorum": 4},
        {"timeout_ms": 1.5},
        {"read_quorum": 0},
        {"read_quorum": 1.5},
        {"read_quorum": 6},  # more than the 5 replicas
        {"write_quorum": 2, "read_quorum": 3},  # 2 + 3 = 5: may miss a write
    ],
)
def test_invalid_policies_are_rejected(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        QuorumPolicy(**kwargs)


# ================= reads end with the read quorum (task 2.2) =================
class RecordingGateway(InMemoryNodeGateway):
    """Remembers the ``required`` of every read."""

    def __init__(self, nodes: list[NodeId], clock: ManualClock) -> None:
        super().__init__(nodes, clock, FakeCrypto())
        self.required: list[int] = []

    def collect(
        self,
        nodes: Sequence[NodeId],
        request: MailboxRequest,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[list[Envelope]]]:
        self.required.append(required)
        return super().collect(nodes, request, required, timeout_ms)

    def resolve_record(
        self,
        nodes: Sequence[NodeId],
        user_id: UserId,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[DirectoryRecord | None]]:
        self.required.append(required)
        return super().resolve_record(nodes, user_id, required, timeout_ms)


def reads_with(policy: QuorumPolicy | None, dead: int = 0) -> list[int]:
    """The ``required`` of a collect and a resolve, with ``dead`` nodes DEAD."""
    cluster = Cluster(FIVE)
    gateway = RecordingGateway(FIVE, cluster.clock)
    cluster.gateway = gateway
    cluster.client = QuorumClient(
        gateway, cluster.membership, FakeCrypto(), cluster.clock, policy
    )
    for node in FIVE[:dead]:
        cluster.declare_dead(node)
    cluster.client.collect(collect_request(BOB, cluster.clock.now_ms()))
    cluster.client.resolve(ALICE.user_id)
    return gateway.required


def test_reads_end_with_three_answers_or_with_every_live_node() -> None:
    assert reads_with(None) == [3, 3]  # 5 asked, the first 3 answers are enough
    assert reads_with(None, dead=3) == [2, 2]  # only 2 left: both are needed


def test_without_a_read_quorum_reads_wait_for_every_node() -> None:
    """``read_quorum=None``, as on Ray (phase 1)."""
    assert reads_with(QuorumPolicy(read_quorum=None)) == [5, 5]


# ======== logs: quorum.write / quorum.write_failed (docs/logging.md) ========
@pytest.fixture
def debug_logs(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    caplog.set_level(logging.DEBUG, logger="p08")
    return caplog


def test_an_accepted_deposit_is_logged_with_its_nodes(
    cluster: Cluster, debug_logs: pytest.LogCaptureFixture
) -> None:
    envelope = make_outgoing().envelope
    result = cluster.client.deposit(envelope)

    assert has_event(
        debug_logs,
        "quorum.write",
        kind=WriteKind.DEPOSIT,
        msg=envelope.message_id,
        asked=result.asked,
        confirmed_by=result.confirmed_by,
        outcome=WriteOutcome.ACCEPTED,
    )


def test_a_deposit_without_quorum_is_a_warning_with_the_same_fields(
    cluster: Cluster, debug_logs: pytest.LogCaptureFixture
) -> None:
    for node in cluster.ranked_for(BOB.user_id)[:3]:
        cluster.gateway.set_down(node)
    envelope = make_outgoing().envelope

    cluster.client.deposit(envelope)

    [(name, fields)] = [e for e in events(debug_logs) if e[0].startswith("quorum.")]
    assert name == "quorum.write_failed"  # never ALSO quorum.write
    assert fields["kind"] is WriteKind.DEPOSIT
    assert fields["msg"] == envelope.message_id
    assert fields["outcome"] is WriteOutcome.NO_QUORUM
    assert len(fields["asked"]) == 5
    assert len(fields["confirmed_by"]) == 2
    [record] = [r for r in debug_logs.records if r.getMessage() == name]
    assert record.levelno == logging.WARNING


def test_a_publish_is_logged_with_the_user_not_a_message(
    cluster: Cluster, debug_logs: pytest.LogCaptureFixture
) -> None:
    record = signed_record(ALICE, cluster.clock.now_ms())
    cluster.client.publish_record(record)

    [(_, fields)] = [e for e in events(debug_logs) if e[0] == "quorum.write"]
    assert fields["kind"] is WriteKind.PUBLISH
    assert fields["user"] == ALICE.user_id
    assert "msg" not in fields
    assert fields["outcome"] is WriteOutcome.ACCEPTED


def test_a_write_with_no_live_node_is_still_logged(
    cluster: Cluster, debug_logs: pytest.LogCaptureFixture
) -> None:
    for node in FIVE:
        cluster.declare_dead(node)
    cluster.client.deposit(make_outgoing().envelope)
    assert has_event(
        debug_logs, "quorum.write_failed", asked=(), outcome=WriteOutcome.NO_QUORUM
    )


def test_each_write_is_logged_once_and_reads_are_not(
    cluster: Cluster, debug_logs: pytest.LogCaptureFixture
) -> None:
    message = make_outgoing()
    cluster.client.deposit_outgoing(message)  # goes through deposit(): one event
    cluster.client.collect(collect_request(BOB, cluster.clock.now_ms()))
    cluster.client.resolve(ALICE.user_id)
    assert event_names(debug_logs).count("quorum.write") == 1
