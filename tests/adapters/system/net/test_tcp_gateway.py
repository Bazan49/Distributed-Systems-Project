"""TcpNodeGateway against real nodes on free ports.

Acceptance criterion (task 1B.5): it passes the contract of the port, the
same ``NodeGatewayContract`` the in-memory and Ray gateways pass. Each node
is a real ``ServiceNode`` with its SQLite files, served by ``NodeServer`` on
a free port of 127.0.0.1.

Plus what the contract cannot see: one deadline for the whole call, returning
with 2 of 3 while the third call goes on, nodes that are slow, busy or lie,
and learning the list of nodes from the seeds.
"""

from __future__ import annotations

import logging
import socket
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from source.adapters.memory.crypto import FakeCrypto
from source.adapters.system.clock import SystemClock
from source.adapters.system.net.fault_hooks import (
    Action,
    FaultHooks,
    FaultRule,
    destinations,
    write_rules,
)
from source.adapters.system.net.node_server import NodeServer
from source.adapters.system.net.rpc import Refused, RpcClient, RpcServer
from source.adapters.system.net.tcp_gateway import (
    UNKNOWN_NODE,
    DiscoveryError,
    TcpNodeGateway,
)
from source.adapters.system.service_node import ServiceNode
from source.application.ports import ClockPort, NodeGatewayPort
from source.application.use_cases.membership import MembershipService
from source.application.use_cases.quorum import QuorumClient
from source.domain.cluster import ClusterMap, parse_cluster_map
from source.domain.endpoint import Endpoint
from source.domain.membership import NodeState
from source.domain.node_id import NodeId
from source.domain.node_replies import (
    PING,
    TIMEOUT,
    UNREACHABLE,
    ErrorCode,
    NodeError,
    encode_result,
)
from source.domain.outgoing_status import OutgoingStatus
from tests.contracts.mailbox_store_contract import make_envelope
from tests.contracts.node_gateway_contract import (
    GatewayHarness,
    NodeGatewayContract,
    eventually,
)
from tests.support.builders import (
    ALICE,
    BOB,
    ack_request,
    collect_request,
    make_outgoing,
    signed_record,
)
from tests.support.logs import has_event

TIMEOUT_MS = 2_000


def free_ports(count: int) -> list[int]:
    """Ports where nobody listens (they were free a moment ago)."""
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def cluster_of(ports: dict[NodeId, int], seeds: int = 1) -> ClusterMap:
    return parse_cluster_map(
        {
            "version": 1,
            "nodes": [
                {"id": node.value, "address": f"127.0.0.1:{port}"}
                for node, port in ports.items()
            ],
            "seeds": [node.value for node in list(ports)[:seeds]],
        }
    )


class TcpHarness:
    """Real nodes (3 by default) on free ports, that can be stopped and restarted."""

    def __init__(self, data_dir: Path, count: int = 3) -> None:
        self.nodes = [NodeId(f"node-{i}") for i in range(1, count + 1)]
        self.clock: ClockPort = SystemClock()
        ports = free_ports(count)
        self.cluster = cluster_of(dict(zip(self.nodes, ports, strict=True)))
        self._data_dir = data_dir
        self.servers = {node: self._start(node) for node in self.nodes}
        self.gateway: NodeGatewayPort = TcpNodeGateway(self.cluster)

    def _start(self, node: NodeId) -> NodeServer:
        """Serve ``node`` over its folder: started again, it finds its data."""
        service = ServiceNode(
            node.value, str(self._data_dir), crypto=FakeCrypto(), purge_interval_ms=None
        )
        address = self.cluster.address_of(node)
        return NodeServer(service, self.cluster, address.host, address.port)

    def set_down(self, node: NodeId) -> None:
        """Stop the node: its port no longer answers."""
        self.servers[node].close()

    def set_up(self, node: NodeId) -> None:
        self.servers[node] = self._start(node)

    def close(self) -> None:
        for server in self.servers.values():
            server.close()
        assert isinstance(self.gateway, TcpNodeGateway)
        self.gateway.close()


@pytest.fixture
def tcp_harness(tmp_path: Path) -> Iterator[TcpHarness]:
    harness = TcpHarness(tmp_path)
    yield harness
    harness.close()


# ================= acceptance criterion: the contract =================
class TestTcpNodeGateway(NodeGatewayContract):
    @pytest.fixture
    def harness(self, tcp_harness: TcpHarness) -> GatewayHarness:
        return tcp_harness


# ================= beyond the contract =================
def test_with_two_of_three_it_returns_early_but_the_third_still_stores(
    tcp_harness: TcpHarness,
) -> None:
    gateway = tcp_harness.gateway
    envelope = make_envelope()
    replies = gateway.deposit(tcp_harness.nodes, envelope, 2, TIMEOUT_MS)
    assert sum(r.ok for r in replies) >= 2

    def three_copies() -> bool:  # the third call was not cancelled
        request = collect_request(BOB, tcp_harness.clock.now_ms())
        held = gateway.collect(tcp_harness.nodes, request, 3, TIMEOUT_MS)
        return sum(r.ok and r.value == [envelope] for r in held) == 3

    assert eventually(three_copies)


def test_a_stopped_node_is_unreachable_and_answers_again_when_it_returns(
    tcp_harness: TcpHarness,
) -> None:
    node = tcp_harness.nodes[0]
    gateway = tcp_harness.gateway
    assert gateway.ping([node], TIMEOUT_MS)[0].ok  # a connection is now open
    tcp_harness.set_down(node)
    [down] = gateway.ping([node], TIMEOUT_MS)
    assert not down.ok and not down.refused and down.error == UNREACHABLE
    tcp_harness.set_up(node)
    assert eventually(lambda: gateway.ping([node], TIMEOUT_MS)[0].ok)


def test_an_unknown_node_is_not_called(tcp_harness: TcpHarness) -> None:
    ghost = NodeId("ghost")
    replies = tcp_harness.gateway.ping([ghost, tcp_harness.nodes[0]], TIMEOUT_MS)
    assert [r.node for r in replies] == [ghost, tcp_harness.nodes[0]]
    assert replies[0].error == UNKNOWN_NODE and not replies[0].refused
    assert replies[1].ok


def test_the_list_is_the_static_one_even_with_nodes_down(
    tcp_harness: TcpHarness,
) -> None:
    tcp_harness.set_down(tcp_harness.nodes[0])
    assert tcp_harness.gateway.list_nodes() == tcp_harness.nodes  # D3


def test_with_five_real_nodes_two_down_accept_and_three_down_do_not(
    tmp_path: Path,
) -> None:
    """The plan's "done when" for task 2.1 (D5: 5 replicas, accepted with 3)."""
    harness = TcpHarness(tmp_path, count=5)
    try:
        clock = SystemClock()
        client = QuorumClient(
            harness.gateway, MembershipService(clock), FakeCrypto(), clock
        )
        for node in harness.nodes[:2]:
            harness.set_down(node)
        assert client.deposit(make_outgoing().envelope).accepted
        harness.set_down(harness.nodes[2])
        queued = client.deposit_outgoing(make_outgoing())
        assert queued.status is OutgoingStatus.QUEUED  # stays in the send queue
    finally:
        harness.close()


def test_a_node_that_never_answers_does_not_hold_up_a_read(tmp_path: Path) -> None:
    """The plan's "done when" for task 2.2: reads end with 3 answers (D5)."""
    harness = TcpHarness(tmp_path, count=5)
    silent = harness.nodes[4]
    harness.set_down(silent)
    address = harness.cluster.address_of(silent)
    try:
        # It takes the connection and the request, and never answers.
        with socket.create_server((address.host, address.port)):
            clock = SystemClock()
            client = QuorumClient(
                harness.gateway, MembershipService(clock), FakeCrypto(), clock
            )
            message = make_outgoing()
            assert client.deposit(message.envelope).accepted
            record = signed_record(ALICE, clock.now_ms())
            assert client.publish_record(record).accepted

            started = time.monotonic()
            collected = client.collect(collect_request(BOB, clock.now_ms()))
            resolved = client.resolve(ALICE.user_id)
            took = time.monotonic() - started

            assert silent in collected.asked and silent not in collected.answered_by
            assert list(collected.envelopes) == [message.envelope]
            assert resolved == record
            assert took < 1.0  # each read alone could wait 2 s for that node
    finally:
        harness.close()


def test_acknowledging_does_not_wait_for_a_node_that_never_answers(
    tmp_path: Path,
) -> None:
    """The plan's "done when" for task 2.3: confirming never holds the client."""
    harness = TcpHarness(tmp_path, count=5)
    silent = harness.nodes[4]
    harness.set_down(silent)
    address = harness.cluster.address_of(silent)
    try:
        with socket.create_server((address.host, address.port)):  # never answers
            clock = SystemClock()
            client = QuorumClient(
                harness.gateway, MembershipService(clock), FakeCrypto(), clock
            )
            message = make_outgoing()
            assert client.deposit(message.envelope).accepted

            ack = ack_request(BOB, clock.now_ms(), [message.message_id])
            started = time.monotonic()
            asked = client.acknowledge(ack)
            assert time.monotonic() - started < 0.2  # its timeout is 2 s
            assert silent in asked

            def deleted() -> bool:  # by the nodes that answer
                request = collect_request(BOB, clock.now_ms())
                return client.collect(request).envelopes == ()

            assert eventually(deleted)
    finally:
        harness.close()


def test_a_real_node_past_its_limit_is_busy_alive_and_goes_on(
    tmp_path: Path,
) -> None:
    """
    A real node that is past its limit is busy, alive, and goes on.
    node-1 takes one connection at most, and another client holds it. To the
    gateway it answers busy at once: the write still gets its 3 of 5, the
    membership keeps node-1 alive (busy is an answer), node-1 goes on serving
    the connection it has, and once that one goes there is room again.
    """
    harness = TcpHarness(tmp_path, count=5)
    busy = harness.nodes[0]
    holder = TcpNodeGateway(harness.cluster)
    try:
        harness.set_down(busy)
        address = harness.cluster.address_of(busy)
        service = ServiceNode(
            busy.value, str(tmp_path), crypto=FakeCrypto(), purge_interval_ms=None
        )
        harness.servers[busy] = NodeServer(
            service, harness.cluster, address.host, address.port, max_connections=1
        )
        assert holder.ping([busy], TIMEOUT_MS)[0].ok  # takes the only connection

        [reply] = harness.gateway.ping([busy], TIMEOUT_MS)
        assert not reply.ok and reply.refused
        assert reply.error is not None and reply.error.startswith("node_error:busy")

        clock = SystemClock()
        membership = MembershipService(clock)
        client = QuorumClient(harness.gateway, membership, FakeCrypto(), clock)
        assert client.deposit(make_outgoing().envelope).accepted
        assert busy not in client.refresh_membership()  # not ok...
        assert membership.get_state(busy) is NodeState.ALIVE  # ...but alive

        assert holder.ping([busy], TIMEOUT_MS)[0].ok  # it goes on serving
        holder.close()
        assert eventually(lambda: harness.gateway.ping([busy], TIMEOUT_MS)[0].ok)
    finally:
        holder.close()
        harness.close()


def test_with_a_partition_two_three_each_side_only_reaches_its_own(
    tmp_path: Path,
) -> None:
    """A partition 2|3 with 5 real nodes, and back.

    Two devices, each with its own RPC client and its own rules: the left
    one blocks nodes 3, 4 and 5, the right one nodes 1 and 2. Each reaches
    only its side; only the side with 3 nodes accepts a write. Once the
    rules are removed, both reach the 5 again.
    """
    harness = TcpHarness(tmp_path / "nodes", count=5)
    left_nodes, right_nodes = harness.nodes[:2], harness.nodes[2:]
    side = {"left": tmp_path / "left.faults", "right": tmp_path / "right.faults"}
    write_rules(side["left"], [block_rule(harness, right_nodes)])
    write_rules(side["right"], [block_rule(harness, left_nodes)])
    gateways = {
        name: TcpNodeGateway(harness.cluster, RpcClient(FaultHooks(path)))
        for name, path in side.items()
    }
    try:

        def reached(name: str) -> list[NodeId]:
            replies = gateways[name].ping(harness.nodes, TIMEOUT_MS)
            return [reply.node for reply in replies if reply.ok]

        assert reached("left") == left_nodes
        assert reached("right") == right_nodes

        clock = SystemClock()

        def accepts(name: str) -> bool:
            client = QuorumClient(
                gateways[name], MembershipService(clock), FakeCrypto(), clock
            )
            return client.deposit(make_outgoing().envelope).accepted

        assert not accepts("left")  # 2 of 5: not accepted, it stays queued
        assert accepts("right")  # 3 of 5

        for path in side.values():
            path.unlink()
        assert reached("left") == harness.nodes
        assert reached("right") == harness.nodes
    finally:
        for gateway in gateways.values():
            gateway.close()
        harness.close()


def block_rule(harness: TcpHarness, nodes: list[NodeId]) -> FaultRule:
    return FaultRule(
        destinations([harness.cluster.address_of(node) for node in nodes]),
        Action.BLOCK,
    )


def test_bad_timeouts_are_a_bug_of_the_caller(tcp_harness: TcpHarness) -> None:
    with pytest.raises(ValueError):
        tcp_harness.gateway.ping(tcp_harness.nodes, -1)
    request = collect_request(BOB, tcp_harness.clock.now_ms())
    with pytest.raises(ValueError):
        tcp_harness.gateway.acknowledge(tcp_harness.nodes, request, -1)


def test_no_time_at_all_is_a_timeout_for_every_node(tcp_harness: TcpHarness) -> None:
    replies = tcp_harness.gateway.ping(tcp_harness.nodes, 0)
    assert [r.error for r in replies] == [TIMEOUT] * 3
    request = collect_request(BOB, tcp_harness.clock.now_ms())
    tcp_harness.gateway.acknowledge(tcp_harness.nodes, request, 0)  # sends nothing
    tcp_harness.gateway.acknowledge([NodeId("ghost")], request, TIMEOUT_MS)


# ---- nodes that misbehave, played by an RPC server at a node's address ----
NODE = NodeId("node-1")


@pytest.fixture
def fake_node() -> Iterator[Callable[[Callable[[bytes], bytes]], TcpNodeGateway]]:
    """A gateway whose only node answers ``ping`` with the given function."""
    servers: list[RpcServer] = []
    gateways: list[TcpNodeGateway] = []

    def make(ping: Callable[[bytes], bytes]) -> TcpNodeGateway:
        server = RpcServer("127.0.0.1", 0, {"ping": ping})
        servers.append(server)
        gateway = TcpNodeGateway(cluster_of({NODE: server.address[1]}))
        gateways.append(gateway)
        return gateway

    yield make
    for gateway in gateways:
        gateway.close()
    for server in servers:
        server.close()


def test_a_slow_node_is_a_timeout_within_the_deadline(
    fake_node: Callable[[Callable[[bytes], bytes]], TcpNodeGateway],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="p08")

    def slow(_args: bytes) -> bytes:
        time.sleep(1)
        return encode_result(NODE, PING, None)

    gateway = fake_node(slow)
    started = time.monotonic()
    [reply] = gateway.ping([NODE], 200)
    assert time.monotonic() - started < 0.6
    assert reply.error == TIMEOUT and not reply.refused
    assert has_event(
        caplog, "node.call_timeout", node=NODE, method="ping", timeout_ms=200
    )


def test_a_busy_node_is_alive_but_not_ok(
    fake_node: Callable[[Callable[[bytes], bytes]], TcpNodeGateway],
) -> None:
    def busy(_args: bytes) -> bytes:
        raise Refused(NodeError.of(ErrorCode.BUSY, "queue full"))

    [reply] = fake_node(busy).ping([NODE], TIMEOUT_MS)
    assert not reply.ok and reply.refused  # answered: membership keeps it alive
    assert reply.error == "node_error:busy: queue full"


def test_an_answer_from_another_node_is_not_counted(
    fake_node: Callable[[Callable[[bytes], bytes]], TcpNodeGateway],
) -> None:
    """A wrong address in the list cannot make one node count twice."""
    gateway = fake_node(lambda _args: encode_result(NodeId("node-2"), PING, None))
    [reply] = gateway.ping([NODE], TIMEOUT_MS)
    assert not reply.ok and not reply.refused
    assert (reply.error or "").startswith("invalid answer")


def test_an_unreadable_answer_is_not_counted(
    fake_node: Callable[[Callable[[bytes], bytes]], TcpNodeGateway],
) -> None:
    [reply] = fake_node(lambda _args: b"garbage").ping([NODE], TIMEOUT_MS)
    assert not reply.ok and not reply.refused
    assert (reply.error or "").startswith("invalid answer")


# ================= discovery from the seeds =================
def seeds_of(harness: TcpHarness, count: int) -> list[tuple[NodeId, Endpoint]]:
    return [(n, harness.cluster.address_of(n)) for n in harness.nodes[:count]]


def test_the_list_is_learnt_from_one_live_seed(tcp_harness: TcpHarness) -> None:
    tcp_harness.set_down(tcp_harness.nodes[0])
    gateway = TcpNodeGateway.from_seeds(seeds_of(tcp_harness, 2), TIMEOUT_MS)
    try:
        assert gateway.cluster == tcp_harness.cluster
        assert gateway.ping(tcp_harness.nodes[1:], TIMEOUT_MS)[0].ok
    finally:
        gateway.close()


def test_without_a_live_seed_discovery_fails(tcp_harness: TcpHarness) -> None:
    for node in tcp_harness.nodes[:2]:
        tcp_harness.set_down(node)
    with pytest.raises(DiscoveryError, match="unreachable"):
        TcpNodeGateway.from_seeds(seeds_of(tcp_harness, 2), TIMEOUT_MS)
    with pytest.raises(DiscoveryError, match="no seeds"):
        TcpNodeGateway.from_seeds([], TIMEOUT_MS)
    with pytest.raises(ValueError):
        TcpNodeGateway.from_seeds(seeds_of(tcp_harness, 2), -1)


def test_a_seed_that_answers_as_another_node_is_not_believed(
    tcp_harness: TcpHarness,
) -> None:
    """A seed listed with node-2's address but called as node-1."""
    wrong = [
        (tcp_harness.nodes[0], tcp_harness.cluster.address_of(tcp_harness.nodes[1]))
    ]
    with pytest.raises(DiscoveryError, match="invalid answer"):
        TcpNodeGateway.from_seeds(wrong, TIMEOUT_MS)
