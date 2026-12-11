"""The service node over our RPC: each method, its errors, and big collects."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from source.adapters.memory.clock import ManualClock
from source.adapters.memory.crypto import FakeCrypto
from source.adapters.system.net.node_server import NodeServer
from source.adapters.system.net.rpc import Outcome, RpcClient
from source.adapters.system.service_node import ServiceNode
from source.domain import directory
from source.domain.cluster import ClusterMap, parse_cluster_map
from source.domain.endpoint import Endpoint
from source.domain.envelope import MAX_CIPHERTEXT_BYTES, Envelope
from source.domain.identifiers import MessageId
from source.domain.node_id import NodeId
from source.domain.node_replies import (
    ACKNOWLEDGE,
    COLLECT,
    DEPOSIT,
    LIST_NODES,
    PING,
    PUBLISH_RECORD,
    RESOLVE_RECORD,
    UNREACHABLE,
    ErrorCode,
    ValueCodec,
    reply_from_result,
)
from source.domain.records import NodeReply, PutOutcome
from tests.contracts.mailbox_store_contract import make_envelope
from tests.support.builders import (
    ALICE,
    BOB,
    ack_request,
    collect_request,
    signed_record,
)

NODE = NodeId("node-1")
CLUSTER = parse_cluster_map(
    {
        "version": 3,
        "nodes": [
            {"id": f"node-{i}", "address": f"127.0.0.1:{7100 + i}"} for i in range(1, 6)
        ],
        "seeds": ["node-1", "node-2"],
    }
)


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
def server(tmp_path: Path, clock: ManualClock) -> Iterator[NodeServer]:
    node = ServiceNode(
        NODE.value,
        str(tmp_path),
        crypto=FakeCrypto(),
        clock=clock,
        purge_interval_ms=None,
    )
    with NodeServer(node, CLUSTER, "127.0.0.1", 0) as srv:
        yield srv


@pytest.fixture
def client() -> Iterator[RpcClient]:
    with RpcClient() as cli:
        yield cli


def call(client: RpcClient, server: NodeServer, method: str, args: bytes) -> Outcome:
    return client.call(Endpoint("127.0.0.1", server.address[1]), method, args, 5000)


def ask(
    client: RpcClient, server: NodeServer, codec: ValueCodec[Any], args: bytes = b""
) -> NodeReply[Any]:
    """Call ``codec.method`` and read its result as the client will."""
    outcome = call(client, server, codec.method, args)
    assert outcome.result is not None, outcome
    return reply_from_result(outcome.result, NODE, codec)


def error_of(client: RpcClient, server: NodeServer, method: str, args: bytes) -> Any:
    outcome = call(client, server, method, args)
    assert outcome.error is not None, outcome
    return outcome.error


# ============================ each method ============================
def test_ping_answers_with_this_node(server: NodeServer, client: RpcClient) -> None:
    reply = ask(client, server, PING)
    assert reply.ok and reply.node == NODE and reply.value is None


def test_list_nodes_answers_the_static_list(
    server: NodeServer, client: RpcClient
) -> None:
    """The configuration's list, with addresses, version and seeds (D3)."""
    reply = ask(client, server, LIST_NODES)
    assert reply.ok
    assert reply.value == CLUSTER
    assert isinstance(reply.value, ClusterMap)


def test_a_deposited_envelope_is_collected_and_acknowledged(
    server: NodeServer, client: RpcClient, clock: ManualClock
) -> None:
    envelope = make_envelope()
    assert ask(client, server, DEPOSIT, envelope.to_bytes()).value is PutOutcome.STORED
    assert (
        ask(client, server, DEPOSIT, envelope.to_bytes()).value
        is PutOutcome.ALREADY_PRESENT
    )

    request = collect_request(BOB, clock.now_ms()).to_bytes()
    assert ask(client, server, COLLECT, request).value == [envelope]

    ack = ack_request(BOB, clock.now_ms(), [envelope.message_id]).to_bytes()
    assert ask(client, server, ACKNOWLEDGE, ack).value == 1
    again = collect_request(BOB, clock.now_ms()).to_bytes()
    assert ask(client, server, COLLECT, again).value == []


def test_a_published_record_is_resolved(
    server: NodeServer, client: RpcClient, clock: ManualClock
) -> None:
    record = signed_record(ALICE, clock.now_ms())
    assert ask(client, server, PUBLISH_RECORD, directory.to_bytes(record)).value is True
    user = ALICE.user_id.value.encode("ascii")
    assert ask(client, server, RESOLVE_RECORD, user).value == record
    nobody = BOB.user_id.value.encode("ascii")
    assert ask(client, server, RESOLVE_RECORD, nobody).value is None


# ============================ the errors ============================
@pytest.mark.parametrize(
    ("method", "args"),
    [
        ("ping", b"x"),
        ("list_nodes", b"x"),
        ("deposit", b""),
        ("deposit", b"not an envelope"),
        ("collect", b"{}"),
        ("acknowledge", b"\x00"),
        ("publish_record", b'{"v":1}'),
        ("resolve_record", b"not-a-user-id"),
        ("resolve_record", "ñ".encode()),  # not ASCII
    ],
)
def test_args_that_cannot_be_read_are_malformed(
    server: NodeServer, client: RpcClient, method: str, args: bytes
) -> None:
    error = error_of(client, server, method, args)
    assert error.code is ErrorCode.MALFORMED
    assert call(client, server, "ping", b"").ok  # the node goes on


def test_a_refusal_of_the_mailbox_rules_is_denied_with_its_reason(
    server: NodeServer, client: RpcClient, clock: ManualClock
) -> None:
    request = collect_request(BOB, clock.now_ms()).to_bytes()
    assert ask(client, server, COLLECT, request).ok
    replayed = error_of(client, server, "collect", request)
    assert replayed.code is ErrorCode.DENIED
    assert replayed.message == "replayed"

    ack = ack_request(BOB, clock.now_ms(), [MessageId.new()]).to_bytes()
    assert ask(client, server, ACKNOWLEDGE, ack).ok
    assert error_of(client, server, "acknowledge", ack).message == "replayed"


def test_a_stale_record_is_denied(
    server: NodeServer, client: RpcClient, clock: ManualClock
) -> None:
    newer = signed_record(ALICE, clock.now_ms(), version=2)
    older = signed_record(ALICE, clock.now_ms(), version=1)
    assert ask(client, server, PUBLISH_RECORD, directory.to_bytes(newer)).ok
    error = error_of(client, server, "publish_record", directory.to_bytes(older))
    assert error.code is ErrorCode.DENIED
    assert error.message == "rejected_stale"


def test_a_database_failure_is_an_internal_error(
    server: NodeServer, client: RpcClient
) -> None:
    server.node._mailbox_store.close()  # the next write fails with StoreError
    error = error_of(client, server, "deposit", make_envelope().to_bytes())
    assert error.code is ErrorCode.INTERNAL
    assert error.message == ""  # never the details


def test_the_answer_says_which_node_gave_it(
    server: NodeServer, client: RpcClient
) -> None:
    """A client that called node-2 at this address does not count it as node-2."""
    outcome = call(client, server, "ping", b"")
    assert outcome.result is not None
    reply = reply_from_result(outcome.result, NodeId("node-2"), PING)
    assert not reply.ok and not reply.refused
    assert "node-1" in (reply.error or "")


# ============================ big collects ============================
def big_envelope(index: int) -> Envelope:
    return Envelope.build(
        message_id=MessageId.new(),
        sender=ALICE.user_id,
        receiver=BOB.user_id,
        ciphertext=bytes([index]) * MAX_CIPHERTEXT_BYTES,
        sign=lambda _bytes: b"sig",
    )


def test_a_collect_that_does_not_fit_sends_the_oldest_that_fit(
    server: NodeServer, client: RpcClient, clock: ManualClock
) -> None:
    envelopes = [big_envelope(i) for i in range(10)]
    for envelope in envelopes:
        assert ask(client, server, DEPOSIT, envelope.to_bytes()).ok
        clock.advance(1)  # a clear order of arrival

    first = ask(
        client, server, COLLECT, collect_request(BOB, clock.now_ms()).to_bytes()
    )
    assert 0 < len(first.value) < len(envelopes)
    assert first.value == envelopes[: len(first.value)]

    ids = [e.message_id for e in first.value]
    ask(client, server, ACKNOWLEDGE, ack_request(BOB, clock.now_ms(), ids).to_bytes())
    rest = ask(client, server, COLLECT, collect_request(BOB, clock.now_ms()).to_bytes())
    assert rest.value is not None
    assert rest.value[0] == envelopes[len(first.value)]  # nothing was lost


# ============================ the server ============================
def test_a_node_outside_the_list_cannot_be_served(tmp_path: Path) -> None:
    node = ServiceNode("node-9", str(tmp_path), purge_interval_ms=None)
    with pytest.raises(ValueError, match="node-9"):
        NodeServer(node, CLUSTER, "127.0.0.1", 0)
    node.close()


def test_closing_the_server_stops_answering_and_closes_the_node(
    server: NodeServer, client: RpcClient
) -> None:
    address = Endpoint("127.0.0.1", server.address[1])
    server.close()
    server.close()  # twice is fine
    assert client.call(address, "ping", b"", 500).failure == UNREACHABLE
    with pytest.raises(Exception):  # noqa: B017 - the store is closed
        server.node.deposit(make_envelope().to_bytes())
