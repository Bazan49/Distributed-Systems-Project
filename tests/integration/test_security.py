"""Attacks on a running cluster: every one is refused and logged, with no secrets.

Real processes: 5 nodes, alice and bob. An outsider, carla, has her own key
pair and talks to the nodes and devices directly, without a device of hers:

- she replays a mailbox request to a node that restarted in between;
- she asks for bob's mailbox, and tries to delete what waits in it;
- she publishes bob's presence with her own address in it;
- she listens at bob's address while he is away and answers alice's direct
  send with an acknowledgement that bob did not sign.

Each case checks the refusal itself, that nothing changed (no envelope
handed over or deleted, no record replaced, no message marked delivered),
and the warning in the log of the process that refused it. The last test
reads every log of the cluster for the secrets that went through it.
"""

from __future__ import annotations

import base64
import json
import threading
from collections.abc import Iterator
from dataclasses import replace
from typing import Any

import pytest

from source.adapters.system.clock import SystemClock
from source.adapters.system.crypto import NaClCrypto
from source.adapters.system.net.rpc import RpcClient, RpcServer
from source.adapters.system.net.tcp_gateway import TcpNodeGateway
from source.adapters.system.net.tcp_peer_transport import DELIVER
from source.composition.launcher import LocalCluster
from source.composition.local_faults import LocalFaults
from source.domain.canonical import b64e
from source.domain.direct_ack import DirectAck
from source.domain.endpoint import Endpoint
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from source.domain.mailbox_access import MailboxAction, MailboxRequest
from source.domain.node_id import NodeId
from source.domain.node_replies import ACKNOWLEDGE, ErrorCode
from source.domain.outgoing_status import OutgoingStatus
from source.domain.records import DirectoryRecord, KeyPair, NodeReply
from tests.support.local_cluster import LaunchCluster
from tests.support.people import PASSWORD, People, copies_of, nodes_of, until

TIMEOUT_MS = 2000
CRYPTO = NaClCrypto()
# What alice writes: none of it may ever reach a log.
SECRET = "la clave de la caja fuerte es 4512"
LATE = "nos vemos a las siete en el parque"


# ---------------------------------------------------------------- helpers ----
def gateway_of(cluster: LocalCluster) -> TcpNodeGateway:
    return TcpNodeGateway(cluster.config.cluster.cluster)


def node_ids(cluster: LocalCluster) -> list[NodeId]:
    return list(cluster.config.cluster.cluster.node_ids)


def now_ms() -> int:
    return SystemClock().now_ms()


def b64(data: bytes) -> str:
    """Standard base64, with padding (the wire uses ``b64e``, unpadded base64url)."""
    return base64.b64encode(data).decode("ascii")


def collect_as(
    keys: KeyPair,
    *,
    receiver: UserId | None = None,
    public_key: bytes | None = None,
    action: MailboxAction = MailboxAction.COLLECT,
    envelopes: tuple[Any, ...] = (),
) -> MailboxRequest:
    """A mailbox request signed with ``keys``.

    By default it is honest: for the mailbox of ``keys``, carrying their
    public key. ``receiver`` and ``public_key`` forge it: the signature is
    still made with ``keys``, over the forged fields.
    """
    is_collect = action is MailboxAction.COLLECT
    honest = MailboxRequest.build(
        action=action,
        public_key=keys.public_key,
        issued_at_ms=now_ms(),
        limit=10 if is_collect else 0,
        message_ids=envelopes,
        sign=lambda data: CRYPTO.sign(keys.private_key, data),
    )
    forged = replace(
        honest,
        receiver=receiver if receiver is not None else honest.receiver,
        public_key=public_key if public_key is not None else honest.public_key,
    )
    return replace(
        forged, signature=CRYPTO.sign(keys.private_key, forged.signing_bytes())
    )


def refusals(replies: list[NodeReply[Any]]) -> set[str]:
    """The reasons the 5 nodes gave; every reply must be a refusal."""
    assert len(replies) == 5
    assert all(r.refused and not r.ok and r.error for r in replies), replies
    prefix = "rejected:denied: "
    assert all(str(r.error).startswith(prefix) for r in replies), replies
    return {str(r.error).removeprefix(prefix) for r in replies}


def record_of(
    gateway: TcpNodeGateway, cluster: LocalCluster, user: UserId
) -> DirectoryRecord:
    """``user``'s current record, once the 5 nodes hold the same one."""
    found: list[DirectoryRecord] = []

    def all_agree() -> bool:
        replies = gateway.resolve_record(node_ids(cluster), user, 5, TIMEOUT_MS)
        records = {r.value for r in replies if r.ok and r.value is not None}
        found[:] = list(records)
        return len(replies) == 5 and all(r.ok for r in replies) and len(found) == 1

    until(all_agree, "the 5 nodes hold the same record")
    return found[0]


def events(cluster: LocalCluster, process: str, name: str) -> list[dict[str, Any]]:
    """The events called ``name`` in the log of ``process``."""
    folder = cluster.config.cluster.log_dir
    assert folder is not None
    lines = (folder / f"{process}.jsonl").read_text(encoding="utf-8").splitlines()
    return [e for e in map(json.loads, lines) if e["event"] == name]


def refused_in_logs(cluster: LocalCluster, reason: str) -> list[str]:
    """The nodes that logged a mailbox request refused for ``reason``."""
    return [
        node
        for node in nodes_of(cluster)
        if any(
            e["level"] == "WARNING" and e.get("reason") == reason
            for e in events(cluster, node, "mailbox.request_refused")
        )
    ]


class Impostor:
    """Carla listening at an address and answering ``deliver`` with her own ack.

    The ack names bob and carries bob's public key, so it looks like his;
    only its signature is carla's. Without ``at`` it takes a free port.
    """

    def __init__(
        self, carla: KeyPair, bob_key: bytes, at: Endpoint | None = None
    ) -> None:
        self.calls = 0
        self._lock = threading.Lock()

        def deliver(args: bytes) -> bytes:
            envelope = Envelope.from_bytes(args)
            with self._lock:
                self.calls += 1
            ack = DirectAck.build(
                message_id=envelope.message_id,
                public_key=bob_key,
                sign=lambda data: CRYPTO.sign(carla.private_key, data),
            )
            return ack.to_bytes()

        host, port = (at.host, at.port) if at is not None else ("127.0.0.1", 0)
        self._server = RpcServer(host, port, {DELIVER: deliver})
        self.endpoint = Endpoint(host, self._server.address[1])

    def close(self) -> None:
        self._server.close()


# --------------------------------------------------------------- fixtures ----
@pytest.fixture
def world(local_cluster: LaunchCluster) -> Iterator[tuple[LocalCluster, People]]:
    cluster = local_cluster()
    people = People(cluster)
    try:
        yield cluster, people
    finally:
        people.close()


@pytest.fixture
def carla() -> KeyPair:
    return CRYPTO.generate_key_pair()


# ------------------------------------------------------------------ tests ----
def test_a_mailbox_request_replayed_after_a_node_restart_is_refused(
    world: tuple[LocalCluster, People], carla: KeyPair
) -> None:
    cluster, _ = world
    faults = LocalFaults(cluster)
    gateway = gateway_of(cluster)
    nodes = node_ids(cluster)

    # 1. Carla collects her (empty) mailbox from every node: all accept it.
    request = collect_as(carla)
    first = gateway.collect(nodes, request, 5, TIMEOUT_MS)
    assert [r.ok for r in first] == [True] * 5

    # 2. node-1 crashes and starts again; the nonces it saw are on its disk.
    faults.kill(["node-1"])

    # 3. The same bytes again, to every node: all of them, the restarted one
    #    too, refuse it as a replay.
    assert refusals(gateway.collect(nodes, request, 5, TIMEOUT_MS)) == {"replayed"}
    assert refused_in_logs(cluster, "replayed") == nodes_of(cluster)

    # 4. The node still serves new requests: only the repeated one is refused.
    fresh = gateway.collect(nodes[:1], collect_as(carla), 1, TIMEOUT_MS)
    assert fresh[0].ok and fresh[0].value == []


def test_a_request_for_another_users_mailbox_is_refused_and_takes_nothing(
    world: tuple[LocalCluster, People], carla: KeyPair
) -> None:
    cluster, people = world
    faults = LocalFaults(cluster)
    gateway = gateway_of(cluster)
    nodes = node_ids(cluster)
    bob_key = record_of(gateway, cluster, people.bob_id).payload

    # 1. Bob is away: alice's message waits for him in every mailbox.
    faults.stop(["bob"])
    sent = people.alice.send(people.bob_id, SECRET)
    assert sent.status is OutgoingStatus.ACCEPTED
    until(lambda: copies_of(cluster, sent.message_id) == 5, "5 copies on disk")

    # 2. Carla asks for bob's mailbox with her own key: the key is not bob's.
    as_bob = collect_as(carla, receiver=people.bob_id)
    assert refusals(gateway.collect(nodes, as_bob, 5, TIMEOUT_MS)) == {"bad_identity"}

    # 3. She carries bob's public key, but cannot sign as bob.
    with_his_key = collect_as(carla, receiver=people.bob_id, public_key=bob_key)
    replies = gateway.collect(nodes, with_his_key, 5, TIMEOUT_MS)
    assert refusals(replies) == {"invalid_signature"}

    # 4. She tries to delete the message without reading it: refused too.
    ack = collect_as(
        carla,
        receiver=people.bob_id,
        public_key=bob_key,
        action=MailboxAction.ACKNOWLEDGE,
        envelopes=(sent.message_id,),
    )
    with RpcClient() as client:
        for node in nodes:
            outcome = client.call(
                cluster.address_of(node), ACKNOWLEDGE.method, ack.to_bytes(), TIMEOUT_MS
            )
            assert outcome.error is not None, outcome
            assert outcome.error.code is ErrorCode.DENIED
            assert outcome.error.message == "invalid_signature"
    assert copies_of(cluster, sent.message_id) == 5

    # 5. Every node logged each refusal, with its reason.
    for reason in ("bad_identity", "invalid_signature"):
        assert refused_in_logs(cluster, reason) == nodes_of(cluster)

    # 6. Bob comes back and gets the message, once.
    faults.start(["bob"])
    people.reconnect_bob()
    until(lambda: people.got(people.bob, people.alice_id) == [SECRET], "bob gets it")


def test_a_presence_with_an_altered_address_is_refused_by_every_node(
    world: tuple[LocalCluster, People], carla: KeyPair
) -> None:
    cluster, people = world
    gateway = gateway_of(cluster)
    nodes = node_ids(cluster)
    genuine = record_of(gateway, cluster, people.bob_id)
    assert genuine.endpoint is not None
    impostor = Impostor(carla, genuine.payload)
    try:
        # 1. Carla takes bob's signed record, puts her address in it and makes
        #    it look newer. The signature no longer matches: every node refuses.
        altered = replace(
            genuine, endpoint=impostor.endpoint, version=genuine.version + 1
        )
        replies = gateway.publish_record(nodes, altered, 5, TIMEOUT_MS)
        assert refusals(replies) == {"rejected_invalid_signature"}
        for node in nodes_of(cluster):
            rejected = events(cluster, node, "record.rejected")
            assert any(e["reason"] == "rejected_invalid_signature" for e in rejected)

        # 2. Bob's record is still his own, with his own address.
        current = record_of(gateway, cluster, people.bob_id)
        assert current.endpoint == genuine.endpoint

        # 3. Alice's message goes to bob directly; carla never hears of it.
        sent = people.alice.send(people.bob_id, SECRET)
        assert sent.status is OutgoingStatus.DELIVERED
        assert people.got(people.bob, people.alice_id) == [SECRET]
        assert impostor.calls == 0
    finally:
        impostor.close()


def test_an_acknowledgement_signed_by_someone_else_does_not_count_as_delivered(
    world: tuple[LocalCluster, People], carla: KeyPair
) -> None:
    cluster, people = world
    faults = LocalFaults(cluster)
    gateway = gateway_of(cluster)
    record = record_of(gateway, cluster, people.bob_id)
    assert record.endpoint is not None

    # 1. Bob leaves; his presence still points to his address for a while,
    #    and carla starts listening there.
    faults.stop(["bob"])
    impostor = Impostor(carla, record.payload, at=record.endpoint)
    try:
        # 2. Alice's device sends directly and gets carla's acknowledgement.
        #    It is not bob's signature: the message goes to the mailboxes.
        sent = people.alice.send(people.bob_id, SECRET)
        assert impostor.calls >= 1
        assert sent.status is OutgoingStatus.ACCEPTED
        rejected = events(cluster, "device-alice", "delivery.direct_ack_rejected")
        assert [e["level"] for e in rejected] == ["WARNING"]
        until(lambda: copies_of(cluster, sent.message_id) == 5, "5 copies on disk")
    finally:
        impostor.close()

    # 3. Only bob's own receipt marks it delivered, when he comes back.
    faults.start(["bob"])
    people.reconnect_bob()
    until(lambda: people.got(people.bob, people.alice_id) == [SECRET], "bob gets it")
    until(
        lambda: (
            people.statuses(people.alice, people.bob_id) == [OutgoingStatus.DELIVERED]
        ),
        "alice sees it delivered",
    )


def test_the_logs_of_an_attacked_cluster_hold_no_secrets(
    world: tuple[LocalCluster, People], carla: KeyPair
) -> None:
    """Every attack above in one session, then every log is read for secrets."""
    cluster, people = world
    faults = LocalFaults(cluster)
    gateway = gateway_of(cluster)
    nodes = node_ids(cluster)
    record = record_of(gateway, cluster, people.bob_id)
    assert record.endpoint is not None

    request = collect_as(carla)
    gateway.collect(nodes, request, 5, TIMEOUT_MS)
    faults.kill(["node-1"])
    gateway.collect(nodes, request, 5, TIMEOUT_MS)
    gateway.collect(nodes, collect_as(carla, receiver=people.bob_id), 5, TIMEOUT_MS)
    altered = replace(record, endpoint=Endpoint("127.0.0.1", 1), version=99)
    gateway.publish_record(nodes, altered, 5, TIMEOUT_MS)
    people.alice.send(people.bob_id, SECRET)
    faults.stop(["bob"])
    impostor = Impostor(carla, record.payload, at=record.endpoint)
    try:
        people.alice.send(people.bob_id, LATE)
    finally:
        impostor.close()

    folder = cluster.config.cluster.log_dir
    assert folder is not None
    logs = {p.name: p.read_text(encoding="utf-8") for p in folder.glob("*.jsonl")}
    assert {f"{n}.jsonl" for n in nodes_of(cluster)} <= set(logs)
    assert {"device-alice.jsonl", "device-bob.jsonl"} <= set(logs)
    secrets = {
        "password": PASSWORD,
        "a message": SECRET,
        "another message": LATE,
        "carla's private key (hex)": carla.private_key.hex(),
        "carla's private key (base64)": b64e(carla.private_key),
        "carla's private key (padded base64)": b64(carla.private_key),
        "a signature": b64e(request.signature),
        "a public key": b64e(record.payload),
    }
    for name, text in logs.items():
        for what, secret in secrets.items():
            assert secret not in text, f"{what} in {name}"
    # The refusals themselves are there, as warnings.
    warnings = {
        event["event"]
        for text in logs.values()
        for event in map(json.loads, text.splitlines())
        if event["level"] == "WARNING"
    }
    assert {
        "mailbox.request_refused",
        "record.rejected",
        "delivery.direct_ack_rejected",
    } <= warnings
