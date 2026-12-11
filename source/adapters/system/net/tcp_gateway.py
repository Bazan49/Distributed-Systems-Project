"""TcpNodeGateway: the real ``NodeGatewayPort`` of phase 2, over our own RPC.

The client's quorum logic (``QuorumClient``) only knows the port. This adapter
sends each port call to the service nodes (``node_server.py``) with
``RpcClient`` and turns whatever happens into ``NodeReply`` values. The
quorum logic never sees a network exception. It does what ``RayNodeGateway``
did with ``ray.wait``:

1. Every node asked gets its call at the same time, with ONE deadline for
   the whole call (``timeout_ms``).
2. It returns as soon as ``required`` nodes answered OK (writes and reads),
   or every node answered, or the deadline passed.
3. Every node asked gets exactly one reply, except the nodes still pending
   when ``required`` was reached: they are left out. Their calls are NOT
   cancelled (cancelling does not undo); a late answer is ignored.

What each outcome becomes (``docs/phase-2/formato-rpc.md``, section 5):

======================================  ==========================================
What happened                           ``NodeReply``
======================================  ==========================================
The node did it                         ``ok=True``, the value read back strictly
The node said no (``rejected``)         ``ok=False, refused=True``, ``"rejected:denied: ..."``
The node could not (``node_error``)     ``ok=False, refused=True``, ``"node_error:busy"``
Connection refused or cut               ``ok=False``, ``error="unreachable"``
No answer before the deadline           ``ok=False``, ``error="timeout"``
Node not in the list of nodes           ``ok=False``, ``error="unknown node"``
An answer that cannot be read           ``ok=False``, ``error="invalid answer: ..."``
======================================  ==========================================

Membership needs ``answered = ok or refused``: a node that refuses or is busy
is alive; only ``unreachable``, ``timeout``, an unknown node or an unreadable
answer count as "did not answer". An answer must also come from the node that
was called (``node_replies.decode_result``): a wrong address in the list can
never make one node count twice in a quorum.

``acknowledge`` sends to every node and returns at once, without reading any
answer.

The list of nodes is static: the configuration's, or the one the seeds
give (``from_seeds``). Whether a node is alive is each client's own
observation (membership), never a change of the list.

Logs (``docs/logging.md``): ``node.call_timeout`` (WARNING) for each node that
did not answer before the deadline, with the ``method`` and ``timeout_ms``.
"""

from __future__ import annotations

import threading
from collections.abc import Sequence
from typing import Any, TypeVar

from source.adapters.system.net.rpc import (
    MAX_DEADLINE_MS,
    Call,
    Outcome,
    RpcClient,
)
from source.application.observability import get_logger
from source.domain import directory
from source.domain.canonical import is_int
from source.domain.cluster import ClusterMap
from source.domain.endpoint import Endpoint
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from source.domain.mailbox_access import MailboxRequest
from source.domain.node_id import NodeId
from source.domain.node_replies import (
    ACKNOWLEDGE,
    COLLECT,
    DEPOSIT,
    LIST_NODES,
    PING,
    PUBLISH_RECORD,
    RESOLVE_RECORD,
    TIMEOUT,
    ValueCodec,
    no_answer,
    reply_from_result,
)
from source.domain.records import DirectoryRecord, NodeReply, PutOutcome

T = TypeVar("T")

log = get_logger(__name__)

DEFAULT_DISCOVERY_TIMEOUT_MS = 5_000
UNKNOWN_NODE = "unknown node"


class DiscoveryError(Exception):
    """No seed gave the list of nodes (all down, or every answer was invalid)."""


def _check_timeout(timeout_ms: int) -> None:
    if not is_int(timeout_ms) or timeout_ms < 0:
        raise ValueError("timeout_ms must be a non-negative integer (milliseconds)")


def _reply(node: NodeId, codec: ValueCodec[T], outcome: Outcome) -> NodeReply[T]:
    """What one call's outcome means for the quorum logic. Never raises."""
    if outcome.result is not None:
        return reply_from_result(outcome.result, node, codec)
    if outcome.error is not None:
        return outcome.error.to_reply(node)
    return no_answer(node, outcome.failure or TIMEOUT)


class TcpNodeGateway:
    """``NodeGatewayPort`` over TCP, to the nodes of ``cluster``.

    ``client``: the ``RpcClient`` to use (one connection per node, shared by
    threads). By default the gateway makes its own; ``close`` closes it.
    """

    def __init__(self, cluster: ClusterMap, client: RpcClient | None = None) -> None:
        self._cluster = cluster
        self._client = client if client is not None else RpcClient()

    @property
    def cluster(self) -> ClusterMap:
        return self._cluster

    def close(self) -> None:
        """Close the connections to the nodes."""
        self._client.close()

    # ---- discovery ----
    @classmethod
    def from_seeds(
        cls,
        seeds: Sequence[tuple[NodeId, Endpoint]],
        timeout_ms: int = DEFAULT_DISCOVERY_TIMEOUT_MS,
        client: RpcClient | None = None,
    ) -> TcpNodeGateway:
        """A gateway that learns the list of nodes from a few seeds (D3).

        Asks every seed at once and keeps the FIRST valid list: any single
        live seed is enough. The answer must come from the seed that was
        called, and the list is read with the domain's strict rules.

        Raises:
            DiscoveryError: no seed answered with a valid list in time.
        """
        _check_timeout(timeout_ms)
        known = list(dict(seeds).items())
        if not known:
            raise DiscoveryError("no seeds")
        own = client is None
        client = client if client is not None else RpcClient()
        replies = _ask(client, known, LIST_NODES, b"", timeout_ms, required=1)
        for reply in replies:
            if reply.ok and isinstance(reply.value, ClusterMap):
                return cls(reply.value, client)
        reasons = "; ".join(f"{r.node}: {r.error}" for r in replies)
        if own:
            client.close()
        raise DiscoveryError(f"no seed gave the list of nodes ({reasons})")

    # ---- the engine ----
    def _call(
        self,
        nodes: Sequence[NodeId],
        codec: ValueCodec[T],
        args: bytes,
        timeout_ms: int,
        required: int | None = None,
    ) -> list[NodeReply[T]]:
        """Call ``codec.method(args)`` on every distinct node; one reply each.

        With ``required``, return as soon as that many nodes answered OK.
        """
        _check_timeout(timeout_ms)
        asked = list(dict.fromkeys(nodes))  # one reply per node, in order
        replies: dict[NodeId, NodeReply[T]] = {}
        known: list[tuple[NodeId, Endpoint]] = []
        for node in asked:
            if node in self._cluster.node_ids:
                known.append((node, self._cluster.address_of(node)))
            else:
                replies[node] = NodeReply(node=node, ok=False, error=UNKNOWN_NODE)
        for reply in _ask(self._client, known, codec, args, timeout_ms, required):
            replies[reply.node] = reply
            if reply.error == TIMEOUT:
                log.warning(
                    "node.call_timeout",
                    node=reply.node,
                    method=codec.method,
                    timeout_ms=timeout_ms,
                )
        return [replies[n] for n in asked if n in replies]

    # ---- NodeGatewayPort ----
    def list_nodes(self) -> list[NodeId]:
        """The nodes of the static list (not only the live ones)."""
        return list(self._cluster.node_ids)

    def ping(self, nodes: Sequence[NodeId], timeout_ms: int) -> list[NodeReply[None]]:
        return self._call(nodes, PING, b"", timeout_ms)

    def deposit(
        self,
        nodes: Sequence[NodeId],
        envelope: Envelope,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[PutOutcome]]:
        return self._call(nodes, DEPOSIT, envelope.to_bytes(), timeout_ms, required)

    def collect(
        self,
        nodes: Sequence[NodeId],
        request: MailboxRequest,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[list[Envelope]]]:
        return self._call(nodes, COLLECT, request.to_bytes(), timeout_ms, required)

    def acknowledge(
        self, nodes: Sequence[NodeId], request: MailboxRequest, timeout_ms: int
    ) -> None:
        """Send the request to every known node and return at once (D5).

        The calls go on in the background with their ``timeout_ms``; their
        answers are never read. A node that misses it hands the envelopes
        over again at the next collect.
        """
        _check_timeout(timeout_ms)
        known = [
            (node, self._cluster.address_of(node))
            for node in dict.fromkeys(nodes)
            if node in self._cluster.node_ids
        ]
        if not known or timeout_ms == 0:
            return
        threading.Thread(
            target=_ask,
            args=(self._client, known, ACKNOWLEDGE, request.to_bytes(), timeout_ms),
            name="acknowledge",
            daemon=True,
        ).start()

    def publish_record(
        self,
        nodes: Sequence[NodeId],
        record: DirectoryRecord,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[bool]]:
        data = directory.to_bytes(record)
        return self._call(nodes, PUBLISH_RECORD, data, timeout_ms, required)

    def resolve_record(
        self,
        nodes: Sequence[NodeId],
        user_id: UserId,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[DirectoryRecord | None]]:
        data = user_id.value.encode("ascii")
        return self._call(nodes, RESOLVE_RECORD, data, timeout_ms, required)


def _ask(
    client: RpcClient,
    nodes: Sequence[tuple[NodeId, Endpoint]],
    codec: ValueCodec[Any],
    args: bytes,
    timeout_ms: int,
    required: int | None = None,
) -> list[NodeReply[Any]]:
    """The calls of one port call, in parallel with one deadline."""
    if not nodes:
        return []
    if timeout_ms == 0:  # no time at all: nobody can answer
        return [no_answer(node, TIMEOUT) for node, _ in nodes]
    calls = [Call(node, address, codec.method, args) for node, address in nodes]
    values = client.call_many(
        calls,
        min(timeout_ms, MAX_DEADLINE_MS),
        read=lambda node, outcome: _reply(node, codec, outcome),
        counts=lambda reply: reply.ok,
        required=required,
    )
    return list(values.values())
