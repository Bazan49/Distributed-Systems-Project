"""The service node over our RPC: what each method reads and answers.

``rpc.py`` carries bytes; ``ServiceNode`` (``service_node.py``) has the
logic. This module joins them: for each method it reads ``args`` strictly,
calls the node, and writes its answer with the formats of
``source/domain/node_replies.py``. It is the "server stub" of the node.

What travels in ``args`` (``docs/phase-2/formato-rpc.md``, section 4.2):

====================  =============================================  ==========
Method                ``args``                                       ``value``
====================  =============================================  ==========
``ping``              empty                                          ``null``
``deposit``           the envelope, ``Envelope.to_bytes()``          outcome
``collect``           signed COLLECT, ``MailboxRequest.to_bytes()``  envelopes
``acknowledge``       signed ACKNOWLEDGE, ``MailboxRequest...``      count
``publish_record``    the record, ``directory.to_bytes(record)``     ``true``
``resolve_record``    the user id, as ASCII text                     record
``list_nodes``        empty                                          the list
====================  =============================================  ==========

How each answer is classified (section 5 of the spec):

- ``args`` that cannot be read: ``rejected``/``malformed``. They are read
  HERE, before the node sees them, so a bad envelope is ``malformed`` and not
  a refusal of the mailbox rules.
- The node refuses (bad signature, replayed nonce, stale record...):
  ``rejected``/``denied`` with its reason.
- The node fails (a database error raises): ``rpc.py`` answers
  ``node_error``/``internal`` without details.

``list_nodes`` answers the static list of the configuration, the authority
on which nodes exist, and not which of them are alive: that is each
client's own observation.

A collect whose envelopes do not fit in one frame sends the oldest that fit
(``fit_envelopes``); the rest come at the next collect.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, TypeVar

from source.adapters.system.net.rpc import (
    MAX_CONNECTIONS,
    MAX_QUEUED,
    Method,
    Refused,
    RpcServer,
)
from source.adapters.system.service_node import ServiceNode
from source.domain import directory
from source.domain.canonical import FormatError
from source.domain.cluster import ClusterMap
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from source.domain.mailbox_access import MailboxRequest
from source.domain.node_replies import (
    ACKNOWLEDGE,
    COLLECT,
    DEPOSIT,
    LIST_NODES,
    PING,
    PUBLISH_RECORD,
    RESOLVE_RECORD,
    ErrorCode,
    NodeError,
    ValueCodec,
    encode_result,
    fit_envelopes,
)
from source.domain.records import NodeReply

A = TypeVar("A")


def _read(parse: Callable[[bytes], A], args: bytes, what: str) -> A:
    """``parse(args)``, or ``rejected``/``malformed`` if it cannot be read."""
    try:
        return parse(args)
    except (FormatError, ValueError, TypeError, UnicodeDecodeError) as exc:
        raise Refused(NodeError.of(ErrorCode.MALFORMED, f"{what}: {exc}")) from exc


def _no_args(args: bytes) -> None:
    if args:
        raise FormatError("this method takes no arguments")


def _user_id(args: bytes) -> UserId:
    return UserId(args.decode("ascii"))


def node_methods(node: ServiceNode, cluster: ClusterMap) -> dict[str, Method]:
    """The RPC methods of ``node``: name -> function from ``args`` to result."""
    node_id = node.info().node_id

    def answer(codec: ValueCodec[Any], reply: NodeReply[Any]) -> bytes:
        """The result bytes of an OK reply; a refusal becomes its error."""
        if not reply.ok:
            raise Refused(NodeError.from_reply(reply))
        return encode_result(node_id, codec, reply.value)

    def ping(args: bytes) -> bytes:
        _read(_no_args, args, "ping")
        return answer(PING, node.ping())

    def deposit(args: bytes) -> bytes:
        envelope = _read(Envelope.from_bytes, args, "envelope")
        return answer(DEPOSIT, node.deposit(envelope.to_bytes()))

    def collect(args: bytes) -> bytes:
        request = _read(MailboxRequest.from_bytes, args, "request")
        reply = node.collect(request.to_bytes())
        if not reply.ok or reply.value is None:
            return answer(COLLECT, reply)
        envelopes = [Envelope.from_bytes(raw) for raw in reply.value]
        return encode_result(node_id, COLLECT, fit_envelopes(node_id, envelopes))

    def acknowledge(args: bytes) -> bytes:
        request = _read(MailboxRequest.from_bytes, args, "request")
        return answer(ACKNOWLEDGE, node.acknowledge(request.to_bytes()))

    def publish_record(args: bytes) -> bytes:
        record = _read(directory.from_bytes, args, "record")
        return answer(PUBLISH_RECORD, node.publish_record(record))

    def resolve_record(args: bytes) -> bytes:
        user = _read(_user_id, args, "user id")
        return answer(RESOLVE_RECORD, node.resolve_record(user.value))

    def list_nodes(args: bytes) -> bytes:
        _read(_no_args, args, "list_nodes")
        return encode_result(node_id, LIST_NODES, cluster)

    return {
        PING.method: ping,
        DEPOSIT.method: deposit,
        COLLECT.method: collect,
        ACKNOWLEDGE.method: acknowledge,
        PUBLISH_RECORD.method: publish_record,
        RESOLVE_RECORD.method: resolve_record,
        LIST_NODES.method: list_nodes,
    }


class NodeServer:
    """A ``ServiceNode`` reachable over RPC at ``host:port``.

    It takes over the node: closing the server also closes the node (its
    purge thread and its databases).

    Past ``max_connections`` open connections or ``max_queued`` requests
    waiting for a worker, it answers ``node_error``/``busy`` and goes on
    serving the rest.

    Raises:
        OSError: the address cannot be bound (port in use, unknown host...).
    """

    def __init__(
        self,
        node: ServiceNode,
        cluster: ClusterMap,
        host: str,
        port: int,
        workers: int = 8,
        max_connections: int = MAX_CONNECTIONS,
        max_queued: int = MAX_QUEUED,
    ) -> None:
        if node.info().node_id not in cluster.node_ids:
            raise ValueError(f"{node.info().node_id} is not in the list of nodes")
        self.node = node
        self._server = RpcServer(
            host,
            port,
            node_methods(node, cluster),
            workers,
            max_connections=max_connections,
            max_queued=max_queued,
        )
        self._closed = False

    @property
    def address(self) -> tuple[str, int]:
        return self._server.address

    def __enter__(self) -> NodeServer:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        """Stop answering, then close the node. Calling it twice is fine."""
        if self._closed:
            return
        self._closed = True
        self._server.close()
        self.node.close()
