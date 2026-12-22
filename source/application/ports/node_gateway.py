from collections.abc import Sequence
from typing import Protocol, runtime_checkable

from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from source.domain.mailbox_access import MailboxRequest
from source.domain.node_id import NodeId
from source.domain.records import DirectoryRecord, NodeReply, PutOutcome


@runtime_checkable
class NodeGatewayPort(Protocol):
    """How a client talks to the service nodes: THE port that hides the network.

    Adapters: our own RPC over TCP (``TcpNodeGateway``), and one in memory for
    tests. Rules for every method:

    * Every call has a ``timeout_ms`` (integer milliseconds). Nothing may
      block forever.
    * One node failing (crash, timeout, error in the node) is NOT an
      exception: it is a ``NodeReply`` with ``ok=False``. The quorum logic
      counts replies; it never sees network exceptions.
    * A node that REFUSES a request (bad signature, stale or replayed
      request, rejected record) also answers ``ok=False``, with the reason in
      ``error`` and ``refused=True``: it is alive, and membership must not
      count it as a failure. The caller must not retry the same signed request.
    * The result has at most one reply per node asked.
    * Calls with ``required`` (every write and every read) return as soon as
      ``required`` nodes answered OK, or when all answered or the deadline
      passed, whichever happens first. The nodes still pending are left out
      of the result and their calls are not cancelled: cancelling does not
      undo anything.
    * Envelopes, mailbox requests and records cross the boundary as domain
      objects. Adapters that cross a process boundary should send
      ``to_bytes()`` and rebuild with ``from_bytes()``, which strictly
      validates untrusted input.
    """

    def list_nodes(self) -> list[NodeId]:
        """Service nodes currently known to the cluster (discovery)."""
        ...

    def ping(self, nodes: Sequence[NodeId], timeout_ms: int) -> list[NodeReply[None]]:
        """Check liveness. Feeds the membership state (alive / suspect / dead)."""
        ...

    def deposit(
        self,
        nodes: Sequence[NodeId],
        envelope: Envelope,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[PutOutcome]]:
        """Put ``envelope`` in the mailbox of each node.

        Returns as soon as ``required`` nodes answered OK, or when all answered
        or the timeout expired, whichever happens first. Each node sets its own
        expiry (see ``MailboxStorePort``).
        """
        ...

    def collect(
        self,
        nodes: Sequence[NodeId],
        request: MailboxRequest,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[list[Envelope]]]:
        """Fetch the pending envelopes of ``request.receiver`` (a quorum read).

        Same early-return rule as ``deposit``: with ``required`` equal to the
        number of nodes it waits for all of them. ``request`` must be a
        COLLECT signed by the receiver (see ``source.domain.mailbox_access``);
        the same request goes to every node.
        """
        ...

    def acknowledge(
        self, nodes: Sequence[NodeId], request: MailboxRequest, timeout_ms: int
    ) -> None:
        """Ask every node to delete the envelopes listed in ``request``. Does not wait.

        ``request`` must be an ACKNOWLEDGE signed by the receiver. The call
        returns as soon as the request is on its way to every node, without
        waiting for any answer: a dead or slow node cannot hold the client
        back. Each call still has ``timeout_ms`` in the background. Nothing is
        lost if a node misses it: that node returns the envelopes at the next
        collect, the receiver drops them as duplicates and acknowledges again.
        """
        ...

    def publish_record(
        self,
        nodes: Sequence[NodeId],
        record: DirectoryRecord,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[bool]]:
        """Store a signed record in each node. Same early-return rule as ``deposit``.

        ``ok=True`` means the node accepted the record (stored, or already had
        it). A node that rejects it (forged, stale, expired) answers ``ok=False``.
        """
        ...

    def resolve_record(
        self,
        nodes: Sequence[NodeId],
        user_id: UserId,
        required: int,
        timeout_ms: int,
    ) -> list[NodeReply[DirectoryRecord | None]]:
        """Read the record of ``user_id`` (a quorum read; the domain keeps the highest version).

        Same early-return rule as ``deposit``. A node without a record for the
        user answers OK with ``None``, and that counts towards ``required``.
        """
        ...
