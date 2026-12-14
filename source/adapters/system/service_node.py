"""The service node: its logic, whatever carries the calls to it.

One service node wraps the three node-side services:

* ``MailboxService`` over a ``SQLiteMailboxStore``   (pending envelopes);
* ``DirectoryService`` over a ``SQLiteDirectoryStore`` (users' records);
* ``MembershipService`` (this node's view of its peers; soft state in memory).

``ServiceNode`` is a plain Python class: it imports nothing of Ray or of the
network. In phase 1 the Ray actor (``ray/ray_node.py``) runs it; in phase 2
the RPC server (``net/node_server.py``) will. Both only carry calls to it.

Restart: whoever runs the node builds a NEW ``ServiceNode`` with the same
arguments when its process dies. Everything in memory is lost, but the node
reopens the same SQLite files, so every accepted envelope and record is still
there. That is why the stores must be durable.

Wire format (what crosses the process boundary):

* Envelopes and mailbox requests travel as BYTES (``to_bytes``) and are
  rebuilt here with ``from_bytes``, which strictly validates untrusted input.
  Envelopes go back to the client as bytes too: the client rebuilds and
  validates them, because the node is not trusted either.
* Directory records travel as ``DirectoryRecord`` objects (they have no byte
  format yet); ``DirectoryService`` validates their shape anyway.
* Every operation answers a ``NodeReply``. A REFUSAL (malformed input, bad
  signature, replayed request, stale record) is ``ok=False, refused=True``:
  the node is alive. A storage failure is NOT a refusal: it raises, and the
  caller sees the call fail, exactly like a crash.

The services keep unsynchronised state in memory (the membership view), so
every method that touches them holds the node's lock (``_serialized``):
several calls, and the purge thread, may run at once. The nonces already
seen are NOT in memory: they live in ``mailbox.db`` until their request is
stale, so a restarted node still refuses a replay (decision D12).

Purging: a node is a TEMPORARY relay, not a permanent database. Envelopes
nobody collected (after the mailbox TTL), nonces of requests that are stale
by now, and expired presence records are
already never handed out, but they would stay on disk forever, with the
metadata of who wrote to whom and when each user was online. So the node
deletes them itself:

* once when it starts (also after a restart: whatever expired while it was
  down goes at once);
* then every ``purge_interval_ms`` (60 s by default), from a background
  thread. ``None`` turns the thread off (tests purge by hand).

A failed purge is logged and the node goes on; the next one tries again.

Logs (purge): ``node.purged`` (DEBUG), with how many ``envelopes`` and
``records`` were deleted, only when something was; ``node.purge_failed``
(ERROR, with the traceback) when a purge failed.

Logs (see ``docs/logging.md``): the node may be its own process, so whoever
starts it passes ``log_setup`` (the composition's ``LogSetup``), and
``__init__`` runs it FIRST, before anything can log. Then it logs
``actor.started`` (INFO), or ``actor.restarted`` (WARNING) when ``restarted``
says this is a new incarnation after the process died.
"""

from __future__ import annotations

import functools
import os
import threading
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Concatenate, ParamSpec, TypeVar

from source.adapters.system.clock import SystemClock
from source.adapters.system.crypto import NaClCrypto
from source.adapters.system.directory_store import SQLiteDirectoryStore
from source.adapters.system.mailbox_store import SQLiteMailboxStore
from source.application.observability import get_logger
from source.application.ports.clock import ClockPort
from source.application.ports.crypto import CryptoPort
from source.application.use_cases.directory import DirectoryPolicy, DirectoryService
from source.application.use_cases.mailbox import (
    MailboxAccessDenied,
    MailboxPolicy,
    MailboxService,
)
from source.application.use_cases.membership import MembershipService
from source.domain.canonical import FormatError, is_int
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from source.domain.mailbox_access import MailboxRequest
from source.domain.membership import (
    DEFAULT_DEAD_TIMEOUT_MS,
    DEFAULT_SUSPECT_TIMEOUT_MS,
)
from source.domain.node_id import NodeId
from source.domain.records import DirectoryRecord, NodeReply, PutOutcome

MAILBOX_DB = "mailbox.db"
DIRECTORY_DB = "directory.db"
# How often a node deletes what expired. Expired data is never handed out in
# the meantime: this only bounds how long it stays on disk.
DEFAULT_PURGE_INTERVAL_MS = 60_000

log = get_logger(__name__)

P = ParamSpec("P")
R = TypeVar("R")


def _serialized(
    method: Callable[Concatenate[ServiceNode, P], R],
) -> Callable[Concatenate[ServiceNode, P], R]:
    """Run ``method`` holding the node's lock (the purge thread runs beside it)."""

    def locked(self: ServiceNode, /, *args: P.args, **kwargs: P.kwargs) -> R:
        with self._lock:
            return method(self, *args, **kwargs)

    functools.update_wrapper(locked, method)  # keep its name and docstring
    return locked


@dataclass(frozen=True)
class NodeInfo:
    """Who is answering: lets a caller see that the process changed after a restart."""

    node_id: NodeId
    pid: int  # operating-system process id of the current incarnation
    data_dir: str  # folder holding this node's SQLite files


class ServiceNode:
    """All the behaviour of one service node, independent of how it is reached."""

    def __init__(
        self,
        node_id: str,
        data_dir: str,
        *,
        crypto: CryptoPort | None = None,
        clock: ClockPort | None = None,
        mailbox_policy: MailboxPolicy | None = None,
        directory_policy: DirectoryPolicy | None = None,
        suspect_timeout_ms: int = DEFAULT_SUSPECT_TIMEOUT_MS,
        dead_timeout_ms: int = DEFAULT_DEAD_TIMEOUT_MS,
        node_lister: Callable[[], list[NodeId]] | None = None,
        log_setup: Callable[[], object] | None = None,
        purge_interval_ms: int | None = DEFAULT_PURGE_INTERVAL_MS,
        restarted: bool = False,
    ) -> None:
        """Open (or create) this node's databases under ``data_dir/node_id/``.

        ``crypto`` and ``clock`` default to the real ones (``NaClCrypto``,
        ``SystemClock``); tests may pass fakes.

        ``node_lister`` gives the other nodes that exist now (for
        ``list_nodes``). ``None``: no other node is known, only this one. The
        process that runs the node supplies it (the Ray actor: the registered
        actors).

        ``log_setup`` configures the logging of THIS process; it runs first.
        None leaves the logging as it is (tests, or a process already set up).

        ``purge_interval_ms``: how often the background thread deletes what
        expired. ``None``: no thread (expired data is still purged once now).

        ``restarted``: this is a new incarnation after the node's process died
        (logged as ``actor.restarted`` instead of ``actor.started``).

        Raises:
            ValueError: ``node_id`` is not a valid NodeId, or
                ``purge_interval_ms`` is not a positive integer.
            StoreError: a database cannot be opened.
        """
        if log_setup is not None:
            log_setup()
        if purge_interval_ms is not None and (
            not is_int(purge_interval_ms) or purge_interval_ms < 1
        ):
            raise ValueError("purge_interval_ms must be a positive integer or None")
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._purger: threading.Thread | None = None
        self._node = NodeId(node_id)
        folder = Path(data_dir) / self._node.value
        self._data_dir = str(folder)
        clock = clock if clock is not None else SystemClock()
        crypto = crypto if crypto is not None else NaClCrypto()
        self._mailbox_store = SQLiteMailboxStore(folder / MAILBOX_DB)
        self._directory_store = SQLiteDirectoryStore(folder / DIRECTORY_DB)
        self._mailbox = MailboxService(
            self._mailbox_store, crypto, clock, mailbox_policy
        )
        self._directory = DirectoryService(
            self._directory_store, crypto, clock, directory_policy
        )
        self._membership = MembershipService(clock, suspect_timeout_ms, dead_timeout_ms)
        self._list_registered: Callable[[], list[NodeId]] = (
            node_lister if node_lister is not None else list
        )
        if restarted:
            log.warning("actor.restarted", node=self._node)
        else:
            log.info("actor.started", node=self._node)
        self._purge_safely()  # what expired while this node was down goes now
        if purge_interval_ms is not None:
            self._purger = threading.Thread(
                target=self._purge_loop,
                args=(purge_interval_ms / 1000,),
                name=f"purge-{self._node.value}",
                daemon=True,
            )
            self._purger.start()

    # ---- replies ----
    def _ok(self, value: Any = None) -> NodeReply[Any]:
        return NodeReply(node=self._node, ok=True, value=value)

    def _refuse(self, reason: str) -> NodeReply[Any]:
        return NodeReply(node=self._node, ok=False, error=reason, refused=True)

    # ---- liveness ----
    def info(self) -> NodeInfo:
        return NodeInfo(node_id=self._node, pid=os.getpid(), data_dir=self._data_dir)

    def ping(self) -> NodeReply[None]:
        """Answer "alive". Clients and peers use it for membership."""
        return self._ok()

    # ---- mailbox ----
    @_serialized
    def deposit(self, envelope: bytes) -> NodeReply[PutOutcome]:
        """Keep the envelope (``Envelope.to_bytes()``) for its receiver.

        ``STORED`` or ``ALREADY_PRESENT``: both mean it is on disk here.
        """
        try:
            parsed = Envelope.from_bytes(envelope)
        except (FormatError, ValueError, TypeError) as exc:
            return self._refuse(f"malformed envelope: {exc}")
        return self._ok(self._mailbox.deposit(parsed))

    @_serialized
    def collect(self, request: bytes) -> NodeReply[list[bytes]]:
        """Pending envelopes of the receiver, as bytes, oldest first.

        ``request`` is a signed COLLECT (``MailboxRequest.to_bytes()``).
        """
        try:
            parsed = MailboxRequest.from_bytes(request)
            envelopes = self._mailbox.collect(parsed)
        except (FormatError, ValueError, TypeError) as exc:
            return self._refuse(f"malformed request: {exc}")
        except MailboxAccessDenied as exc:
            return self._refuse(exc.reason.value)
        return self._ok([e.to_bytes() for e in envelopes])

    @_serialized
    def acknowledge(self, request: bytes) -> NodeReply[int]:
        """Delete the listed envelopes; the value is how many were still here."""
        try:
            parsed = MailboxRequest.from_bytes(request)
            removed = self._mailbox.acknowledge(parsed)
        except (FormatError, ValueError, TypeError) as exc:
            return self._refuse(f"malformed request: {exc}")
        except MailboxAccessDenied as exc:
            return self._refuse(exc.reason.value)
        return self._ok(removed)

    # ---- directory ----
    @_serialized
    def publish_record(self, record: DirectoryRecord) -> NodeReply[bool]:
        """Store a signed record if ``DirectoryService`` accepts it."""
        if not isinstance(record, DirectoryRecord):
            return self._refuse("malformed record")
        outcome = self._directory.publish(record)
        if not outcome.accepted:
            return self._refuse(outcome.value)
        return self._ok(True)

    @_serialized
    def resolve_record(self, user_id: str) -> NodeReply[DirectoryRecord | None]:
        """The current record of ``user_id`` (its hex value), or None if unknown/expired."""
        try:
            user = UserId(user_id)
        except (ValueError, TypeError) as exc:
            return self._refuse(f"malformed user id: {exc}")
        return self._ok(self._directory.resolve(user))

    # ---- maintenance ----
    @_serialized
    def purge_expired(self) -> tuple[int, int]:
        """Physically delete expired envelopes and records: ``(envelopes, records)``.

        The node calls it itself (on start and every ``purge_interval_ms``);
        it can also be called directly. Until then expired data is never
        returned, it only takes disk space. Logs ``node.purged`` if it
        deleted something.

        Raises:
            StoreError: a database failed.
        """
        envelopes = self._mailbox.purge_expired()
        records = self._directory.purge_expired()
        if envelopes or records:
            log.debug("node.purged", envelopes=envelopes, records=records)
        return envelopes, records

    def _purge_safely(self) -> None:
        """Purge; a failure is logged and the node goes on (the next one retries)."""
        try:
            self.purge_expired()
        except Exception:
            log.exception("node.purge_failed", node=self._node)

    def _purge_loop(self, interval_s: float) -> None:
        while not self._stop.wait(interval_s):
            self._purge_safely()

    # ---- membership (this node's view of its peers) ----
    @_serialized
    def report_peer(self, peer: str, answered: bool) -> None:
        """Record the outcome of talking to another node.

        ``answered`` is True if the peer answered at all (even refusing).
        """
        node = NodeId(peer)
        if answered:
            self._membership.report_success(node)
        else:
            self._membership.report_failure(node)

    @_serialized
    def peer_state(self, peer: str) -> str:
        """``"alive"``, ``"suspect"`` or ``"dead"``. A peer never heard of is suspect."""
        return self._membership.get_state(NodeId(peer)).value

    @_serialized
    def active_peers(self, candidates: list[str]) -> list[str]:
        """``candidates`` that this node does not consider dead, in the same order."""
        nodes = [NodeId(c) for c in candidates]
        return [n.value for n in self._membership.get_active_nodes(nodes)]

    # ---- discovery ----
    @_serialized
    def list_nodes(self) -> NodeReply[list[str]]:
        """The service nodes available now, as node ids.

        That is: every node ``node_lister`` gives, plus this node, minus the
        peers this node's membership considers DEAD. Sorted. A new client asks
        this to any initial node to learn the whole cluster.
        """
        others = [n for n in self._list_registered() if n != self._node]
        available = self._membership.get_active_nodes(others)
        return self._ok(sorted(n.value for n in {self._node, *available}))

    # ---- lifecycle ----
    def close(self) -> None:
        """Stop purging and close both databases (a crash loses nothing either)."""
        self._stop.set()
        if self._purger is not None and self._purger is not threading.current_thread():
            self._purger.join()
        with self._lock:
            self._mailbox_store.close()
            self._directory_store.close()
