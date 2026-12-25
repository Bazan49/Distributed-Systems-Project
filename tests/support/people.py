"""alice and bob on a local cluster: registered, contacts, writing to each other.

The integration tests drive the devices as the interfaces do, through their
control port (``TcpRemoteClient``), and look at the nodes' mailboxes on disk.
"""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Callable

from source.adapters.system.net.tcp_remote_client import TcpRemoteClient
from source.adapters.system.service_node import MAILBOX_DB
from source.application.use_cases.client_app import EntryKind
from source.composition.launcher import LocalCluster
from source.domain.identifiers import MessageId, UserId
from source.domain.outgoing_status import OutgoingStatus

PASSWORD = "password-123"


def until(check: Callable[[], bool], what: str, timeout_s: float = 20) -> None:
    """Wait until ``check()`` is true; fail with ``what`` after ``timeout_s``."""
    deadline = time.monotonic() + timeout_s
    while not check():
        assert time.monotonic() < deadline, f"not in time: {what}"
        time.sleep(0.1)


def envelopes_on(cluster: LocalCluster, node: str, receiver: UserId) -> int:
    """How many envelopes for ``receiver`` the mailbox of ``node`` keeps on disk.

    Read-only, next to the running node: SQLite lets a reader in while the
    node writes.
    """
    path = cluster.config.cluster.node_dir() / node / MAILBOX_DB
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
        (count,) = db.execute(
            "SELECT COUNT(*) FROM mailbox_v2 WHERE receiver_id = ?",
            (receiver.value,),
        ).fetchone()
    return int(count)


def copies_of(cluster: LocalCluster, message: MessageId) -> int:
    """On how many nodes' disks the envelope of ``message`` is stored."""
    count = 0
    for node in nodes_of(cluster):
        path = cluster.config.cluster.node_dir() / node / MAILBOX_DB
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
            row = db.execute(
                "SELECT 1 FROM mailbox_v2 WHERE message_id = ?", (message.value,)
            ).fetchone()
        count += row is not None
    return count


def nodes_of(cluster: LocalCluster) -> list[str]:
    return [node.value for node in cluster.config.cluster.cluster.node_ids]


class People:
    """alice and bob, registered and contacts of each other."""

    def __init__(self, cluster: LocalCluster) -> None:
        self.cluster = cluster
        self.alice = TcpRemoteClient(cluster.control_of("alice"))
        self.bob = TcpRemoteClient(cluster.control_of("bob"))
        self.alice_id = self.alice.register("Alice", PASSWORD).user_id
        self.bob_id = self.bob.register("Bob", PASSWORD).user_id
        self.alice.add_contact(self.bob.profile().link)

        def bob_has_the_request() -> bool:
            self.bob.tick()
            return bool(self.bob.pending_requests())

        until(bob_has_the_request, "bob gets alice's request")
        self.bob.accept(self.alice_id)

        def alice_sees_bob() -> bool:
            self.alice.tick()
            return bool(self.alice.contacts())

        until(alice_sees_bob, "alice sees bob as a contact")

    def reconnect_bob(self) -> None:
        """Bob's device started again: connect to its new control port and log in."""
        self.bob.close()
        self.bob = TcpRemoteClient(self.cluster.control_of("bob"))
        self.bob.login(PASSWORD)

    def got(self, who: TcpRemoteClient, sender: UserId) -> list[str]:
        """After a tick of ``who``: the texts it received from ``sender``, in order."""
        who.tick()
        history = who.history(sender)
        return [e.body for e in history if e.kind is EntryKind.RECEIVED]

    def statuses(self, who: TcpRemoteClient, contact: UserId) -> list[OutgoingStatus]:
        """The state of each message ``who`` sent to ``contact``, in order."""
        who.tick()
        history = who.history(contact)
        return [e.status for e in history if e.status is not None]

    def sent(
        self, who: TcpRemoteClient, contact: UserId
    ) -> list[tuple[MessageId, OutgoingStatus]]:
        """Each message ``who`` sent to ``contact``: its id and its state, in order."""
        history = who.history(contact)
        return [
            (e.message_id, e.status)
            for e in history
            if e.message_id is not None and e.status is not None
        ]

    def close(self) -> None:
        self.alice.close()
        self.bob.close()
