"""A receiver that is offline: mailboxes, collect, acknowledge and delete.

Real processes: 5 nodes, alice and bob. While bob's device is down, alice's
messages wait in the mailboxes of the nodes. When bob comes back he collects
them, shows each one once, acknowledges them, and the nodes delete them.
"""

from __future__ import annotations

from source.composition.local_faults import LocalFaults
from source.domain.outgoing_status import OutgoingStatus
from tests.support.local_cluster import LaunchCluster
from tests.support.people import People, envelopes_on, nodes_of, until

TEXTS = ["one", "two", "three"]


def test_an_offline_receiver_gets_each_message_once_and_the_nodes_delete_it(
    local_cluster: LaunchCluster,
) -> None:
    cluster = local_cluster()
    faults = LocalFaults(cluster)
    people = People(cluster)
    nodes = nodes_of(cluster)
    try:
        # 1. Bob goes offline: nobody answers on his direct path.
        faults.stop(["bob"])

        # 2. Alice's messages cannot be delivered directly: they are accepted
        #    once a write quorum of mailboxes has them, and wait there.
        for text in TEXTS:
            sent = people.alice.send(people.bob_id, text)
            assert sent.status is OutgoingStatus.ACCEPTED
        until(
            lambda: all(
                envelopes_on(cluster, node, people.bob_id) == len(TEXTS)
                for node in nodes
            ),
            "every mailbox keeps the 3 messages",
        )

        # 3. Bob comes back and collects them, in order.
        faults.start(["bob"])
        people.reconnect_bob()
        until(
            lambda: people.got(people.bob, people.alice_id) == TEXTS,
            "bob gets the 3 messages",
        )

        # 4. His acknowledgement reaches every node, which deletes them.
        until(
            lambda: all(
                envelopes_on(cluster, node, people.bob_id) == 0 for node in nodes
            ),
            "every node deletes the messages",
        )

        # 5. Collecting again shows nothing twice, and alice sees them delivered.
        for _ in range(3):
            assert people.got(people.bob, people.alice_id) == TEXTS
        until(
            lambda: (
                people.statuses(people.alice, people.bob_id)
                == [OutgoingStatus.DELIVERED] * len(TEXTS)
            ),
            "alice sees the 3 messages delivered",
        )
    finally:
        people.close()


def test_a_receiver_back_after_a_node_restart_still_gets_everything_once(
    local_cluster: LaunchCluster,
) -> None:
    """The mailboxes are on disk: a node restarted meanwhile still has its copy."""
    cluster = local_cluster()
    faults = LocalFaults(cluster)
    people = People(cluster)
    nodes = nodes_of(cluster)
    try:
        faults.stop(["bob"])
        sent = people.alice.send(people.bob_id, "kept on disk")
        assert sent.status is OutgoingStatus.ACCEPTED
        until(
            lambda: envelopes_on(cluster, "node-1", people.bob_id) == 1,
            "node-1 keeps the message",
        )
        faults.kill(["node-1"])  # a crash: it starts again over its files
        assert envelopes_on(cluster, "node-1", people.bob_id) == 1

        faults.start(["bob"])
        people.reconnect_bob()
        until(
            lambda: people.got(people.bob, people.alice_id) == ["kept on disk"],
            "bob gets the message",
        )
        until(
            lambda: all(
                envelopes_on(cluster, node, people.bob_id) == 0 for node in nodes
            ),
            "every node, the restarted one too, deletes it",
        )
        assert people.got(people.bob, people.alice_id) == ["kept on disk"]
    finally:
        people.close()
