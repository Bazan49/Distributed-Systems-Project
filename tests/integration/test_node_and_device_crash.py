"""A node and a device crash at the same time: the device comes back and gets everything.

Real processes: 5 nodes, alice and bob. A crash is a SIGKILL: nothing is
closed cleanly. Two nodes and a device stopped cleanly are in
``test_two_nodes_down.py``.
"""

from __future__ import annotations

from source.domain.outgoing_status import OutgoingStatus
from tests.support.local_cluster import LaunchCluster
from tests.support.people import People, envelopes_on, nodes_of, until

BEFORE = "before the crash"
DURING = ["while bob is down 1", "while bob is down 2"]


def test_a_node_and_the_receivers_device_crash_and_he_gets_everything_once(
    local_cluster: LaunchCluster,
) -> None:
    """Bob's device and node-1 die together; bob comes back while node-1 is down.

    What it does: bob gets one message directly. Then his device and node-1
    are killed at once, and both stay down. Alice sends two more messages.
    Bob's device starts again over the store it had when it died, and bob
    logs in and collects, with node-1 still down.

    What it checks:

    - alice's messages are accepted by the 4 nodes left: bob's presence
      still names the address of the dead device, and the direct try fails;
    - bob's store survived the crash: he still has the first message, and
      the two new ones come after it, in order and once each, so his
      ordering state survived too;
    - the 4 nodes up delete them, and alice sees the three DELIVERED.
    """
    cluster = local_cluster()
    people = People(cluster)
    up = [node for node in nodes_of(cluster) if node != "node-1"]
    try:
        assert people.alice.send(people.bob_id, BEFORE).status is (
            OutgoingStatus.DELIVERED
        )

        cluster.kill_process("bob")
        cluster.kill_process("node-1")
        for text in DURING:
            sent = people.alice.send(people.bob_id, text)
            assert sent.status is OutgoingStatus.ACCEPTED

        cluster.start_process("bob")
        people.reconnect_bob()
        until(
            lambda: people.got(people.bob, people.alice_id) == [BEFORE, *DURING],
            "bob gets the two new messages after the first one",
        )
        until(
            lambda: all(envelopes_on(cluster, node, people.bob_id) == 0 for node in up),
            "the nodes up delete them",
        )
        until(
            lambda: (
                people.statuses(people.alice, people.bob_id)
                == [OutgoingStatus.DELIVERED] * 3
            ),
            "alice sees the three delivered",
        )
        assert people.got(people.bob, people.alice_id) == [BEFORE, *DURING]
    finally:
        people.close()
