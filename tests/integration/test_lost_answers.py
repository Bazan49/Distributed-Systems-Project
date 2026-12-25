"""Lost answers and repeated requests: each message is seen once.

Real processes: 5 nodes, alice and bob. Bob is offline, so alice's message
goes through the mailboxes.
"""

from __future__ import annotations

from source.adapters.system.net.fault_hooks import (
    Action,
    FaultRule,
    Lost,
    faults_file,
    write_rules,
)
from source.composition.local_faults import LocalFaults
from source.domain.node_id import NodeId
from source.domain.outgoing_status import OutgoingStatus
from tests.support.local_cluster import LaunchCluster
from tests.support.people import People, copies_of, envelopes_on, nodes_of, until

TEXT = "see you at seven"


def test_lost_answers_make_alice_repeat_the_deposit_and_bob_sees_the_message_once(
    local_cluster: LaunchCluster,
) -> None:
    """Three nodes store alice's message but their answers are lost; she repeats it.

    What it does: bob goes offline. A rule of alice's device loses every
    answer of node-1, node-2 and node-3, while her calls still reach them.
    Alice sends one message. Once the 5 nodes have it, the rule is removed,
    and her device retries on its own before any node is taken for dead, so
    the retry goes to the 5 again. Then bob comes back and collects.

    What it checks:

    - F8, the lost answer: alice's send comes back QUEUED, since only 2
      nodes confirmed it, although the 5 nodes stored it;
    - F9, the repeated request: her retry is accepted, so at least 3 nodes
      confirmed a deposit they already had, and each node still keeps one
      copy;
    - bob sees the message once; the nodes delete it, and alice sees it
      DELIVERED.
    """
    cluster = local_cluster(fault_injection=True)
    faults = LocalFaults(cluster)
    people = People(cluster)
    nodes = nodes_of(cluster)
    rules = faults_file(cluster.config.cluster.devices_dir(), "alice")
    try:
        faults.stop(["bob"])
        lost = tuple(str(cluster.address_of(NodeId(node))) for node in nodes[:3])
        write_rules(rules, [FaultRule(lost, Action.DROP, what=Lost.ANSWER)])
        sent = people.alice.send(people.bob_id, TEXT)
        assert sent.status is OutgoingStatus.QUEUED
        until(lambda: copies_of(cluster, sent.message_id) == 5, "the 5 nodes store it")
        rules.unlink()

        until(
            lambda: (
                people.statuses(people.alice, people.bob_id)
                == [OutgoingStatus.ACCEPTED]
            ),
            "the retry is accepted",
        )
        assert all(envelopes_on(cluster, node, people.bob_id) == 1 for node in nodes)

        faults.start(["bob"])
        people.reconnect_bob()
        until(lambda: people.got(people.bob, people.alice_id) == [TEXT], "bob gets it")
        until(
            lambda: all(
                envelopes_on(cluster, node, people.bob_id) == 0 for node in nodes
            ),
            "the nodes delete it",
        )
        until(
            lambda: (
                people.statuses(people.alice, people.bob_id)
                == [OutgoingStatus.DELIVERED]
            ),
            "alice sees it delivered",
        )
        assert people.got(people.bob, people.alice_id) == [TEXT]
    finally:
        people.close()
