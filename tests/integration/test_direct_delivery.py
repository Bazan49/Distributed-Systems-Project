"""The direct path when the receiver's acknowledgement does not arrive in time.

Real processes: 5 nodes, alice and bob, both online. The rest of the direct
path is in ``test_security.py``: a message delivered at once (in the test of
the altered presence) and an acknowledgement signed by someone else.
"""

from __future__ import annotations

from source.adapters.system.net.fault_hooks import (
    Action,
    FaultRule,
    Lost,
    faults_file,
    write_rules,
)
from source.application.use_cases.client_app import ClientPolicy
from source.domain.outgoing_status import OutgoingStatus
from tests.support.local_cluster import LaunchCluster
from tests.support.people import People, copies_of, until

TEXT = "see you at seven"
# Bob collects every collect interval (10 s): the mailbox copy is read at the
# next one. A margin on top, for a slow CI.
NEXT_COLLECT_S = ClientPolicy().collect_interval_ms / 1000 + 20


def test_a_late_acknowledgement_sends_it_to_the_mailboxes_and_the_copy_is_dropped_by_id(
    local_cluster: LaunchCluster,
) -> None:
    """Bob gets the message directly, but his acknowledgement does not reach alice.

    What it does: a rule of alice's device loses every answer of bob's device,
    while her calls still reach it. For alice, that is an acknowledgement too
    late: she gives up at the deadline of the direct call. Alice sends one
    message, the rule is removed, and bob collects at his next collect.

    What it checks:

    - alice's send comes back ACCEPTED: after the direct call timed out, the
      message went to the mailboxes;
    - bob already has it, from the direct path;
    - bob collects the mailbox copy and, since he has a message with its id,
      does not show it again; he confirms it, so no node keeps it, and his
      receipt marks it DELIVERED for alice.
    """
    cluster = local_cluster(fault_injection=True)
    people = People(cluster)
    rules = faults_file(cluster.config.cluster.devices_dir(), "alice")
    try:
        bob = cluster.device_host("bob")
        write_rules(rules, [FaultRule((bob,), Action.DROP, what=Lost.ANSWER)])
        sent = people.alice.send(people.bob_id, TEXT)
        assert sent.status is OutgoingStatus.ACCEPTED
        rules.unlink()
        assert people.got(people.bob, people.alice_id) == [TEXT]

        until(
            lambda: copies_of(cluster, sent.message_id) == 0,
            "the nodes delete the copy",
            timeout_s=NEXT_COLLECT_S,
        )
        until(
            lambda: (
                people.statuses(people.alice, people.bob_id)
                == [OutgoingStatus.DELIVERED]
            ),
            "bob's receipt marks it delivered",
        )
        assert people.got(people.bob, people.alice_id) == [TEXT]
    finally:
        people.close()
