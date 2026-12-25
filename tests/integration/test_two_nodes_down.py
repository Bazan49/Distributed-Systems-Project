"""Two nodes down: everything is accepted and collected; their old copies, harmless.

Real processes: 5 nodes, alice and bob. Bob is offline, so every message goes
through the mailboxes. One message is stored on the 5 nodes; then two nodes
go down, and two more messages are accepted by the 3 left. Bob collects the
three from those 3 and acknowledges them, but the two nodes that are down do
not hear it: when they come back they still hold the first message. Bob reads
it from them again, and it must not show twice.

A collect ends with the first 3 answers (R = 3), so it reads the old copy
only if a node that holds it is among them. To make sure it is, two of the
other nodes go down once the first two are back: the 3 nodes up are then the
whole read quorum. (A copy no read reaches stays until it expires: there is
no read repair.)
"""

from __future__ import annotations

import pytest

from source.application.use_cases.client_app import ClientPolicy
from source.composition.local_faults import LocalFaults
from source.domain.outgoing_status import OutgoingStatus
from tests.support.local_cluster import LaunchCluster
from tests.support.people import People, envelopes_on, nodes_of, until

# A device collects every collect interval (10 s): the nodes that come back
# are read at the next one. A margin on top, for a slow CI.
NEXT_COLLECT_S = ClientPolicy().collect_interval_ms / 1000 + 20


@pytest.mark.parametrize(
    "down",
    [
        pytest.param(["node-4", "node-5"], id="two-nodes"),
        pytest.param(["node-1", "node-2"], id="two-seeds"),
    ],
)
def test_with_two_nodes_down_nothing_is_lost_or_shown_twice(
    local_cluster: LaunchCluster, down: list[str]
) -> None:
    cluster = local_cluster()
    faults = LocalFaults(cluster)
    people = People(cluster)
    nodes = nodes_of(cluster)
    up = [node for node in nodes if node not in down]
    try:
        faults.stop(["bob"])

        # 1. A first message, on the 5 nodes.
        assert people.alice.send(people.bob_id, "before").status is (
            OutgoingStatus.ACCEPTED
        )
        until(
            lambda: all(envelopes_on(cluster, n, people.bob_id) == 1 for n in nodes),
            "the 5 nodes keep the first message",
        )

        # 2. Two nodes go down; the 3 left are a write quorum.
        faults.stop(down)
        for text in ["during 1", "during 2"]:
            sent = people.alice.send(people.bob_id, text)
            assert sent.status is OutgoingStatus.ACCEPTED
        assert all(envelopes_on(cluster, n, people.bob_id) == 3 for n in up)

        # 3. Bob comes back (the seeds may be down: one is enough) and gets
        #    the three from the 3 nodes up, a read quorum.
        faults.start(["bob"])
        people.reconnect_bob()
        everything = ["before", "during 1", "during 2"]
        until(
            lambda: people.got(people.bob, people.alice_id) == everything,
            "bob gets the three messages with two nodes down",
        )
        until(
            lambda: all(envelopes_on(cluster, n, people.bob_id) == 0 for n in up),
            "the nodes up delete them",
        )

        # 4. The two nodes come back with their old copy of the first message,
        #    and two others go down: the read quorum is now the two that came
        #    back and the one left.
        faults.start(down)
        assert all(envelopes_on(cluster, n, people.bob_id) == 1 for n in down)
        faults.stop(up[:2])

        # 5. Bob reads the old copy at his next collect (at most one collect
        #    interval later): it is acknowledged and deleted, and nothing shows
        #    twice.
        until(
            lambda: (
                people.got(people.bob, people.alice_id) == everything
                and all(envelopes_on(cluster, n, people.bob_id) == 0 for n in down)
            ),
            "the old copies are deleted without a duplicate",
            timeout_s=NEXT_COLLECT_S,
        )
        assert people.got(people.bob, people.alice_id) == everything
        until(
            lambda: (
                people.statuses(people.alice, people.bob_id)
                == [OutgoingStatus.DELIVERED] * 3
            ),
            "alice sees the three delivered",
        )
    finally:
        people.close()
