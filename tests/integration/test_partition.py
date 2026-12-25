"""A partition 2|3: the minority keeps its messages queued, the majority accepts.

Real processes: 5 nodes, alice and bob, split by the fault rules into
``node-1, node-2, alice`` and ``node-3, node-4, node-5, bob``. While split:

* bob's messages are accepted: his side has a write quorum of 3;
* alice's stay queued, however many times she retries: her side has 2;
* nothing is ever ``accepted`` with fewer than 3 copies on disk, and that is
  checked against the nodes' mailboxes, not trusted from the device.

Once healed, every message goes out and each one shows once.
"""

from __future__ import annotations

import time

from source.adapters.system.net.tcp_remote_client import TcpRemoteClient
from source.composition.launcher import LocalCluster
from source.composition.local_faults import LocalFaults
from source.domain.identifiers import UserId
from source.domain.outgoing_status import OutgoingStatus
from tests.support.local_cluster import LaunchCluster
from tests.support.people import People, copies_of, until

MINORITY = ["node-1", "node-2", "alice"]
MAJORITY = ["node-3", "node-4", "node-5", "bob"]
WRITE_QUORUM = 3
SPLIT_FOR_S = 4.0  # how long the devices keep retrying while split


def check_no_accepted_below_quorum(
    cluster: LocalCluster, people: People, who: TcpRemoteClient, contact: UserId
) -> list[OutgoingStatus]:
    """Fail if a message of ``who`` is ``accepted`` with fewer than 3 copies."""
    statuses = []
    for message, status in people.sent(who, contact):
        if status is OutgoingStatus.ACCEPTED:
            copies = copies_of(cluster, message)
            assert copies >= WRITE_QUORUM, f"accepted with {copies} copies"
        statuses.append(status)
    return statuses


def test_the_minority_queues_the_majority_accepts_and_healing_sends_everything(
    local_cluster: LaunchCluster,
) -> None:
    cluster = local_cluster(fault_injection=True)
    faults = LocalFaults(cluster)
    people = People(cluster)
    alice, bob = people.alice, people.bob
    try:
        faults.partition([MINORITY, MAJORITY])
        for n in range(2):
            assert alice.send(people.bob_id, f"alice {n}").status is (
                OutgoingStatus.QUEUED
            )
            assert bob.send(people.alice_id, f"bob {n}").status is (
                OutgoingStatus.ACCEPTED
            )

        # While split, both keep ticking (alice retries her queue): her
        # messages never become accepted, his never lose a copy, and alice,
        # with 2 nodes, cannot collect his.
        deadline = time.monotonic() + SPLIT_FOR_S
        while time.monotonic() < deadline:
            alice.tick()
            bob.tick()
            assert (
                check_no_accepted_below_quorum(cluster, people, alice, people.bob_id)
                == [OutgoingStatus.QUEUED] * 2
            )
            assert (
                check_no_accepted_below_quorum(cluster, people, bob, people.alice_id)
                == [OutgoingStatus.ACCEPTED] * 2
            )
            time.sleep(0.2)
        for message, _ in people.sent(alice, people.bob_id):
            assert copies_of(cluster, message) <= 2  # only on her side
        assert people.got(alice, people.bob_id) == []
        assert people.got(bob, people.alice_id) == []

        # Healed: alice's queue goes out, alice collects bob's, each once.
        faults.rejoin()
        until(
            lambda: people.got(bob, people.alice_id) == ["alice 0", "alice 1"],
            "bob gets alice's messages",
        )
        until(
            lambda: people.got(alice, people.bob_id) == ["bob 0", "bob 1"],
            "alice gets bob's messages",
        )
        until(
            lambda: (
                people.statuses(alice, people.bob_id) == [OutgoingStatus.DELIVERED] * 2
                and people.statuses(bob, people.alice_id)
                == [OutgoingStatus.DELIVERED] * 2
            ),
            "both see their messages delivered",
        )
        assert people.got(bob, people.alice_id) == ["alice 0", "alice 1"]
        assert people.got(alice, people.bob_id) == ["bob 0", "bob 1"]
    finally:
        people.close()
