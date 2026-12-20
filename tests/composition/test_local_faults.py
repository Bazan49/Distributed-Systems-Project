"""The fault orders on local processes: the same as in Docker, done the local way.

The rules each order writes are checked on a cluster that is not started;
what the orders do, on real processes: 5 nodes, and alice and bob, who
write to each other across a partition, an isolation and a crash.
"""

from __future__ import annotations

import inspect
import json
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from deploy.cluster import Cluster, Done
from source.adapters.system.net.fault_hooks import FaultRules, faults_file
from source.adapters.system.net.rpc import RpcClient
from source.adapters.system.net.tcp_remote_client import TcpRemoteClient
from source.composition.launcher import LocalCluster, load_launch_config
from source.composition.local_faults import ClusterFaults, FaultError, LocalFaults
from source.domain.identifiers import UserId
from source.domain.node_id import NodeId
from source.domain.outgoing_status import OutgoingStatus
from tests.support.local_cluster import LaunchCluster, write_cluster_config

NODES = ["node-1", "node-2", "node-3", "node-4", "node-5"]
PASSWORD = "password-123"


# ====================== the same orders in both modes ======================
def test_docker_and_local_processes_have_the_same_orders() -> None:
    def no_docker(*args: str, stdin: bytes | None = None) -> Done:
        return Done(0, "", "")

    docker: ClusterFaults = Cluster(no_docker)  # mypy checks they fit
    orders = ["kill", "stop", "start", "isolate", "rejoin", "partition", "logs"]
    for order in orders:
        local = inspect.signature(getattr(LocalFaults, order))
        remote = inspect.signature(getattr(type(docker), order))
        assert list(local.parameters) == list(remote.parameters), order


# ============================ the rules written ============================
@pytest.fixture
def unstarted(tmp_path: Path) -> LocalCluster:
    """A cluster with fault injection whose processes were never started."""
    path = write_cluster_config(tmp_path, nodes=5, devices=("alice", "bob"))
    return LocalCluster(load_launch_config(path), fault_injection=True)


def rules(cluster: LocalCluster, device: str) -> list[str] | None:
    """What ``device`` blocks, as written in its file; None: no file."""
    path = faults_file(cluster.config.cluster.devices_dir(), device)
    if not path.exists():
        return None
    (rule,) = FaultRules.from_bytes(path.read_bytes()).rules
    return list(rule.to)


def address(cluster: LocalCluster, node: str) -> str:
    return str(cluster.address_of(NodeId(node)))


def test_each_device_has_its_own_loopback_address(unstarted: LocalCluster) -> None:
    assert unstarted.device_host("alice") == "127.0.1.1"
    assert unstarted.device_host("bob") == "127.0.1.2"


def test_an_isolated_node_is_blocked_by_every_device(unstarted: LocalCluster) -> None:
    faults = LocalFaults(unstarted)
    faults.isolate(["node-3"])
    assert rules(unstarted, "alice") == [address(unstarted, "node-3")]
    assert rules(unstarted, "bob") == [address(unstarted, "node-3")]


def test_an_isolated_device_blocks_everything_and_everyone_blocks_it(
    unstarted: LocalCluster,
) -> None:
    faults = LocalFaults(unstarted)
    faults.isolate(["alice"])
    assert rules(unstarted, "alice") == [
        *(address(unstarted, node) for node in NODES),
        "127.0.1.2",
    ]
    assert rules(unstarted, "bob") == ["127.0.1.1"]


def test_a_partition_and_an_isolation_add_up(unstarted: LocalCluster) -> None:
    faults = LocalFaults(unstarted)
    faults.partition([["node-1", "node-2", "alice"], ["node-3", "node-4", "bob"]])
    faults.isolate(["node-5"])
    assert rules(unstarted, "alice") == [
        address(unstarted, node) for node in ["node-3", "node-4", "node-5"]
    ] + ["127.0.1.2"]
    assert rules(unstarted, "bob") == [
        address(unstarted, node) for node in ["node-1", "node-2", "node-5"]
    ] + ["127.0.1.1"]


def test_rejoin_takes_a_name_out_of_everything(unstarted: LocalCluster) -> None:
    faults = LocalFaults(unstarted)
    faults.partition([["node-1", "alice"], ["node-2", "bob"]])
    faults.isolate(["node-3"])
    faults.rejoin(["node-2", "node-3"])
    assert rules(unstarted, "alice") == ["127.0.1.2"]
    assert rules(unstarted, "bob") == [address(unstarted, "node-1"), "127.0.1.1"]
    faults.rejoin(["bob"])  # what is left splits nothing: no partition
    assert faults.sides == []
    assert rules(unstarted, "alice") is None
    assert rules(unstarted, "bob") is None


def test_rejoin_with_no_names_undoes_everything(unstarted: LocalCluster) -> None:
    faults = LocalFaults(unstarted)
    faults.partition([["node-1", "alice"], ["node-2", "bob"]])
    faults.isolate(["node-4", "bob"])
    faults.rejoin()
    assert rules(unstarted, "alice") is None
    assert rules(unstarted, "bob") is None


@pytest.mark.parametrize(
    ("order", "message"),
    [
        (lambda f: f.isolate(["node-9"]), "not in the cluster: node-9"),
        (lambda f: f.partition([["node-1", "carol"], ["bob"]]), "carol"),
        (lambda f: f.partition([["node-1"], ["node-2"]]), "needs a device"),
        (lambda f: f.partition([["node-1", "alice"]]), "at least two sides"),
        (lambda f: f.stop(["node-9"]), "not in the cluster"),
    ],
)
def test_an_order_that_makes_no_sense_changes_nothing(
    unstarted: LocalCluster, order: Callable[[LocalFaults], None], message: str
) -> None:
    faults = LocalFaults(unstarted)
    with pytest.raises(FaultError, match=message):
        order(faults)
    assert rules(unstarted, "alice") is None
    assert faults.sides == []


def test_without_fault_injection_there_are_no_rules(tmp_path: Path) -> None:
    path = write_cluster_config(tmp_path, nodes=5, devices=("alice",))
    cluster = LocalCluster(load_launch_config(path))
    assert cluster.device_host("alice") == "127.0.0.1"
    faults = LocalFaults(cluster)
    with pytest.raises(FaultError, match="without fault injection"):
        faults.isolate(["node-1"])
    with pytest.raises(FaultError, match="without fault injection"):
        faults.rejoin()


# ============================ real processes ============================
def answers(cluster: LocalCluster, node: str) -> bool:
    with RpcClient() as client:
        outcome = client.call(cluster.address_of(NodeId(node)), "ping", b"", 1000)
    return outcome.answered


def boots(cluster: LocalCluster, process: str) -> list[int]:
    """The boot number of each ``node.listening`` / ``device.ready`` it logged."""
    folder = cluster.config.cluster.log_dir
    assert folder is not None
    lines = (folder / f"{process}.jsonl").read_text(encoding="utf-8").splitlines()
    return [
        event["boot"]
        for event in map(json.loads, lines)
        if event["event"] == "logging.configured"
    ]


def test_kill_starts_it_again_over_its_data(local_cluster: LaunchCluster) -> None:
    """A crash: the process dies, a new one comes back with the same data."""
    cluster = local_cluster(devices=("alice",))
    faults = LocalFaults(cluster)
    with TcpRemoteClient(cluster.control_of("alice")) as alice:
        alice.register("Alice", PASSWORD)
    old = cluster.process("node-2").popen.pid
    faults.kill(["node-2", "alice"])
    assert cluster.process("node-2").popen.pid != old
    assert answers(cluster, "node-2")
    assert boots(cluster, "node-2") == [1, 2]
    assert boots(cluster, "device-alice") == [1, 2]
    with TcpRemoteClient(cluster.control_of("alice")) as alice:
        assert alice.is_registered()  # the new process opened the same store


def test_stop_leaves_it_down_until_start(local_cluster: LaunchCluster) -> None:
    cluster = local_cluster(devices=())
    faults = LocalFaults(cluster)
    faults.stop(["node-4", "node-5"])
    assert cluster.process("node-4").popen.returncode == 0  # closed cleanly
    assert not answers(cluster, "node-4")
    assert not answers(cluster, "node-5")
    with pytest.raises(FaultError, match="not running: node-4"):
        faults.kill(["node-4"])
    faults.start(["node-4", "node-5", "node-1"])  # node-1 is running: untouched
    assert answers(cluster, "node-4")
    assert answers(cluster, "node-5")
    assert boots(cluster, "node-1") == [1]


def test_logs_gathers_every_process(
    local_cluster: LaunchCluster, tmp_path: Path
) -> None:
    cluster = local_cluster(devices=("alice",))
    folder = tmp_path / "gathered"
    LocalFaults(cluster).logs(folder)
    assert sorted(p.name for p in folder.iterdir()) == sorted(
        [*(f"{node}.jsonl" for node in NODES), "device-alice.jsonl"]
    )


# ---------------------- alice and bob across a fault ----------------------
def until(check: Callable[[], bool], what: str, timeout_s: float = 20) -> None:
    deadline = time.monotonic() + timeout_s
    while not check():
        assert time.monotonic() < deadline, f"not in time: {what}"
        time.sleep(0.1)


class People:
    """alice and bob, registered and contacts of each other."""

    def __init__(self, cluster: LocalCluster) -> None:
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

    def got(self, who: TcpRemoteClient, sender: UserId) -> list[str]:
        who.tick()
        return [e.body for e in who.history(sender) if e.kind.value == "received"]

    def close(self) -> None:
        self.alice.close()
        self.bob.close()


def test_a_partition_two_three_keeps_the_minority_waiting(
    local_cluster: LaunchCluster,
) -> None:
    """Only the side with 3 nodes accepts; once healed, both messages arrive."""
    cluster = local_cluster(fault_injection=True)
    faults = LocalFaults(cluster)
    people = People(cluster)
    try:
        faults.partition(
            [["node-1", "node-2", "alice"], ["node-3", "node-4", "node-5", "bob"]]
        )
        sent = people.alice.send(people.bob_id, "alice, on the side of 2")
        assert sent.status is OutgoingStatus.QUEUED
        sent = people.bob.send(people.alice_id, "bob, on the side of 3")
        assert sent.status is OutgoingStatus.ACCEPTED
        assert people.got(people.alice, people.bob_id) == []

        faults.rejoin()
        until(
            lambda: (
                people.got(people.bob, people.alice_id) == ["alice, on the side of 2"]
            ),
            "bob gets alice's message",
        )
        until(
            lambda: (
                people.got(people.alice, people.bob_id) == ["bob, on the side of 3"]
            ),
            "alice gets bob's message",
        )
    finally:
        people.close()


def test_an_isolated_device_gets_nothing_until_it_rejoins(
    local_cluster: LaunchCluster,
) -> None:
    cluster = local_cluster(fault_injection=True)
    faults = LocalFaults(cluster)
    people = People(cluster)
    try:
        faults.isolate(["bob"])
        sent = people.alice.send(people.bob_id, "while bob is away")
        assert sent.status is OutgoingStatus.ACCEPTED  # in the mailboxes
        assert people.got(people.bob, people.alice_id) == []
        faults.rejoin(["bob"])
        until(
            lambda: people.got(people.bob, people.alice_id) == ["while bob is away"],
            "bob gets the message",
        )
    finally:
        people.close()
