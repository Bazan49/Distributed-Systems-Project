"""``deploy/cluster.py``, checked without Docker: a fake ``docker`` keeps the state.

The fake answers the few commands the script uses as Docker does (``ps``,
``inspect``, ``run``, ``logs``, ``exec``...), so each order is checked by what
it leaves behind: containers, networks, volumes and rules files. The real
Docker is tried by hand, as the README explains (*Running it in Docker*).
"""

from __future__ import annotations

import json
import sys
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from deploy import cluster
from deploy.cluster import (
    DEVICE,
    EXIT_FAILED,
    EXIT_OK,
    EXIT_USAGE,
    NETWORK,
    NODE,
    Cluster,
    ClusterError,
    Docker,
    Done,
    UsageError,
    is_device_name,
    partition_rules,
)
from source.adapters.system.net.fault_hooks import Action, FaultRule, FaultRules

NODES = ["node-1", "node-2", "node-3", "node-4", "node-5"]
RULES_DIR = "/data/devices"


# ============================== the fake docker ==============================
@dataclass
class FakeContainer:
    role: str
    program: list[str]
    args: list[str]
    status: str = "running"
    networks: set[str] = field(default_factory=lambda: {NETWORK})
    console: list[str] = field(default_factory=list)
    files: dict[str, bytes] = field(default_factory=dict)


@dataclass
class FakeDocker:
    """Just enough of the Docker CLI, with its state in memory."""

    broken: set[str] = field(default_factory=set)  # say no READY and exit
    silent: set[str] = field(default_factory=set)  # never say READY
    no_logs: set[str] = field(default_factory=set)  # nothing in /data/logs
    containers: dict[str, FakeContainer] = field(default_factory=dict)
    networks: set[str] = field(default_factory=set)
    volumes: set[str] = field(default_factory=set)
    calls: list[list[str]] = field(default_factory=list)

    def __call__(self, *args: str, stdin: bytes | None = None) -> Done:
        self.calls.append(list(args))
        handler = getattr(self, "do_" + args[0])
        result: Done = handler(list(args[1:]), stdin)
        return result

    def ok(self, out: str = "") -> Done:
        return Done(0, out, "")

    def fail(self, err: str) -> Done:
        return Done(1, "", err)

    def boot(self, name: str) -> None:
        box = self.containers[name]
        if name in self.broken:
            box.console.append("Traceback: it cannot start")
            box.status = "exited"
        elif name not in self.silent:
            box.console.append(f"READY {name} ...")

    # ------------------------------- commands -------------------------------
    def do_build(self, args: list[str], stdin: bytes | None) -> Done:
        return self.ok()

    def do_network(self, args: list[str], stdin: bytes | None) -> Done:
        action, name = args[0], args[1]
        if action == "inspect":
            return self.ok("[{}]") if name in self.networks else self.fail("not found")
        if action == "create":
            self.networks.add(name)
        elif action == "rm":
            if name not in self.networks:
                return self.fail("not found")
            self.networks.discard(name)
        elif action == "connect":
            self.containers[args[2]].networks.add(name)
        elif action == "disconnect":
            self.containers[args[2]].networks.discard(name)
        return self.ok()

    def do_run(self, args: list[str], stdin: bytes | None) -> Done:
        options: dict[str, str] = {}
        rest = list(args)
        while rest[0].startswith("--"):
            flag = rest.pop(0)
            if flag in ("--detach", "--init"):
                continue
            options[flag] = rest.pop(0)
        name = options["--name"]
        assert options["--network"] in self.networks, "the network must exist"
        self.volumes.add(options["--volume"].split(":")[0])
        self.containers[name] = FakeContainer(
            role=options["--label"].split("=")[1], program=rest[1:], args=list(args)
        )
        self.boot(name)
        return self.ok("container-id\n")

    def do_ps(self, args: list[str], stdin: bytes | None) -> Done:
        return self.ok("".join(f"{name}\n" for name in self.containers))

    def do_inspect(self, args: list[str], stdin: bytes | None) -> Done:
        entries = [
            {
                "Name": "/" + name,
                "Config": {"Labels": {cluster.ROLE_LABEL: box.role}},
                "State": {"Status": box.status},
                "NetworkSettings": {"Networks": {n: {} for n in box.networks} or None},
            }
            for name, box in self.containers.items()
            if name in args
        ]
        return self.ok(json.dumps(entries))

    def do_logs(self, args: list[str], stdin: bytes | None) -> Done:
        box = self.containers[args[-1]]
        return self.ok("".join(line + "\n" for line in box.console))

    def do_exec(self, args: list[str], stdin: bytes | None) -> Done:
        if args[0] == "-i":
            args = args[1:]
        box = self.containers[args[0]]
        command = args[1:]
        if box.status != "running":
            return self.fail("container is not running")
        if command[:2] == ["python", "-c"] and "SIGKILL" in command[2]:
            self.boot(args[0])  # crashed, and on-failure starts it again
            return Done(137, "", "")
        if command[:2] == ["sh", "-c"]:
            path = command[2].split('"')[-2]  # cat > "<p>.tmp" && mv -f ... "<p>"
            assert stdin is not None
            box.files[path] = stdin
            return self.ok()
        if command[:2] == ["rm", "-f"]:
            box.files.pop(command[2], None)
            return self.ok()
        raise AssertionError(f"unexpected exec: {command}")

    def do_stop(self, args: list[str], stdin: bytes | None) -> Done:
        self.containers[args[0]].status = "exited"
        return self.ok()

    def do_start(self, args: list[str], stdin: bytes | None) -> Done:
        self.containers[args[0]].status = "running"
        self.boot(args[0])
        return self.ok()

    def do_rm(self, args: list[str], stdin: bytes | None) -> Done:
        for name in args[1:]:
            del self.containers[name]
        return self.ok()

    def do_volume(self, args: list[str], stdin: bytes | None) -> Done:
        self.volumes.discard(args[1])
        return self.ok()

    def do_cp(self, args: list[str], stdin: bytes | None) -> Done:
        name = args[0].split(":")[0]
        if name in self.no_logs:
            return self.fail("Could not find the file /data/logs")
        Path(args[1], f"{name}.jsonl").write_text('{"event": "x"}\n', encoding="utf-8")
        return self.ok()


# ================================ fixtures ================================
@pytest.fixture
def docker() -> FakeDocker:
    return FakeDocker()


@pytest.fixture
def said() -> list[str]:
    return []


@pytest.fixture
def make(docker: FakeDocker, said: list[str]) -> Cluster:
    return Cluster(docker, out=said.append, timeout_s=0.5, sleep=lambda _: None)


@pytest.fixture
def up(make: Cluster) -> Cluster:
    make.up(["alice", "bob"], fast_kdf=True)
    return make


def rules_of(docker: FakeDocker, device: str) -> FaultRules | None:
    raw = docker.containers[device].files.get(f"{RULES_DIR}/{device}.faults")
    return None if raw is None else FaultRules.from_bytes(raw)


# =============================== partitions ===============================
def test_each_device_blocks_every_name_of_the_other_sides() -> None:
    rules = partition_rules(
        [["node-1", "node-2", "alice"], ["node-3", "node-4", "node-5", "bob"]],
        ["alice", "bob", "carol"],
    )
    assert rules == {
        "alice": FaultRules(
            (FaultRule(("node-3", "node-4", "node-5", "bob"), Action.BLOCK),)
        ),
        "bob": FaultRules((FaultRule(("node-1", "node-2", "alice"), Action.BLOCK),)),
    }


def test_three_sides_block_the_other_two() -> None:
    rules = partition_rules(
        [["node-1", "alice"], ["node-2"], ["bob"]], ["alice", "bob"]
    )
    assert rules["alice"].rules[0].to == ("node-2", "bob")
    assert rules["bob"].rules[0].to == ("node-1", "alice", "node-2")


@pytest.mark.parametrize(
    ("sides", "message"),
    [
        ([["node-1", "alice"]], "at least two sides"),
        ([["node-1", "alice"], []], "cannot be empty"),
        ([["node-1", "alice"], ["node-1", "bob"]], "more than one side: node-1"),
        ([["node-1", "node-2"], ["node-3"]], "needs a device"),
    ],
)
def test_a_partition_that_makes_no_sense_is_refused(
    sides: list[list[str]], message: str
) -> None:
    with pytest.raises(UsageError, match=message):
        partition_rules(sides, ["alice", "bob"])


@pytest.mark.parametrize(
    ("name", "valid"),
    [
        ("alice", True),
        ("dev-2", True),
        ("Alice", False),
        ("a_b", False),  # a file name, but not a host name
        ("", False),
        ("-x", False),
    ],
)
def test_a_device_name_is_a_file_name_and_a_host_name(name: str, valid: bool) -> None:
    assert is_device_name(name) is valid


# ================================== up ==================================
def test_up_starts_every_node_and_device_with_its_own_volume(
    up: Cluster, docker: FakeDocker, said: list[str]
) -> None:
    assert list(docker.containers) == [*NODES, "alice", "bob"]
    assert docker.networks == {NETWORK}
    assert docker.volumes == {f"p08-{name}" for name in [*NODES, "alice", "bob"]}
    node = docker.containers["node-1"]
    assert node.role == NODE
    assert node.program == ["node", "--node", "node-1"]
    for option in [
        ["--hostname", "node-1"],
        ["--restart", "on-failure"],
        ["--volume", "p08-node-1:/data"],
        ["--label", "p08.role=node"],
    ]:
        index = node.args.index(option[0])
        assert node.args[index : index + 2] == option
    assert "--init" in node.args
    alice = docker.containers["alice"]
    assert alice.role == DEVICE
    assert alice.program == [
        "device",
        "--device",
        "alice",
        "--fault-injection",
        "--fast-kdf",
    ]
    commands = [call[0] for call in docker.calls]
    assert commands.index("build") < commands.index("run")
    assert said[-1] == "the cluster is up: 5 nodes, 2 devices"


def test_up_waits_for_every_node_before_any_device(
    make: Cluster, docker: FakeDocker
) -> None:
    make.up(["alice"])
    runs = [call[call.index("--name") + 1] for call in docker.calls if call[0] == "run"]
    assert runs == [*NODES, "alice"]
    first_device_run = next(
        i for i, call in enumerate(docker.calls) if call[0] == "run" and "alice" in call
    )
    waited = {call[-1] for call in docker.calls[:first_device_run] if call[0] == "logs"}
    assert waited == set(NODES)
    assert "--fast-kdf" not in docker.containers["alice"].program


def test_up_can_skip_the_build_and_reuses_the_network(
    make: Cluster, docker: FakeDocker
) -> None:
    docker.networks.add(NETWORK)
    make.up(build=False)
    assert not any(call[0] == "build" for call in docker.calls)
    assert ["network", "create", NETWORK] not in docker.calls
    assert list(docker.containers) == NODES


@pytest.mark.parametrize(
    ("devices", "message"),
    [
        (["Alice"], "not a valid device name"),
        (["node-2"], "the name of a node"),
        (["alice", "alice"], "listed twice"),
    ],
)
def test_up_refuses_bad_devices_before_touching_anything(
    make: Cluster, docker: FakeDocker, devices: list[str], message: str
) -> None:
    with pytest.raises(UsageError, match=message):
        make.up(devices)
    assert docker.calls == []


def test_up_twice_is_refused(up: Cluster, docker: FakeDocker) -> None:
    with pytest.raises(UsageError, match="already up"):
        up.up()


def test_a_node_that_cannot_start_stops_up_with_its_logs(
    make: Cluster, docker: FakeDocker
) -> None:
    docker.broken.add("node-3")
    with pytest.raises(ClusterError, match=r"node-3 stopped \(exited\)") as error:
        make.up(["alice"])
    assert "Traceback: it cannot start" in str(error.value)
    assert "alice" not in docker.containers


def test_a_node_that_never_says_ready_runs_out_of_time(
    docker: FakeDocker, said: list[str]
) -> None:
    docker.silent.add("node-1")
    slow = Cluster(docker, out=said.append, timeout_s=0.05, sleep=lambda _: None)
    with pytest.raises(ClusterError, match="node-1 did not say READY in time"):
        slow.up()


def test_a_docker_that_fails_says_why(make: Cluster) -> None:
    def failing(*args: str, stdin: bytes | None = None) -> Done:
        return Done(0, "", "") if args[0] == "ps" else Done(1, "", "no space left")

    broken = Cluster(failing, out=lambda _: None)
    with pytest.raises(ClusterError, match="docker build --file: no space left"):
        broken.up()


# ============================ crashes and stops ============================
def test_kill_waits_until_docker_starts_it_again(
    up: Cluster, docker: FakeDocker, said: list[str]
) -> None:
    up.kill(["node-2"])
    console = docker.containers["node-2"].console
    assert console.count("READY node-2 ...") == 2
    assert said[-1] == "node-2 ready again"


def test_a_kill_that_docker_does_not_undo_is_an_error(
    up: Cluster, docker: FakeDocker
) -> None:
    docker.silent.add("node-2")  # killed, and never back
    up.timeout_s = 0.05
    with pytest.raises(ClusterError, match="did not say READY in time"):
        up.kill(["node-2"])


def test_stop_leaves_it_down_and_start_brings_it_back(
    up: Cluster, docker: FakeDocker, said: list[str]
) -> None:
    up.stop(["node-4", "node-5"])
    assert docker.containers["node-4"].status == "exited"
    assert docker.containers["node-5"].status == "exited"
    with pytest.raises(UsageError, match="not running"):
        up.kill(["node-4"])
    up.start(["node-4"])
    assert docker.containers["node-4"].status == "running"
    assert docker.containers["node-4"].console.count("READY node-4 ...") == 2
    up.start(["node-1"])
    assert said[-1] == "node-1 is already running"


def test_an_unknown_name_is_refused(up: Cluster) -> None:
    with pytest.raises(UsageError, match=r"not in the cluster: node-9 \(known: node-1"):
        up.stop(["node-9"])


def test_without_a_cluster_the_names_are_unknown(make: Cluster) -> None:
    with pytest.raises(UsageError, match="none: run up first"):
        make.isolate(["node-1"])


# ======================= isolation and partitions =======================
def test_isolate_takes_it_off_the_network_and_rejoin_brings_it_back(
    up: Cluster, docker: FakeDocker
) -> None:
    up.isolate(["node-3", "alice"])
    assert docker.containers["node-3"].networks == set()
    assert docker.containers["alice"].networks == set()
    up.isolate(["node-3"])  # twice: nothing to do
    up.rejoin(["node-3"])
    assert docker.containers["node-3"].networks == {NETWORK}
    assert docker.containers["alice"].networks == set()


def test_partition_writes_the_rules_of_each_device(
    up: Cluster, docker: FakeDocker
) -> None:
    sides = [["node-1", "node-2", "alice"], ["node-3", "node-4", "node-5", "bob"]]
    up.partition(sides)
    expected = partition_rules(sides, ["alice", "bob"])
    assert rules_of(docker, "alice") == expected["alice"]
    assert rules_of(docker, "bob") == expected["bob"]
    assert rules_of(docker, "node-1") is None


def test_rejoin_with_no_names_undoes_everything(
    up: Cluster, docker: FakeDocker
) -> None:
    up.partition([["node-1", "alice"], ["node-2", "bob"]])
    up.isolate(["node-5"])
    up.rejoin()
    assert all(box.networks == {NETWORK} for box in docker.containers.values())
    assert rules_of(docker, "alice") is None
    assert rules_of(docker, "bob") is None


def test_rules_of_a_stopped_device_stay_until_it_runs(
    up: Cluster, docker: FakeDocker, said: list[str]
) -> None:
    up.partition([["node-1", "alice"], ["node-2", "bob"]])
    up.stop(["alice"])
    up.rejoin(["alice"])
    assert "rejoin it again after start" in said[-1]
    up.start(["alice"])
    assert rules_of(docker, "alice") is not None
    up.rejoin(["alice"])
    assert rules_of(docker, "alice") is None


def test_a_partition_with_unknown_names_touches_nothing(
    up: Cluster, docker: FakeDocker
) -> None:
    with pytest.raises(UsageError, match="not in the cluster: carol"):
        up.partition([["node-1", "alice"], ["carol"]])
    assert rules_of(docker, "alice") is None


# ================================== logs ==================================
def test_logs_gathers_every_container_in_one_folder(
    up: Cluster, docker: FakeDocker, said: list[str], tmp_path: Path
) -> None:
    docker.no_logs.add("bob")
    up.stop(["node-2"])
    folder = tmp_path / "logs"
    up.logs(folder)
    assert sorted(p.name for p in folder.glob("*.jsonl")) == sorted(
        f"{name}.jsonl" for name in [*NODES, "alice"]
    )
    assert (folder / "node-1.out").read_text(encoding="utf-8") == "READY node-1 ...\n"
    assert (folder / "bob.out").exists()
    assert any(line.startswith("bob: no logs yet") for line in said)
    assert said[-1] == f"    python tools/logview.py {folder}/*.jsonl"


def test_logs_without_a_cluster_is_refused(make: Cluster, tmp_path: Path) -> None:
    with pytest.raises(UsageError, match="no cluster"):
        make.logs(tmp_path)


# ============================ status and down ============================
def test_status_shows_each_container(up: Cluster, said: list[str]) -> None:
    up.stop(["node-2"])
    up.isolate(["bob"])
    said.clear()
    up.status()
    assert len(said) == 7
    assert said[0].split() == ["node-1", "node", "running", "on", "the", "network"]
    assert said[1].split()[:3] == ["node-2", "node", "exited"]
    assert said[6].split() == ["bob", "device", "running", "ISOLATED"]


def test_status_without_a_cluster(make: Cluster, said: list[str]) -> None:
    make.status()
    assert said == ["no cluster: run up"]


def test_down_removes_containers_volumes_and_network(
    up: Cluster, docker: FakeDocker
) -> None:
    up.down()
    assert docker.containers == {}
    assert docker.volumes == set()
    assert docker.networks == set()
    up.down()  # nothing left: still fine


def test_down_can_keep_the_data(up: Cluster, docker: FakeDocker) -> None:
    up.down(keep_data=True)
    assert docker.containers == {}
    assert len(docker.volumes) == 7


# ================================ the CLI ================================
def test_run_does_each_order(up: Cluster, docker: FakeDocker, tmp_path: Path) -> None:
    assert cluster.run(["status"], up) == EXIT_OK
    assert cluster.run(["kill", "node-1"], up) == EXIT_OK
    assert cluster.run(["stop", "node-2", "node-3"], up) == EXIT_OK
    assert cluster.run(["start", "node-2"], up) == EXIT_OK
    assert cluster.run(["isolate", "node-4"], up) == EXIT_OK
    assert cluster.run(["rejoin", "node-4"], up) == EXIT_OK
    assert cluster.run(["partition", "node-1,alice", "node-2,,bob"], up) == EXIT_OK
    assert rules_of(docker, "alice") == FaultRules(
        (FaultRule(("node-2", "bob"), Action.BLOCK),)
    )
    assert cluster.run(["rejoin"], up) == EXIT_OK
    assert cluster.run(["logs", "--to", str(tmp_path / "l")], up) == EXIT_OK
    assert cluster.run(["down", "--keep-data"], up) == EXIT_OK
    assert docker.containers == {}
    assert (
        cluster.run(["up", "--devices", "carol", "--no-build", "--fast-kdf"], up) == 0
    )
    assert "--fast-kdf" in docker.containers["carol"].program


def test_run_says_what_went_wrong(
    up: Cluster, docker: FakeDocker, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cluster.run(["stop", "node-9"], up) == EXIT_USAGE
    assert "error: not in the cluster: node-9" in capsys.readouterr().err
    docker.silent.add("node-1")
    up.timeout_s = 0.01
    assert cluster.run(["kill", "node-1"], up) == EXIT_FAILED
    assert "did not say READY in time" in capsys.readouterr().err


def test_run_refuses_an_unknown_order() -> None:
    with pytest.raises(SystemExit) as exit_:
        cluster.run(["explode"])
    assert exit_.value.code == EXIT_USAGE


def test_run_builds_its_own_cluster_from_the_docker_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    docker = FakeDocker()
    monkeypatch.setattr(cluster, "Docker", lambda: docker)
    assert cluster.run(["status"]) == EXIT_OK
    assert docker.calls == [
        ["ps", "--all", "--filter", "label=p08.role", "--format", "{{.Names}}"]
    ]


# ============================ the real runner ============================
def test_the_runner_returns_what_the_program_said() -> None:
    run = Docker(sys.executable)
    done = run("-c", "import sys; print(sys.stdin.read()); sys.exit(3)", stdin=b"hi")
    assert done == Done(3, "hi\n", "")


def test_without_docker_installed_it_says_so() -> None:
    with pytest.raises(ClusterError, match="is not installed"):
        Docker("/no/such/docker")("ps")
