"""The launcher of phase 2: every node and device as a local process, always stopped.

Acceptance criterion (task 1B.7): it starts 5 nodes and 2 devices, and
always stops them. Through the ``local_cluster`` fixture, the same one the
integration tests use.
"""

from __future__ import annotations

import io
import json
import logging
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from source.adapters.system.net.rpc import RpcClient
from source.adapters.system.net.tcp_remote_client import TcpRemoteClient
from source.composition.cluster_config import ConfigError
from source.composition.launcher import (
    EXIT_CANNOT_START,
    EXIT_OK,
    EXIT_USAGE,
    DeviceSpec,
    LaunchError,
    LocalCluster,
    ManagedProcess,
    launch,
    load_launch_config,
    run,
    stop_processes,
)
from source.domain.node_id import NodeId
from source.domain.node_replies import UNREACHABLE
from tests.composition.conftest import WAIT_S, wait_until
from tests.composition.test_node_main import ROOT
from tests.support.local_cluster import LaunchCluster, write_cluster_config
from tests.support.logs import has_event


def answers(cluster: LocalCluster, node: NodeId) -> bool:
    with RpcClient() as client:
        outcome = client.call(cluster.address_of(node), "ping", b"", 1000)
    return outcome.failure != UNREACHABLE


def nothing_answers(cluster: LocalCluster) -> bool:
    return not any(
        answers(cluster, node) for node in cluster.config.cluster.cluster.node_ids
    )


# ================= acceptance criterion =================
def test_five_nodes_and_two_devices_start_and_are_always_stopped(
    local_cluster: LaunchCluster,
) -> None:
    """The plan's "done when" for task 1B.7."""
    cluster = local_cluster()
    assert len(cluster.nodes) == 5 and list(cluster.devices) == ["alice", "bob"]
    assert all(answers(cluster, node) for node in cluster.nodes)
    for name in cluster.devices:  # each device answers on its control port
        with TcpRemoteClient(cluster.control_of(name)) as remote:
            assert not remote.logged_in()

    cluster.stop()
    cluster.stop()  # twice is fine
    processes = [*cluster.nodes.values(), *cluster.devices.values()]
    assert [p.popen.returncode for p in processes] == [EXIT_OK] * 7  # clean stops
    assert nothing_answers(cluster)
    assert not list(cluster.config.cluster.devices_dir().glob("*.control"))


def test_if_one_process_cannot_start_the_others_are_stopped(tmp_path: Path) -> None:
    config = load_launch_config(write_cluster_config(tmp_path, nodes=3))
    taken = config.cluster.cluster.address_of(NodeId("node-3"))
    with (
        socket.create_server((taken.host, taken.port)),  # node-3 cannot listen
        pytest.raises(LaunchError, match="node-3 exited with code 1") as error,
    ):
        launch(config)
    assert "cannot start" in str(error.value)  # what node-3 said on stderr
    assert nothing_answers(LocalCluster(config))  # node-1 and node-2 were stopped


def test_a_process_that_does_not_stop_is_killed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="p08")
    stubborn = (
        "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "print('READY stubborn', flush=True); time.sleep(60)"
    )
    process = ManagedProcess("stubborn", [sys.executable, "-c", stubborn])
    assert process.wait_ready(time.monotonic() + WAIT_S) == "READY stubborn"
    stop_processes([process], timeout_s=0.5)
    assert process.popen.returncode == -signal.SIGKILL
    assert has_event(caplog, "launcher.killed", process="stubborn")


def test_a_process_that_never_says_ready_is_an_error() -> None:
    process = ManagedProcess(
        "silent", [sys.executable, "-c", "import time; time.sleep(60)"]
    )
    try:
        with pytest.raises(LaunchError, match="silent did not say READY in time"):
            process.wait_ready(time.monotonic() + 0.3)
    finally:
        stop_processes([process], timeout_s=WAIT_S)


def test_a_process_that_ends_on_its_own_is_logged(
    local_cluster: LaunchCluster, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="p08")
    cluster = local_cluster(nodes=1, devices=())
    cluster.nodes[NodeId("node-1")].popen.kill()  # nobody asked it to stop
    wait_until(
        lambda: has_event(caplog, "launcher.process_exited", process="node-1"),
        "the warning",
    )


# ================= the list of devices =================
def test_devices_come_from_the_file_and_the_command_line(tmp_path: Path) -> None:
    path = write_cluster_config(tmp_path, nodes=1, devices=["alice"])
    config = load_launch_config(path, ["bob"])
    assert config.devices == (DeviceSpec("alice", fast_kdf=True), DeviceSpec("bob"))
    assert config.path.is_absolute()
    assert load_launch_config(ROOT / "config" / "cluster.json").devices == ()


@pytest.mark.parametrize(
    ("clients", "extra", "message"),
    [
        ("alice", [], "must be a list"),
        (["alice"], [], "each client"),
        ([{"id": "Alice"}], [], "not a valid device name"),
        ([{"id": "alice", "options": {"tick_interval_ms": 5}}], [], "only option"),
        ([{"id": "alice", "options": {"kdf": "slow"}}], [], "kdf must be"),
        ([{"id": "alice"}], ["alice"], "listed twice: alice"),
        ([], ["Not Valid"], "not a valid device name"),
    ],
)
def test_a_bad_list_of_devices_says_what_is_wrong(
    tmp_path: Path, clients: Any, extra: list[str], message: str
) -> None:
    path = write_cluster_config(tmp_path, nodes=1)
    raw = json.loads(path.read_text(encoding="utf-8"))
    raw["clients"] = clients
    path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(ConfigError, match=message):
        load_launch_config(path, extra)


# ================= run, in this process =================
def test_run_starts_everything_and_stops_it_when_told(tmp_path: Path) -> None:
    path = write_cluster_config(tmp_path, nodes=2)
    stop, out, codes = threading.Event(), io.StringIO(), []
    argv = ["--config", str(path), "--device", "alice", "--fast-kdf"]
    thread = threading.Thread(target=lambda: codes.append(run(argv, stop, out)))
    thread.start()
    wait_until(lambda: "READY nodes=" in out.getvalue(), "READY")

    lines = out.getvalue().splitlines()
    assert [line.split()[1] for line in lines[:3]] == ["node-1", "node-2", "alice"]
    assert lines[3] == "READY nodes=2 devices=1"

    stop.set()
    thread.join(timeout=WAIT_S * 3)
    assert codes == [EXIT_OK]
    assert out.getvalue().endswith("STOPPING\nSTOPPED\n")
    assert nothing_answers(LocalCluster(load_launch_config(path)))


def test_run_says_what_is_wrong(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(["--config", str(tmp_path / "no.json")], threading.Event()) == EXIT_USAGE
    path = write_cluster_config(tmp_path, nodes=1)
    taken = load_launch_config(path).cluster.cluster.address_of(NodeId("node-1"))
    with socket.create_server((taken.host, taken.port)):
        assert run(["--config", str(path)], threading.Event()) == EXIT_CANNOT_START
    err = capsys.readouterr().err
    assert "cannot read" in err and "node-1 exited with code 1" in err


# ================= the real program =================
def test_the_launcher_program_stops_every_process_on_sigterm(tmp_path: Path) -> None:
    path = write_cluster_config(tmp_path, nodes=2, devices=["alice"])
    launcher = subprocess.Popen(  # noqa: S603 - our own program
        [sys.executable, "-m", "source.composition.launcher", "--config", str(path)],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    config = load_launch_config(path)
    lines: list[str] = []
    ready = threading.Event()

    def read() -> None:  # a thread: its output is read as it comes
        assert launcher.stdout is not None
        for line in launcher.stdout:
            lines.append(line.strip())
            if line.startswith("READY nodes="):
                ready.set()

    reader = threading.Thread(target=read, daemon=True)
    reader.start()
    try:
        assert ready.wait(WAIT_S * 3), "the launcher did not say READY in time"
        assert lines[-1] == "READY nodes=2 devices=1"

        launcher.send_signal(signal.SIGTERM)
        assert launcher.wait(timeout=WAIT_S * 3) == EXIT_OK
        assert nothing_answers(LocalCluster(config))
        assert not list(config.cluster.devices_dir().glob("*.control"))
    finally:
        if launcher.poll() is None:
            launcher.kill()
            launcher.wait(timeout=WAIT_S)
        reader.join(timeout=WAIT_S)
        for stream in (launcher.stdout, launcher.stderr):
            if stream is not None:
                stream.close()
