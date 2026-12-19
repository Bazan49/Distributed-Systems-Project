"""Starting a device: its control file, ``start_device``, ``run`` and two devices over TCP."""

from __future__ import annotations

import io
import json
import select
import signal
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

import pytest

from source.adapters.system.net.fault_hooks import (
    Action,
    FaultRule,
    destinations,
    faults_file,
    write_rules,
)
from source.adapters.system.net.node_server import NodeServer
from source.adapters.system.net.rpc import RpcServer
from source.adapters.system.net.tcp_gateway import DiscoveryError, TcpNodeGateway
from source.adapters.system.net.tcp_remote_client import TcpRemoteClient
from source.composition import device_main
from source.composition.client import KdfStrength
from source.composition.cluster_config import ClusterConfig
from source.composition.control_file import (
    control_file,
    read_control_file,
    remove_control_file,
    write_control_file,
)
from source.composition.device_main import (
    EXIT_CANNOT_START,
    EXIT_OK,
    EXIT_USAGE,
    AlreadyRunningError,
    run,
    start_device,
)
from source.domain.endpoint import Endpoint
from source.domain.identifiers import UserId
from source.domain.outgoing_status import OutgoingStatus
from tests.composition.conftest import PASSWORD, WAIT_S, Devices, wait_until
from tests.composition.test_node_main import ROOT, free_port


# ============================ the control file ============================
def test_the_control_file_holds_the_endpoint(tmp_path: Path) -> None:
    path = control_file(tmp_path / "devices", "alice")
    assert path == tmp_path / "devices" / "alice.control"
    assert read_control_file(path) is None  # nothing written yet

    write_control_file(path, Endpoint("127.0.0.1", 41873))  # creates the folder
    assert path.read_text(encoding="utf-8") == "127.0.0.1:41873\n"
    assert read_control_file(path) == Endpoint("127.0.0.1", 41873)
    assert not path.with_name("alice.control.tmp").exists()


def test_a_control_file_that_is_not_an_endpoint_reads_as_none(tmp_path: Path) -> None:
    path = tmp_path / "alice.control"
    path.write_text("not an endpoint\n", encoding="utf-8")
    assert read_control_file(path) is None


def test_only_the_device_that_wrote_the_file_removes_it(tmp_path: Path) -> None:
    path = tmp_path / "alice.control"
    write_control_file(path, Endpoint("127.0.0.1", 2000))
    remove_control_file(path, Endpoint("127.0.0.1", 1000))  # an older device
    assert read_control_file(path) == Endpoint("127.0.0.1", 2000)
    remove_control_file(path, Endpoint("127.0.0.1", 2000))
    assert not path.exists()
    remove_control_file(path, Endpoint("127.0.0.1", 2000))  # nothing left: no error


# ============================ start_device ============================
def test_a_device_finds_the_nodes_and_publishes_its_presence(
    config: ClusterConfig, devices: Devices
) -> None:
    alice = devices("alice")
    assert alice.cluster == config.cluster  # from list_nodes, not from the file
    assert read_control_file(control_file(config.devices_dir(), "alice")) == (
        alice.control
    )
    assert (config.devices_dir() / "alice.db").exists()

    profile = alice.host.register("Alice", PASSWORD)  # logs in: publishes
    gateway = TcpNodeGateway(config.cluster)
    try:
        replies = gateway.resolve_record(
            config.cluster.node_ids, profile.user_id, 2, 2000
        )
    finally:
        gateway.close()
    records = [reply.value for reply in replies if reply.ok and reply.value]
    assert records, "no node has the presence"
    endpoint = records[0].endpoint
    assert endpoint is not None and endpoint.host == "127.0.0.1"


def test_an_interface_reaches_the_device_through_its_control_file(
    config: ClusterConfig, devices: Devices
) -> None:
    alice = devices("alice")
    endpoint = read_control_file(control_file(config.devices_dir(), "alice"))
    assert endpoint is not None
    with TcpRemoteClient(endpoint) as remote:
        profile = remote.register("Alice", PASSWORD)
        assert remote.profile() == profile == alice.host.profile()


def test_two_devices_write_to_each_other_directly(devices: Devices) -> None:
    alice, bob = devices("alice"), devices("bob")
    alice.host.register("Alice", PASSWORD)
    bob.host.register("Bob", PASSWORD)
    alice_id, bob_id = alice.host.profile().user_id, bob.host.profile().user_id

    alice.host.add_contact(bob.host.profile().link)
    wait_until(lambda: bool(bob.host.tick() and bob.host.pending_requests()), "request")
    bob.host.accept(alice_id)
    wait_until(lambda: bool(alice.host.tick() and alice.host.contacts()), "acceptance")

    alice.host.send(bob_id, "hello over TCP")

    def delivered() -> bool:
        sent = alice.host.history(bob_id)[-1]
        return sent.status is OutgoingStatus.DELIVERED

    wait_until(delivered, "the delivery")
    assert bob.host.history(alice_id)[-1].body == "hello over TCP"


def test_stopping_removes_the_control_file_and_is_idempotent(
    config: ClusterConfig, devices: Devices
) -> None:
    alice = devices("alice")
    path = control_file(config.devices_dir(), "alice")
    alice.close()
    assert not path.exists()
    alice.close()


def test_a_device_that_is_running_does_not_start_twice(
    config: ClusterConfig, devices: Devices
) -> None:
    devices("alice")
    with pytest.raises(AlreadyRunningError):
        start_device(config, "alice", kdf=KdfStrength.FAST)


def test_a_file_left_by_a_device_that_died_is_written_over(
    config: ClusterConfig, devices: Devices
) -> None:
    path = control_file(config.devices_dir(), "alice")
    write_control_file(path, Endpoint("127.0.0.1", free_port()))  # nobody there
    alice = devices("alice")
    assert read_control_file(path) == alice.control


def test_a_file_where_something_else_answers_is_a_dead_device(
    config: ClusterConfig, devices: Devices
) -> None:
    path = control_file(config.devices_dir(), "alice")
    with RpcServer("127.0.0.1", 0, {}) as other:  # answers, but is not a device
        write_control_file(path, Endpoint("127.0.0.1", other.address[1]))
        alice = devices("alice")
    assert read_control_file(path) == alice.control


def test_a_bad_name_or_hosts_start_nothing(config: ClusterConfig) -> None:
    with pytest.raises(ValueError, match="device name"):
        start_device(config, "Not A Name")
    with pytest.raises(ValueError, match="advertise"):
        start_device(config, "alice", bind="0.0.0.0")  # noqa: S104 - only validated
    assert not config.devices_dir().exists()


def test_without_any_seed_the_device_does_not_start_and_leaves_nothing(
    config: ClusterConfig,
) -> None:
    with pytest.raises(DiscoveryError):
        start_device(config, "alice", kdf=KdfStrength.FAST)  # no node is running
    assert not control_file(config.devices_dir(), "alice").exists()


def block_every_node(config: ClusterConfig, device: str) -> None:
    """Rules for ``device`` that block every node of the configuration."""
    addresses = [config.cluster.address_of(n) for n in config.cluster.node_ids]
    write_rules(
        faults_file(config.devices_dir(), device),
        [FaultRule(destinations(addresses), Action.BLOCK)],
    )


def test_with_fault_injection_the_device_obeys_its_rules(
    config: ClusterConfig, nodes: list[NodeServer]
) -> None:
    """The rules reach every call of the device, the seeds first."""
    block_every_node(config, "alice")
    with pytest.raises(DiscoveryError):
        start_device(config, "alice", kdf=KdfStrength.FAST, fault_injection=True)
    assert not control_file(config.devices_dir(), "alice").exists()


def test_without_fault_injection_the_rules_are_never_read(
    config: ClusterConfig, nodes: list[NodeServer]
) -> None:
    """Only a device started with the option obeys them."""
    block_every_node(config, "alice")
    device = start_device(config, "alice", kdf=KdfStrength.FAST, tick_interval_ms=None)
    with device:
        assert device.control is not None


def test_rules_changed_while_the_device_runs_apply_at_once(
    config: ClusterConfig, nodes: list[NodeServer]
) -> None:
    """Seen from outside: what the device publishes at login reaches no node."""
    device = start_device(
        config,
        "alice",
        kdf=KdfStrength.FAST,
        tick_interval_ms=None,
        fault_injection=True,
    )
    outside = TcpNodeGateway(config.cluster)

    def published(user: UserId) -> bool:
        replies = outside.resolve_record(config.cluster.node_ids, user, 1, 2000)
        return any(reply.ok and reply.value for reply in replies)

    try:
        with device:
            block_every_node(config, "alice")
            user = device.host.register("Alice", PASSWORD).user_id  # logs in
            assert not published(user)  # blocked: its presence reached no node

            faults_file(config.devices_dir(), "alice").unlink()
            device.host.logout()
            device.host.login(PASSWORD)  # announces its presence again
            assert published(user)
    finally:
        outside.close()


# ============================ run, in this process ============================
@pytest.fixture
def no_log_file(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """``run`` configures the process's log; here, only record how."""
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        device_main, "configure_logging", lambda **kwargs: calls.append(kwargs)
    )
    return calls


def test_run_serves_until_it_is_told_to_stop(
    config_file: Path,
    config: ClusterConfig,
    nodes: list[NodeServer],
    no_log_file: list[dict[str, Any]],
) -> None:
    stop, out, codes = threading.Event(), io.StringIO(), []
    argv = ["--device", "alice", "--config", str(config_file), "--fast-kdf"]
    thread = threading.Thread(target=lambda: codes.append(run(argv, stop, out)))
    thread.start()
    wait_until(lambda: "READY" in out.getvalue(), "READY")

    path = control_file(config.devices_dir(), "alice")
    assert out.getvalue() == f"READY alice control={read_control_file(path)}\n"
    assert no_log_file == [
        {"process": "device-alice", "log_dir": config.log_dir, "device": "alice"}
    ]

    stop.set()
    thread.join(timeout=WAIT_S)
    assert codes == [EXIT_OK]
    assert not path.exists()


@pytest.mark.parametrize(
    "argv",
    [
        ["--device", "Not A Name"],
        ["--device", "alice", "--bind", "0.0.0.0"],  # noqa: S104 - nothing to advertise
    ],
)
def test_run_refuses_bad_arguments(
    config_file: Path,
    no_log_file: list[dict[str, Any]],
    argv: list[str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = run([*argv, "--config", str(config_file)], threading.Event())
    assert code == EXIT_USAGE
    assert "error:" in capsys.readouterr().err
    assert no_log_file == []  # it stops before touching anything


def test_run_refuses_a_missing_configuration(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["--device", "alice", "--config", str(tmp_path / "no.json")]
    assert run(argv, threading.Event()) == EXIT_USAGE
    assert "cannot read" in capsys.readouterr().err


def test_run_reports_a_device_that_cannot_start(
    config_file: Path,
    no_log_file: list[dict[str, Any]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    argv = ["--device", "alice", "--config", str(config_file), "--fast-kdf"]
    assert run(argv, threading.Event()) == EXIT_CANNOT_START  # no node is running
    assert "cannot start" in capsys.readouterr().err


def test_run_passes_the_fault_injection_option_on(
    config_file: Path,
    config: ClusterConfig,
    nodes: list[NodeServer],
    no_log_file: list[dict[str, Any]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    block_every_node(config, "alice")
    argv = ["--device", "alice", "--config", str(config_file), "--fast-kdf"]
    assert run([*argv, "--fault-injection"], threading.Event()) == EXIT_CANNOT_START
    assert "cannot start" in capsys.readouterr().err  # no seed: all blocked


# ============================ the real process ============================
def test_a_device_process_says_ready_and_stops_cleanly(
    config_file: Path, config: ClusterConfig, nodes: list[NodeServer]
) -> None:
    """The plan's "done when" for task 1A.5, with the real program and signal."""
    process = subprocess.Popen(  # noqa: S603 - our own program
        [
            sys.executable,
            "-m",
            "source.composition.device_main",
            "--device",
            "alice",
            "--config",
            str(config_file),
            "--fast-kdf",
        ],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout is not None
        ready, _, _ = select.select([process.stdout], [], [], 15)
        assert ready, "the device did not say READY in time"
        line = process.stdout.readline().strip()
        path = control_file(config.devices_dir(), "alice")
        endpoint = read_control_file(path)
        assert line == f"READY alice control={endpoint}"

        assert endpoint is not None
        with TcpRemoteClient(endpoint) as remote:  # what the CLI will do
            remote.register("Alice", PASSWORD)
            assert remote.logged_in()

        process.send_signal(signal.SIGTERM)
        assert process.wait(timeout=WAIT_S) == EXIT_OK
        assert not path.exists()
        log = (config.log_dir or Path()) / "device-alice.jsonl"
        events = [json.loads(row)["event"] for row in log.read_text().splitlines()]
        assert "device.started" in events and "device.stopped" in events
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=WAIT_S)
        for stream in (process.stdout, process.stderr):
            if stream is not None:
                stream.close()
