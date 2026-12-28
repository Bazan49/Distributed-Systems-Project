"""``python -m source.composition.cli``: the interface of a device that runs apart."""

from __future__ import annotations

import io
import select
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from source.adapters.system.net.node_server import NodeServer
from source.adapters.system.net.rpc import RpcServer
from source.adapters.system.net.tcp_remote_client import TcpRemoteClient
from source.composition import cli
from source.composition.cli import EXIT_NOT_RUNNING, EXIT_OK, connect, parse_args, run
from source.composition.cluster_config import (
    DEFAULT_CONFIG,
    ClusterConfig,
    load_cluster_config,
)
from source.composition.control_file import read_control_file, write_control_file
from source.domain.endpoint import Endpoint
from tests.adapters.cli.support import ScriptedConsole
from tests.composition.conftest import PASSWORD, Devices, wait_until
from tests.composition.test_node_main import ROOT, free_port


@pytest.fixture
def no_log_file(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """``run`` configures the process's log; here, only record how."""
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(cli, "configure_logging", lambda **kwargs: calls.append(kwargs))
    return calls


# ============================ the command line ============================
def test_the_device_is_found_in_the_configurations_data_folder(
    config_file: Path, config: ClusterConfig
) -> None:
    options = parse_args(["--device", "alice", "--config", str(config_file)])
    assert options.device == "alice"
    assert options.control_file == config.devices_dir() / "alice.control"
    assert options.log_dir == config.log_dir


def test_the_default_configuration_is_the_repositorys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(ROOT)
    options = parse_args(["--device", "alice"])
    devices_dir = load_cluster_config(ROOT / DEFAULT_CONFIG).devices_dir()
    assert options.control_file == devices_dir / "alice.control"


@pytest.mark.parametrize(
    "argv",
    [
        [],  # --device is required
        ["--device", "Alice"],  # not a device name
        ["--device", "alice", "--config", "no/such/file.json"],
        ["--device", "alice", "--fast-kdf"],  # the device chooses, not the interface
    ],
)
def test_a_wrong_command_line_says_what_is_wrong(
    argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exit_info:
        parse_args(argv)
    assert exit_info.value.code == 2
    assert "error" in capsys.readouterr().err


# ============================ reaching the device ============================
def test_without_a_device_it_says_how_to_start_one(
    config_file: Path,
    no_log_file: list[dict[str, Any]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    console = ScriptedConsole()
    code = run(["--device", "alice", "--config", str(config_file)], console)
    assert code == EXIT_NOT_RUNNING
    err = capsys.readouterr().err
    assert '"alice" is not running' in err
    assert "device_main --device alice" in err
    assert console.prompts == []  # the interface never opened
    assert [call["process"] for call in no_log_file] == ["cli-alice"]


def test_a_file_left_by_a_device_that_died_is_not_a_device(
    config_file: Path, config: ClusterConfig
) -> None:
    options = parse_args(["--device", "alice", "--config", str(config_file)])
    write_control_file(options.control_file, Endpoint("127.0.0.1", free_port()))
    assert connect(options, io.StringIO()) is None
    with RpcServer("127.0.0.1", 0, {}) as other:  # answers, but is not a device
        write_control_file(
            options.control_file, Endpoint("127.0.0.1", other.address[1])
        )
        assert connect(options, io.StringIO()) is None


# ============================ the interface over TCP ============================
def test_the_interface_works_against_a_running_device(
    config_file: Path, devices: Devices, no_log_file: list[dict[str, Any]]
) -> None:
    alice, bob = devices("alice"), devices("bob")
    bob.host.register("Bob", PASSWORD)

    def bob_accepts() -> str:
        alice_id = alice.host.profile().user_id
        wait_until(
            lambda: bool(bob.host.tick() and bob.host.pending_requests()), "request"
        )
        bob.host.accept(alice_id)
        return "1"  # conversations

    console = ScriptedConsole(
        "Alice",
        PASSWORD,
        PASSWORD,
        "2",  # add a contact
        bob.host.profile().link,
        bob_accepts,
        "1",  # Bob
        "hola, Bob",
        None,  # Esc
        "0",  # exit
    )
    code = run(["--device", "alice", "--config", str(config_file)], console)

    assert code == EXIT_OK
    assert "Account created. Hi, Alice!" in console.output
    # directly, over TCP
    assert any(line.endswith("You  hola, Bob  ✓✓") for line in console.lines)
    assert bob.host.history(alice.host.profile().user_id)[-1].body == "hola, Bob"
    assert alice.host.logged_in()  # closing the interface leaves the device on


def test_the_interface_closes_when_the_device_stops(
    config_file: Path, devices: Devices, no_log_file: list[dict[str, Any]]
) -> None:
    alice = devices("alice")

    def the_device_stops() -> str:
        alice.close()
        return "Alice"

    console = ScriptedConsole(the_device_stops, PASSWORD, PASSWORD)
    code = run(["--device", "alice", "--config", str(config_file)], console)
    assert code == EXIT_OK
    assert "stopped responding" in console.output
    assert console.lines[-1] == "Goodbye."


# ============================ the real processes ============================
@pytest.fixture
def device_process(
    config_file: Path, config: ClusterConfig, nodes: list[NodeServer]
) -> Iterator[subprocess.Popen[str]]:
    """``device_main --device alice`` in its own process, once it says READY."""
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
    assert process.stdout is not None
    ready, _, _ = select.select([process.stdout], [], [], 15)
    assert ready, "the device did not say READY in time"
    assert process.stdout.readline().startswith("READY alice")
    yield process
    process.terminate()
    process.wait(timeout=10)
    for stream in (process.stdout, process.stderr):
        if stream is not None:
            stream.close()


def test_the_cli_process_reaches_a_device_process(
    config_file: Path, config: ClusterConfig, device_process: subprocess.Popen[str]
) -> None:
    """The plan's "done when" for task 1A.6: two programs, two processes."""
    endpoint = read_control_file(config.devices_dir() / "alice.control")
    assert endpoint is not None
    with TcpRemoteClient(endpoint) as remote:  # an account, logged in
        remote.register("Alice", PASSWORD)

    finished = subprocess.run(  # noqa: S603 - our own program
        [
            sys.executable,
            "-m",
            "source.composition.cli",
            "--device",
            "alice",
            "--config",
            str(config_file),
        ],
        cwd=ROOT,
        input="0\n",  # the device is logged in: straight to the menu, and exit
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
        start_new_session=True,  # no terminal: the interface reads its input
    )
    assert finished.returncode == EXIT_OK, finished.stderr
    assert "Alice" in finished.stdout
    assert finished.stdout.rstrip().endswith("Goodbye.")
    assert (config.log_dir or Path()).joinpath("cli-alice.jsonl").exists()
