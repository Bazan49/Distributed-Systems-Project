"""Starting a service node: its configuration, ``run`` and the real process."""

from __future__ import annotations

import io
import json
import select
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from source.adapters.system.net.rpc import RpcClient
from source.adapters.system.service_node import MAILBOX_DB
from source.composition import node_main
from source.composition.cluster_config import (
    ConfigError,
    load_cluster_config,
    parse_cluster_config,
)
from source.composition.node_main import (
    EXIT_CANNOT_START,
    EXIT_OK,
    EXIT_USAGE,
    run,
    start_node,
)
from source.domain.endpoint import Endpoint
from source.domain.node_id import NodeId
from source.domain.node_replies import DEPOSIT, LIST_NODES, PING, reply_from_result
from source.domain.records import PutOutcome
from tests.contracts.mailbox_store_contract import make_envelope
from tools import logview

ROOT = Path(__file__).resolve().parents[2]


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port


def raw_config(ports: list[int], **extra: Any) -> dict[str, Any]:
    raw: dict[str, Any] = {
        "version": 1,
        "nodes": [
            {"id": f"node-{i}", "address": f"127.0.0.1:{port}"}
            for i, port in enumerate(ports, start=1)
        ],
        "seeds": ["node-1"],
    }
    raw.update(extra)
    return raw


@pytest.fixture
def config_file(tmp_path: Path) -> Path:
    path = tmp_path / "cluster.json"
    raw = raw_config([free_port(), free_port()], data_dir="data", log_dir="logs")
    path.write_text(json.dumps(raw), encoding="utf-8")
    return path


# ============================ the configuration ============================
def test_the_repositorys_configuration_is_valid() -> None:
    config = load_cluster_config(ROOT / "config" / "cluster.json")
    assert len(config.cluster.node_ids) == 5
    assert config.node_dir().is_absolute()


def test_folders_are_relative_to_the_file(tmp_path: Path) -> None:
    config = parse_cluster_config(
        raw_config([7101], data_dir="d", log_dir="l", clients=[]), tmp_path
    )
    assert config.data_dir == tmp_path / "d"
    assert config.log_dir == tmp_path / "l"
    assert config.node_dir() == tmp_path / "d" / "nodes"


def test_defaults_and_absolute_folders(tmp_path: Path) -> None:
    config = parse_cluster_config(raw_config([7101]), tmp_path)
    assert config.data_dir == tmp_path / "data"
    assert config.log_dir is None
    absolute = parse_cluster_config(raw_config([7101], data_dir="/srv/p08"), tmp_path)
    assert absolute.data_dir == Path("/srv/p08")


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        ([], "JSON object"),
        ({"version": 1, "nodes": []}, "missing keys: seeds"),
        (raw_config([7101], version=0), "version"),
        (raw_config([7101], nodes=["node-1"]), "exactly"),  # ids without address
        (raw_config([7101], data_dir=""), "data_dir"),
        (raw_config([7101], log_dir=3), "log_dir"),
    ],
)
def test_a_bad_configuration_says_what_is_wrong(
    tmp_path: Path, raw: Any, message: str
) -> None:
    with pytest.raises(ConfigError, match=message):
        parse_cluster_config(raw, tmp_path)


def test_a_file_that_cannot_be_read_or_parsed(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="cannot read"):
        load_cluster_config(tmp_path / "missing.json")
    broken = tmp_path / "broken.json"
    broken.write_text("{", encoding="utf-8")
    with pytest.raises(ConfigError, match="not valid JSON"):
        load_cluster_config(broken)


# ============================ start_node ============================
def test_a_node_outside_the_list_does_not_start(config_file: Path) -> None:
    with pytest.raises(ConfigError, match="node-9"):
        start_node(load_cluster_config(config_file), NodeId("node-9"))


def test_a_port_in_use_is_an_error_and_leaves_nothing_open(config_file: Path) -> None:
    config = load_cluster_config(config_file)
    first = start_node(config, NodeId("node-1"))
    with first, pytest.raises(OSError):
        start_node(config, NodeId("node-1"))


# ============================ run, in this process ============================
@pytest.fixture
def no_log_file(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """``run`` configures the process's log; here, only record how."""
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        node_main, "configure_logging", lambda **kwargs: calls.append(kwargs)
    )
    return calls


def ask(port: int, codec: Any, args: bytes = b"", node: str = "node-1") -> Any:
    with RpcClient() as client:
        outcome = client.call(Endpoint("127.0.0.1", port), codec.method, args, 2000)
    assert outcome.result is not None, outcome
    return reply_from_result(outcome.result, NodeId(node), codec)


def test_run_serves_until_it_is_told_to_stop(
    config_file: Path, no_log_file: list[dict[str, Any]]
) -> None:
    config = load_cluster_config(config_file)
    port = config.cluster.address_of(NodeId("node-2")).port
    stop, out, codes = threading.Event(), io.StringIO(), []
    thread = threading.Thread(
        target=lambda: codes.append(
            run(["--node", "node-2", "--config", str(config_file)], stop, out)
        )
    )
    thread.start()
    deadline = time.monotonic() + 5
    while "READY" not in out.getvalue() and time.monotonic() < deadline:
        time.sleep(0.01)

    assert out.getvalue() == f"READY node-2 127.0.0.1:{port}\n"
    assert ask(port, PING, node="node-2").ok
    assert ask(port, LIST_NODES, node="node-2").value == config.cluster
    assert (config.node_dir() / "node-2" / MAILBOX_DB).exists()  # its own folder
    assert no_log_file == [
        {"process": "node-2", "log_dir": config.log_dir, "node": "node-2"}
    ]

    stop.set()
    thread.join(timeout=5)
    assert codes == [EXIT_OK]


@pytest.mark.parametrize(
    "argv",
    [
        ["--node", "node-9"],  # not in the list
        ["--node", "Not A Node"],  # not a node id
    ],
)
def test_run_refuses_a_bad_node(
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
    code = run(
        ["--node", "node-1", "--config", str(tmp_path / "no.json")], threading.Event()
    )
    assert code == EXIT_USAGE
    assert "cannot read" in capsys.readouterr().err


def test_run_reports_a_node_that_cannot_start(
    config_file: Path,
    no_log_file: list[dict[str, Any]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = load_cluster_config(config_file)
    with start_node(config, NodeId("node-1")):  # the port is taken
        code = run(
            ["--node", "node-1", "--config", str(config_file)], threading.Event()
        )
    assert code == EXIT_CANNOT_START
    assert "cannot start" in capsys.readouterr().err


# ============================ the real process ============================
class NodeProcess:
    """``python -m source.composition.node_main`` in its own process."""

    def __init__(self, config_file: Path, node: str) -> None:
        self.process = subprocess.Popen(  # noqa: S603 - our own program
            [
                sys.executable,
                "-m",
                "source.composition.node_main",
                "--node",
                node,
                "--config",
                str(config_file),
            ],
            cwd=ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def ready_line(self, timeout_s: float = 15) -> str:
        assert self.process.stdout is not None
        ready, _, _ = select.select([self.process.stdout], [], [], timeout_s)
        assert ready, "the node did not say READY in time"
        return self.process.stdout.readline().strip()

    def stop(self) -> int:
        self.process.send_signal(signal.SIGTERM)
        code = self.process.wait(timeout=10)
        for stream in (self.process.stdout, self.process.stderr):
            if stream is not None:
                stream.close()
        return code


@pytest.fixture
def started(config_file: Path) -> Iterator[NodeProcess]:
    node = NodeProcess(config_file, "node-1")
    yield node
    if node.process.poll() is None:
        node.process.kill()
        node.stop()


def test_a_node_process_answers_ping_and_list_nodes_and_stops_cleanly(
    config_file: Path, started: NodeProcess
) -> None:
    """The plan's "done when" for task 1B.4."""
    config = load_cluster_config(config_file)
    port = config.cluster.address_of(NodeId("node-1")).port
    assert started.ready_line() == f"READY node-1 127.0.0.1:{port}"
    assert ask(port, PING).ok
    assert ask(port, LIST_NODES).value == config.cluster
    assert started.stop() == EXIT_OK
    log = (config.log_dir or Path()) / "node-1.jsonl"
    events = [json.loads(line)["event"] for line in log.read_text().splitlines()]
    assert "node.listening" in events and "node.stopped" in events


def test_a_node_started_again_keeps_its_data(config_file: Path) -> None:
    config = load_cluster_config(config_file)
    port = config.cluster.address_of(NodeId("node-1")).port
    envelope = make_envelope()

    first = NodeProcess(config_file, "node-1")
    first.ready_line()
    assert ask(port, DEPOSIT, envelope.to_bytes()).value is PutOutcome.STORED
    assert first.stop() == EXIT_OK

    second = NodeProcess(config_file, "node-1")
    second.ready_line()
    assert ask(port, DEPOSIT, envelope.to_bytes()).value is PutOutcome.ALREADY_PRESENT
    assert second.stop() == EXIT_OK


def test_logview_tells_two_boots_of_the_same_node_apart(
    config_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A restart shows in logview."""
    for _ in range(2):
        node = NodeProcess(config_file, "node-1")
        node.ready_line()
        assert node.stop() == EXIT_OK
    log = (load_cluster_config(config_file).log_dir or Path()) / "node-1.jsonl"

    assert logview.main([str(log), "--event", "node.listening"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert [line.split()[2] for line in lines] == ["node-1#1", "node-1#2"]

    assert logview.main([str(log), "--who", "node-1#2"]) == 0
    second = capsys.readouterr().out.splitlines()
    assert second and all(line.split()[2] == "node-1#2" for line in second)
    assert any("node.stopped" in line for line in second)
