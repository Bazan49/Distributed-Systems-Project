"""Running nodes and devices for the tests of the programs that start them."""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from source.adapters.system.net.node_server import NodeServer
from source.composition.client import KdfStrength
from source.composition.cluster_config import ClusterConfig, load_cluster_config
from source.composition.device_main import Device, start_device
from source.composition.node_main import start_node
from tests.composition.test_node_main import free_port, raw_config

PASSWORD = "a long enough password"
WAIT_S = 10.0

Devices = Callable[[str], Device]
"""Starts the device of that name against the running nodes."""


def wait_until(condition: Callable[[], bool], what: str) -> None:
    deadline = time.monotonic() + WAIT_S
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.05)


@pytest.fixture
def config_file(tmp_path: Path) -> Path:
    """Three nodes on free ports; data and logs inside the test's folder."""
    path = tmp_path / "cluster.json"
    raw = raw_config([free_port() for _ in range(3)], data_dir="data", log_dir="logs")
    path.write_text(json.dumps(raw), encoding="utf-8")
    return path


@pytest.fixture
def config(config_file: Path) -> ClusterConfig:
    return load_cluster_config(config_file)


@pytest.fixture
def nodes(config: ClusterConfig) -> Iterator[list[NodeServer]]:
    """Every node of the configuration, running in this process."""
    servers = [start_node(config, node) for node in config.cluster.node_ids]
    yield servers
    for server in servers:
        server.close()


@pytest.fixture
def devices(config: ClusterConfig, nodes: list[NodeServer]) -> Iterator[Devices]:
    started: list[Device] = []

    def start(name: str) -> Device:
        device = start_device(config, name, kdf=KdfStrength.FAST, tick_interval_ms=None)
        started.append(device)
        return device

    yield start
    for device in started:
        device.close()
