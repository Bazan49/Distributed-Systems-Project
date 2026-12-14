"""A cluster of real processes for the tests: what ``launcher.py`` starts.

The ``local_cluster`` fixture (``tests/conftest.py``) uses these helpers: a
configuration on free ports inside the test's folder, started with the
launcher and always stopped when the test ends, even if it fails.
"""

from __future__ import annotations

import json
import socket
from collections.abc import Callable, Sequence
from pathlib import Path

from source.composition.launcher import LocalCluster

DEFAULT_DEVICES = ("alice", "bob")

LaunchCluster = Callable[..., LocalCluster]
"""``launch_cluster(nodes=5, devices=("alice", "bob"))``: a running cluster."""


def free_ports(count: int) -> list[int]:
    """Ports where nobody listens (they were free a moment ago)."""
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def write_cluster_config(
    folder: Path, nodes: int = 5, devices: Sequence[str] = ()
) -> Path:
    """``folder/cluster.json``: ``nodes`` nodes on free ports, devices with a fast KDF.

    Data and logs stay inside ``folder``.
    """
    folder.mkdir(parents=True, exist_ok=True)
    ports = free_ports(nodes)
    raw = {
        "version": 1,
        "nodes": [
            {"id": f"node-{i}", "address": f"127.0.0.1:{port}"}
            for i, port in enumerate(ports, start=1)
        ],
        "seeds": [f"node-{i}" for i in range(1, min(nodes, 3) + 1)],
        "data_dir": "data",
        "log_dir": "logs",
        "clients": [{"id": name, "options": {"kdf": "fast"}} for name in devices],
    }
    path = folder / "cluster.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    return path
