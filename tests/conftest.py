"""Fixtures shared by the whole test suite."""

from __future__ import annotations

import logging
from collections.abc import Iterator, Sequence
from pathlib import Path

import pytest

from source.application import observability
from source.composition.launcher import LocalCluster, launch, load_launch_config
from tests.support.local_cluster import (
    DEFAULT_DEVICES,
    LaunchCluster,
    write_cluster_config,
)


@pytest.fixture(autouse=True)
def _isolated_logging() -> Iterator[None]:
    """Undo any global logging change a test makes (handlers, level, context).

    ``configure_logging`` replaces the root handlers and sets the process
    context; without this, one test that calls it would change what every
    later test (and pytest's own ``caplog``) sees.
    """
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    process = dict(observability._process)
    yield
    for handler in root.handlers[:]:
        if handler not in handlers:
            root.removeHandler(handler)
            handler.close()
    for handler in handlers:
        if handler not in root.handlers:
            root.addHandler(handler)
    root.setLevel(level)
    observability._process.clear()
    observability._process.update(process)


@pytest.fixture
def local_cluster(tmp_path: Path) -> Iterator[LaunchCluster]:
    """Start nodes and devices as real processes, like the launcher; stop them after.

    ``local_cluster()`` gives 5 nodes and the devices alice and bob, each in
    its own process, on free ports, with data and logs in the test's folder.
    ``local_cluster(nodes=3, devices=())`` asks for others, and
    ``local_cluster(fault_injection=True)`` one that ``LocalFaults`` can
    isolate and partition. Every cluster started is stopped when the test
    ends, also if it fails.
    """
    started: list[LocalCluster] = []

    def launch_cluster(
        nodes: int = 5,
        devices: Sequence[str] = DEFAULT_DEVICES,
        fault_injection: bool = False,
    ) -> LocalCluster:
        folder = tmp_path / f"cluster-{len(started) + 1}"
        config = load_launch_config(write_cluster_config(folder, nodes, devices))
        cluster = launch(config, fault_injection=fault_injection)
        started.append(cluster)
        return cluster

    yield launch_cluster
    for cluster in started:
        cluster.stop()
