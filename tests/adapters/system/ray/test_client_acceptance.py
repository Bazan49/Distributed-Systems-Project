"""The client's acceptance contract on a real Ray cluster.

Three service-node actors and one client actor per device, each in its own
process, reached through ``RemoteClient`` exactly as the interface reaches
them. Waiting is real time. The same contract runs in memory in
``tests/adapters/system/test_client_acceptance.py``; in Phase 2 it will run
against the native implementation, unchanged.
"""

from __future__ import annotations

import secrets
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import ray

from source.adapters.cli.client_api import ClientApi
from source.adapters.system.ray.ray_node import start_service_node
from source.adapters.system.ray.remote_client import RemoteClient
from source.composition.client import ClientSettings, KdfStrength
from source.composition.ray_network import start_ray_client
from tests.contracts.client_contract import ClientContract, ClientHarness

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("ray_cluster")]

WAIT_S = 60


class RayHarness:
    """Three node actors in a namespace of their own, and the devices started on them."""

    def __init__(self, data_dir: Path) -> None:
        self.namespace = f"acceptance-{secrets.token_hex(4)}"
        prefix = secrets.token_hex(3)
        self.seeds = [f"n{prefix}-{i}" for i in (1, 2, 3)]
        self.data_dir = data_dir
        self.actors: list[Any] = [
            start_service_node(seed, data_dir / "nodes", namespace=self.namespace)
            for seed in self.seeds
        ]
        for node in self.actors:
            ray.get(node.ping.remote(), timeout=WAIT_S)

    def device(self, name: str) -> ClientApi:
        handle = start_ray_client(
            name,
            self.seeds,
            namespace=self.namespace,
            settings=ClientSettings(
                data_dir=self.data_dir / "devices", kdf=KdfStrength.FAST
            ),
            log_dir=self.data_dir / "logs",
            tick_interval_ms=200,
        )
        self.actors.append(handle)
        return RemoteClient(handle, timeout_s=WAIT_S)

    def wait_until(self, condition: Callable[[], bool], what: str) -> None:
        deadline = time.monotonic() + WAIT_S
        while not condition():
            if time.monotonic() > deadline:
                raise AssertionError(f"never happened: {what}")
            time.sleep(0.1)

    def close(self) -> None:
        for actor in reversed(self.actors):
            ray.kill(actor, no_restart=True)


@pytest.fixture
def ray_harness(tmp_path: Path) -> Iterator[RayHarness]:
    made = RayHarness(tmp_path)
    yield made
    made.close()


class TestClientOnRay(ClientContract):
    @pytest.fixture
    def harness(self, ray_harness: RayHarness) -> ClientHarness:
        return ray_harness
