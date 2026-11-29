"""The client's acceptance contract, in one process with in-memory adapters.

Each device is a ``ClientHost`` (what the client actor runs) over an
in-memory store; the service nodes and the direct transport are in memory
too. Time is a fake clock: waiting advances it and lets every device do its
periodic work, so the suite runs in milliseconds and is deterministic. The
same contract runs on Ray in ``ray/test_client_acceptance.py``.
"""

from __future__ import annotations

import random
import threading
from collections.abc import Callable

import pytest

from source.adapters.cli.client_api import ClientApi
from source.adapters.memory.clock import ManualClock
from source.adapters.memory.crypto import FakeCrypto
from source.adapters.memory.local_store import MemoryLocalStore
from source.adapters.memory.node_gateway import InMemoryNodeGateway
from source.adapters.memory.peer_transport import InMemoryPeerNetwork
from source.adapters.system.ray.ray_client import ClientHost
from source.application.use_cases.client_app import ClientApp
from source.domain.node_id import NodeId
from tests.contracts.client_contract import ClientContract, ClientHarness

STEP_MS = 1_000
MAX_STEPS = 300  # five minutes of fake time


class MemoryHarness:
    """One fake clock, three in-memory nodes and one in-memory peer network."""

    def __init__(self) -> None:
        self.clock = ManualClock()
        self.crypto = FakeCrypto()
        self.gateway = InMemoryNodeGateway(
            [NodeId(f"node-{i}") for i in (1, 2, 3)], self.clock, self.crypto
        )
        self.network = InMemoryPeerNetwork()
        self.hosts: list[ClientHost] = []

    def device(self, name: str) -> ClientApi:
        def make_app(_lock: threading.RLock) -> ClientApp:
            return ClientApp(
                crypto=self.crypto,
                store=MemoryLocalStore(),
                clock=self.clock,
                gateway=self.gateway,
                peers_for=self.network.transport_for,
                rng=random.Random(0),
            )

        host = ClientHost(make_app, tick_interval_ms=None)  # ticked by wait_until
        self.hosts.append(host)
        return host

    def wait_until(self, condition: Callable[[], bool], what: str) -> None:
        for _ in range(MAX_STEPS):
            if condition():
                return
            self.clock.advance(STEP_MS)
            for host in self.hosts:
                host.tick()
        raise AssertionError(f"never happened: {what}")


class TestClientInMemory(ClientContract):
    @pytest.fixture
    def harness(self) -> ClientHarness:
        return MemoryHarness()
