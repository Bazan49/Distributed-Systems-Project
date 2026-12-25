"""The client's acceptance contract on real processes: the suite of Phase 1, unchanged.

The launcher starts 5 nodes and one process for each device the contract
asks for. Each device is reached through its control port with
``TcpRemoteClient``, as the CLI and the web reach it, and waiting is real
time. The same contract runs in memory in
``tests/adapters/system/test_client_acceptance.py``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator

import pytest

from source.adapters.cli.client_api import ClientApi
from source.adapters.system.net.tcp_remote_client import TcpRemoteClient
from source.composition.launcher import LocalCluster
from tests.contracts.client_contract import ClientContract, ClientHarness
from tests.support.local_cluster import LaunchCluster
from tests.support.people import until

# Every device the contract asks for: each one is a process from the start.
DEVICES = ("alice", "bob", "carol")


class DevicesHarness:
    """The devices of a cluster started by the launcher, through their control ports.

    Each test gets a cluster of its own, so every device starts without an
    account.
    """

    def __init__(self, cluster: LocalCluster) -> None:
        self._cluster = cluster
        self._clients: list[TcpRemoteClient] = []

    def device(self, name: str) -> ClientApi:
        client = TcpRemoteClient(self._cluster.control_of(name))
        self._clients.append(client)
        return client

    def wait_until(self, condition: Callable[[], bool], what: str) -> None:
        until(condition, what)

    def close(self) -> None:
        for client in self._clients:
            client.close()


class TestClientOnRealDevices(ClientContract):
    @pytest.fixture
    def harness(self, local_cluster: LaunchCluster) -> Iterator[ClientHarness]:
        harness = DevicesHarness(local_cluster(devices=DEVICES))
        yield harness
        harness.close()
