"""The fault orders of ``deploy/cluster.py``, for a cluster of local processes.

    cluster = launch(config, fault_injection=True)
    faults = LocalFaults(cluster)

    faults.kill(["node-2"])          # its process dies and starts again at once
    faults.stop(["node-4"])          # it shuts down and stays down
    faults.start(["node-4"])
    faults.isolate(["node-3"])       # nobody reaches it, it reaches nobody
    faults.rejoin(["node-3"])
    faults.partition([["node-1", "node-2", "alice"],
                      ["node-3", "node-4", "node-5", "bob"]])
    faults.rejoin()                  # every isolation and partition undone
    faults.logs(folder)              # every process's logs in one folder

The orders are the same as in Docker (``ClusterFaults``), and so is what
they do, so a test or an experiment runs the same way in the two modes:

``kill``
    SIGKILL, as a crash. In Docker the restart policy starts it again; here
    this order does, at once, over the same data. It returns once the new
    process says READY.
``stop`` / ``start``
    SIGTERM (it closes cleanly) and it stays down; ``start`` brings it back
    over the same data and waits for READY.
``isolate`` / ``rejoin``
    There is no network to leave, so isolating is done with the fault rules
    of the devices: every device blocks an isolated node, and an isolated
    device blocks everything and is blocked by every other device.
``partition``
    The same sides as in Docker (``partitions.py``): every device listed
    blocks every name of the other sides.

Each device has its own loopback address (``127.0.1.<n>``), as each container
has its own name: a rule blocks a device whatever port its direct path opens.
Nodes are blocked by their address.

The rules of every device are written again after each change, from the
state kept here (who is isolated, the partition): a device that is down
finds its rules when it starts. A device reads them before its next call.

Calling an order that makes no sense (an unknown name, killing a process that
is down, a cluster launched without fault injection) raises ``FaultError``
and changes nothing.
"""

from __future__ import annotations

import os
import shutil
from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

from source.adapters.system.net.fault_hooks import (
    Action,
    FaultRule,
    faults_file,
    write_rules,
)
from source.composition.launcher import ROOT, LaunchError, LocalCluster
from source.composition.logging_setup import DEFAULT_LOG_DIR, DIR_ENV_VAR
from source.composition.partitions import PartitionError, blocked_by
from source.domain.node_id import NodeId


class FaultError(ValueError):
    """The order cannot be done as asked: nothing was changed."""


class ClusterFaults(Protocol):
    """The fault orders, the same in Docker (``deploy/cluster.py``) and here."""

    def kill(self, names: Sequence[str]) -> None: ...

    def stop(self, names: Sequence[str]) -> None: ...

    def start(self, names: Sequence[str]) -> None: ...

    def isolate(self, names: Sequence[str]) -> None: ...

    def rejoin(self, names: Sequence[str] = ()) -> None: ...

    def partition(self, sides: Sequence[Sequence[str]]) -> None: ...

    def logs(self, folder: Path) -> None: ...


class LocalFaults:
    """Break and repair a cluster started by ``launch(..., fault_injection=True)``."""

    def __init__(self, cluster: LocalCluster) -> None:
        self.cluster = cluster
        self.nodes = [node.value for node in cluster.config.cluster.cluster.node_ids]
        self.devices = [spec.name for spec in cluster.config.devices]
        self.isolated: set[str] = set()
        self.sides: list[list[str]] = []

    # ------------------------------ helpers ------------------------------
    def _check(self, names: Sequence[str]) -> None:
        unknown = [name for name in names if name not in (*self.nodes, *self.devices)]
        if unknown:
            raise FaultError(f"not in the cluster: {', '.join(unknown)}")

    def _running(self, name: str) -> bool:
        return self.cluster.process(name).popen.poll() is None

    def _with_rules(self) -> None:
        if not self.cluster.fault_injection:
            raise FaultError(
                "the cluster was launched without fault injection: "
                "launch(config, fault_injection=True)"
            )

    def _destination(self, name: str) -> str:
        if name in self.devices:
            return self.cluster.device_host(name)
        return str(self.cluster.address_of(NodeId(name)))

    def blocked(self, device: str) -> list[str]:
        """The names ``device`` blocks now, from the isolations and the partition."""
        everyone = [*self.nodes, *self.devices]
        if device in self.isolated:
            return [name for name in everyone if name != device]
        sides = blocked_by(self.sides, self.devices) if self.sides else {}
        chosen = set(sides.get(device, ())) | self.isolated
        return [name for name in everyone if name in chosen]

    def _write_rules(self) -> None:
        folder = self.cluster.config.cluster.devices_dir()
        for device in self.devices:
            path = faults_file(folder, device)
            names = self.blocked(device)
            if names:
                to = tuple(self._destination(name) for name in names)
                write_rules(path, [FaultRule(to, Action.BLOCK)])
            else:
                path.unlink(missing_ok=True)

    # ------------------------------- orders -------------------------------
    def kill(self, names: Sequence[str]) -> None:
        """Each one dies (SIGKILL) and starts again; returns once it says READY.

        Raises:
            FaultError: an unknown name, or one that is down.
            LaunchError: it did not come back.
        """
        self._check(names)
        down = [name for name in names if not self._running(name)]
        if down:
            raise FaultError(f"not running: {', '.join(down)}")
        for name in names:
            self.cluster.kill_process(name)
            self.cluster.start_process(name)

    def stop(self, names: Sequence[str]) -> None:
        """Each one closes cleanly and stays down until ``start``."""
        self._check(names)
        for name in names:
            self.cluster.stop_process(name)

    def start(self, names: Sequence[str]) -> None:
        """Each one that is down starts again over its data; waits for READY.

        Raises:
            FaultError: an unknown name.
            LaunchError: it did not start.
        """
        self._check(names)
        for name in names:
            if not self._running(name):
                self.cluster.start_process(name)

    def isolate(self, names: Sequence[str]) -> None:
        """Nobody reaches them and they reach nobody, until ``rejoin``."""
        self._check(names)
        self._with_rules()
        self.isolated |= set(names)
        self._write_rules()

    def rejoin(self, names: Sequence[str] = ()) -> None:
        """Back with everybody: out of the isolation and of the partition.

        With no names, every isolation and the partition are undone.
        """
        self._check(names)
        self._with_rules()
        if not names:
            self.isolated.clear()
            self.sides = []
        else:
            self.isolated -= set(names)
            sides = [[n for n in side if n not in names] for side in self.sides]
            sides = [side for side in sides if side]
            try:
                blocked_by(sides, self.devices)
            except PartitionError:
                sides = []  # what is left splits nothing
            self.sides = sides
        self._write_rules()

    def partition(self, sides: Sequence[Sequence[str]]) -> None:
        """Split the cluster into ``sides``; it replaces the partition before.

        Raises:
            FaultError: an unknown name, or a partition that makes no sense
                (``partitions.blocked_by``).
        """
        self._check([name for side in sides for name in side])
        self._with_rules()
        try:
            blocked_by(sides, self.devices)
        except PartitionError as exc:
            raise FaultError(str(exc)) from exc
        self.sides = [list(side) for side in sides]
        self._write_rules()

    def logs(self, folder: Path) -> None:
        """Copy the logs of every process of the cluster to ``folder``."""
        folder.mkdir(parents=True, exist_ok=True)
        source = self.cluster.config.cluster.log_dir or ROOT / Path(
            os.environ.get(DIR_ENV_VAR) or DEFAULT_LOG_DIR
        )
        processes = [*self.nodes, *(f"device-{name}" for name in self.devices)]
        for process in processes:
            log = source / f"{process}.jsonl"
            if log.exists():
                shutil.copy2(log, folder / log.name)


__all__ = ["ClusterFaults", "FaultError", "LaunchError", "LocalFaults"]
