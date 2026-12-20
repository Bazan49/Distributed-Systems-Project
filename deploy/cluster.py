"""Run the cluster in Docker with the Docker CLI (no compose), and break it on purpose.

    python -m deploy.cluster up --devices alice bob
    python -m deploy.cluster status
    python -m deploy.cluster kill node-2        # its process dies; Docker starts it again
    python -m deploy.cluster stop node-2        # it shuts down and stays down
    python -m deploy.cluster start node-2
    python -m deploy.cluster isolate node-3     # off the network
    python -m deploy.cluster rejoin node-3      # back on it
    python -m deploy.cluster partition node-1,node-2,alice node-3,node-4,node-5,bob
    python -m deploy.cluster rejoin             # every isolation and partition undone
    python -m deploy.cluster logs               # every container's logs in logs/docker/
    python -m deploy.cluster down

What each order does:

``up``
    Builds the image (``deploy/Dockerfile``), creates the network ``p08`` and
    starts the 5 nodes of ``config/docker.json``, then the devices asked for,
    and waits until each one says READY. Every container has the name of its
    node or device (also as host name, so the others reach it by that name),
    its own volume ``p08-<name>`` mounted at ``/data``, the restart policy
    ``on-failure`` and ``--init``. Devices start with ``--fault-injection``,
    so ``partition`` can reach them.
``kill``
    Kills the process inside the container with SIGKILL, as a crash would.
    Docker sees it fail and starts it again (``on-failure``); the order waits
    for its new READY. The node reopens its databases from its volume.
``stop`` / ``start``
    ``docker stop`` (SIGTERM: it closes cleanly) and the container stays down,
    since Docker never restarts what was stopped by hand. ``start`` brings it
    back and waits for its READY.
``isolate`` / ``rejoin <name>``
    ``docker network disconnect`` / ``connect``: nothing reaches the
    container and it reaches nothing. ``rejoin`` also removes the fault rules
    of a device.
``partition SIDE SIDE...``
    Each side is a comma separated list of nodes and devices. Every device
    listed blocks, in its own RPC, every node and device of the other sides
    (``fault_hooks.py``). Nodes never call anyone, so the rules of the
    devices are the whole partition. What is not listed is not touched.
``rejoin`` (no names)
    Every container back on the network, and every rule removed.
``logs [--to FOLDER]``
    Copies the JSON Lines logs of every container (``/data/logs``) and what
    each one wrote on its console (``<name>.out``) to one folder, ready for
    ``python tools/logview.py logs/docker/*.jsonl``. Works on stopped
    containers too.
``down [--keep-data]``
    Removes the containers, their volumes (unless ``--keep-data``) and the
    network.

Exit codes: 0 done; 1 Docker failed or a container did not start; 2 bad
arguments.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from source.adapters.system.net.fault_hooks import Action, FaultRule, FaultRules
from source.composition.client import valid_device_name
from source.composition.cluster_config import load_cluster_config
from source.domain.endpoint import Endpoint

ROOT = Path(__file__).resolve().parents[1]
DOCKERFILE = ROOT / "deploy" / "Dockerfile"
DOCKER_CONFIG = ROOT / "config" / "docker.json"
DEFAULT_LOGS = ROOT / "logs" / "docker"

IMAGE = "p08"
NETWORK = "p08"
ROLE_LABEL = "p08.role"  # "node" or "device": which containers are ours
VOLUME_PREFIX = "p08-"
DATA_DIR = "/data"  # the volume, inside each container
READY = "READY "
READY_TIMEOUT_S = 60.0
POLL_S = 0.2

NODE = "node"
DEVICE = "device"

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2


class ClusterError(Exception):
    """Docker failed, or a container did not do what it should."""


class UsageError(Exception):
    """The order cannot be done as written: nothing was touched."""


# ================================ docker ================================
@dataclass(frozen=True)
class Done:
    """What one ``docker`` command answered."""

    code: int
    out: str
    err: str


class Docker:
    """Runs the ``docker`` program. The tests give a fake one instead."""

    def __init__(self, program: str = "docker") -> None:
        self.program = program

    def __call__(self, *args: str, stdin: bytes | None = None) -> Done:
        try:
            done = subprocess.run(  # noqa: S603 - the docker program, our arguments
                [self.program, *args],
                input=stdin,
                capture_output=True,
                check=False,
            )
        except FileNotFoundError as exc:
            raise ClusterError(f"{self.program} is not installed") from exc
        return Done(
            done.returncode,
            done.stdout.decode("utf-8", "replace"),
            done.stderr.decode("utf-8", "replace"),
        )


Runner = Callable[..., Done]


@dataclass(frozen=True)
class Container:
    """One container of the cluster, as ``docker inspect`` sees it."""

    name: str
    role: str
    status: str  # running, restarting, exited, created...
    on_network: bool

    @property
    def running(self) -> bool:
        return self.status == "running"


# =============================== partitions ===============================
def partition_rules(
    sides: Sequence[Sequence[str]], devices: Iterable[str]
) -> dict[str, FaultRules]:
    """The rules of each device listed: block every name of the other sides.

    Raises:
        UsageError: fewer than two sides, an empty side, a name twice, or no
            device listed (nodes never call anyone, so it would change nothing).
    """
    if len(sides) < 2:
        raise UsageError("a partition needs at least two sides")
    if any(not side for side in sides):
        raise UsageError("a side of a partition cannot be empty")
    names = [name for side in sides for name in side]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise UsageError(f"on more than one side: {', '.join(repeated)}")
    known_devices = set(devices)
    rules: dict[str, FaultRules] = {}
    for index, side in enumerate(sides):
        others = tuple(
            name
            for other_index, other in enumerate(sides)
            if other_index != index
            for name in other
        )
        for name in side:
            if name in known_devices:
                rules[name] = FaultRules((FaultRule(others, Action.BLOCK),))
    if not rules:
        raise UsageError(
            "a partition needs a device on some side: nodes never call anyone, "
            "so only the rules of the devices split the cluster"
        )
    return rules


def is_device_name(name: str) -> bool:
    """A device's name is a file name and a host name in the network."""
    if not valid_device_name(name):
        return False
    try:
        Endpoint.parse(f"{name}:1")
    except ValueError:
        return False
    return True


# ================================ cluster ================================
class Cluster:
    """The cluster's containers, driven through the Docker CLI."""

    def __init__(
        self,
        docker: Runner | None = None,
        config: Path = DOCKER_CONFIG,
        out: Callable[[str], None] = print,
        timeout_s: float = READY_TIMEOUT_S,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.docker: Runner = docker if docker is not None else Docker()
        self.nodes = [
            str(node) for node in load_cluster_config(config).cluster.node_ids
        ]
        self.out = out
        self.timeout_s = timeout_s
        self.sleep = sleep

    # ------------------------------ helpers ------------------------------
    def run(self, *args: str, stdin: bytes | None = None) -> str:
        """``docker <args>``; its output.

        Raises:
            ClusterError: docker answered with an error.
        """
        done = self.docker(*args, stdin=stdin)
        if done.code != 0:
            detail = done.err.strip() or done.out.strip() or f"exit code {done.code}"
            raise ClusterError(f"docker {' '.join(args[:2])}: {detail}")
        return done.out

    def containers(self) -> list[Container]:
        """Every container of the cluster, nodes first, in their order."""
        names = self.run(
            "ps", "--all", "--filter", f"label={ROLE_LABEL}", "--format", "{{.Names}}"
        ).split()
        if not names:
            return []
        found = [
            self._container(entry)
            for entry in json.loads(self.run("inspect", "--type", "container", *names))
        ]
        order = {name: index for index, name in enumerate(self.nodes)}
        return sorted(found, key=lambda c: (order.get(c.name, len(order)), c.name))

    @staticmethod
    def _container(entry: dict[str, Any]) -> Container:
        return Container(
            name=entry["Name"].lstrip("/"),
            role=(entry["Config"]["Labels"] or {}).get(ROLE_LABEL, ""),
            status=entry["State"]["Status"],
            on_network=NETWORK in (entry["NetworkSettings"]["Networks"] or {}),
        )

    def find(self, names: Sequence[str]) -> list[Container]:
        """The containers with these names.

        Raises:
            UsageError: a name is not a container of the cluster.
        """
        by_name = {c.name: c for c in self.containers()}
        unknown = [name for name in names if name not in by_name]
        if unknown:
            known = ", ".join(by_name) or "none: run up first"
            raise UsageError(
                f"not in the cluster: {', '.join(unknown)} (known: {known})"
            )
        return [by_name[name] for name in names]

    def ready_count(self, name: str) -> int:
        """How many times ``name`` said READY since its container was created."""
        done = self.docker("logs", name)
        return sum(line.startswith(READY) for line in done.out.splitlines())

    def wait_ready(self, name: str, before: int = 0) -> None:
        """Wait until ``name`` says READY one more time than ``before``.

        Raises:
            ClusterError: it stopped for good, or did not say it in time.
        """
        deadline = time.monotonic() + self.timeout_s
        while True:
            if self.ready_count(name) > before:
                return
            status = self.find([name])[0].status
            if status in ("exited", "dead", "created"):
                raise ClusterError(f"{name} stopped ({status}):\n{self._tail(name)}")
            if time.monotonic() >= deadline:
                raise ClusterError(
                    f"{name} did not say READY in time:\n{self._tail(name)}"
                )
            self.sleep(POLL_S)

    def _tail(self, name: str, lines: int = 20) -> str:
        done = self.docker("logs", "--tail", str(lines), name)
        return (done.out + done.err).rstrip()

    def _write_rules(self, device: str, rules: FaultRules) -> None:
        path = f"{DATA_DIR}/devices/{device}.faults"
        self.run(
            "exec",
            "-i",
            device,
            "sh",
            "-c",
            f'cat > "{path}.tmp" && mv -f "{path}.tmp" "{path}"',
            stdin=rules.to_bytes(),
        )

    def _remove_rules(self, device: str) -> None:
        self.run("exec", device, "rm", "-f", f"{DATA_DIR}/devices/{device}.faults")

    def _start_container(self, name: str, role: str, program: list[str]) -> None:
        self.run(
            "run", "--detach",
            "--name", name,
            "--hostname", name,
            "--network", NETWORK,
            "--label", f"{ROLE_LABEL}={role}",
            "--restart", "on-failure",
            "--init",
            "--volume", f"{VOLUME_PREFIX}{name}:{DATA_DIR}",
            IMAGE, *program,
        )  # fmt: skip

    # ------------------------------- orders -------------------------------
    def up(
        self, devices: Sequence[str] = (), build: bool = True, fast_kdf: bool = False
    ) -> None:
        for device in devices:
            if not is_device_name(device):
                raise UsageError(
                    f"{device!r} is not a valid device name: lowercase letters, digits and -"
                )
            if device in self.nodes:
                raise UsageError(f"{device!r} is the name of a node")
        if len(set(devices)) != len(devices):
            raise UsageError("a device is listed twice")
        if self.containers():
            raise UsageError("the cluster is already up: run down first")
        if build:
            self.out(f"building the image {IMAGE}...")
            self.run("build", "--file", str(DOCKERFILE), "--tag", IMAGE, str(ROOT))
        if self.docker("network", "inspect", NETWORK).code != 0:
            self.run("network", "create", NETWORK)
        for node in self.nodes:
            self._start_container(node, NODE, [NODE, "--node", node])
        for node in self.nodes:
            self.wait_ready(node)
            self.out(f"{node} ready")
        for device in devices:
            program = [DEVICE, "--device", device, "--fault-injection"]
            self._start_container(
                device, DEVICE, [*program, "--fast-kdf"] if fast_kdf else program
            )
        for device in devices:
            self.wait_ready(device)
            self.out(f"{device} ready")
        self.out(f"the cluster is up: {len(self.nodes)} nodes, {len(devices)} devices")

    def down(self, keep_data: bool = False) -> None:
        names = [c.name for c in self.containers()]
        if names:
            self.run("rm", "--force", *names)
        if not keep_data:
            for name in names:
                self.docker("volume", "rm", f"{VOLUME_PREFIX}{name}")
        self.docker("network", "rm", NETWORK)
        self.out(
            f"removed {len(names)} containers"
            + ("" if keep_data else " and their data")
        )

    def status(self) -> None:
        containers = self.containers()
        if not containers:
            self.out("no cluster: run up")
            return
        for c in containers:
            network = "on the network" if c.on_network else "ISOLATED"
            self.out(f"{c.name:<10} {c.role:<7} {c.status:<11} {network}")

    def kill(self, names: Sequence[str]) -> None:
        for c in self.find(names):
            if not c.running:
                raise UsageError(f"{c.name} is not running ({c.status})")
            before = self.ready_count(c.name)
            # Every process of the container but its init (tini): the program
            # dies as in a crash, tini ends with its exit code and Docker's
            # on-failure policy starts the container again.
            self.docker(
                "exec", c.name, "python", "-c",
                "import os, signal; os.kill(-1, signal.SIGKILL)",
            )  # fmt: skip
            self.out(f"{c.name} killed; waiting for Docker to start it again...")
            self.wait_ready(c.name, before)
            self.out(f"{c.name} ready again")

    def stop(self, names: Sequence[str]) -> None:
        for c in self.find(names):
            self.run("stop", c.name)
            self.out(f"{c.name} stopped: it stays down until start")

    def start(self, names: Sequence[str]) -> None:
        for c in self.find(names):
            if c.running:
                self.out(f"{c.name} is already running")
                continue
            before = self.ready_count(c.name)
            self.run("start", c.name)
            self.wait_ready(c.name, before)
            self.out(f"{c.name} ready")

    def isolate(self, names: Sequence[str]) -> None:
        for c in self.find(names):
            if c.on_network:
                self.run("network", "disconnect", NETWORK, c.name)
            self.out(f"{c.name} isolated: off the network {NETWORK}")

    def rejoin(self, names: Sequence[str] = ()) -> None:
        chosen = self.find(names) if names else self.containers()
        for c in chosen:
            if not c.on_network:
                self.run("network", "connect", NETWORK, c.name)
            if c.role == DEVICE and not c.running:
                self.out(
                    f"{c.name} back on the network; it is not running, so its "
                    "rules stay: rejoin it again after start"
                )
                continue
            if c.role == DEVICE:
                self._remove_rules(c.name)
            self.out(f"{c.name} back on the network, with no rules")

    def partition(self, sides: Sequence[Sequence[str]]) -> None:
        self.find([name for side in sides for name in side])
        devices = [c.name for c in self.containers() if c.role == DEVICE]
        rules = partition_rules(sides, devices)
        for device, chosen in rules.items():
            self._write_rules(device, chosen)
        self.out(" | ".join(",".join(side) for side in sides))

    def logs(self, folder: Path = DEFAULT_LOGS) -> None:
        containers = self.containers()
        if not containers:
            raise UsageError("no cluster: run up")
        folder.mkdir(parents=True, exist_ok=True)
        for c in containers:
            copied = self.docker("cp", f"{c.name}:{DATA_DIR}/logs/.", str(folder))
            if copied.code != 0:
                self.out(f"{c.name}: no logs yet ({copied.err.strip()})")
            console = self.docker("logs", c.name)
            (folder / f"{c.name}.out").write_text(
                console.out + console.err, encoding="utf-8"
            )
        self.out(f"logs of {len(containers)} containers in {folder}")
        self.out(f"    python tools/logview.py {folder}/*.jsonl")


# ================================ the CLI ================================
def _sides(raw: Sequence[str]) -> list[list[str]]:
    return [[name for name in side.split(",") if name] for side in raw]


def _arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m deploy.cluster",
        description="Run the cluster in Docker and break it on purpose.",
    )
    orders = parser.add_subparsers(dest="order", required=True)
    up = orders.add_parser("up", help="build the image and start the nodes and devices")
    up.add_argument(
        "--devices", nargs="*", default=[], help="devices to start, e.g. alice bob"
    )
    up.add_argument("--no-build", action="store_true", help="use the image as it is")
    up.add_argument(
        "--fast-kdf", action="store_true", help="devices with a fast KDF (tests)"
    )
    down = orders.add_parser(
        "down", help="remove the containers, their data and the network"
    )
    down.add_argument("--keep-data", action="store_true", help="keep the volumes")
    orders.add_parser("status", help="the state of every container")
    for order, text in [
        ("kill", "kill the process: Docker starts it again"),
        ("stop", "stop the container: it stays down"),
        ("start", "start a stopped container"),
        ("isolate", "take the container off the network"),
    ]:
        orders.add_parser(order, help=text).add_argument("names", nargs="+")
    rejoin = orders.add_parser("rejoin", help="back on the network, with no rules")
    rejoin.add_argument("names", nargs="*", help="none: every container")
    partition = orders.add_parser("partition", help="split the cluster into sides")
    partition.add_argument(
        "sides", nargs="+", help="e.g. node-1,node-2,alice node-3,bob"
    )
    logs = orders.add_parser("logs", help="copy every container's logs to one folder")
    logs.add_argument("--to", type=Path, default=DEFAULT_LOGS, help="the folder")
    return parser.parse_args(argv)


def run(argv: Sequence[str] | None = None, cluster: Cluster | None = None) -> int:
    """Do one order. Returns the exit code."""
    args = _arguments(argv)
    try:
        chosen = cluster if cluster is not None else Cluster()
        if args.order == "up":
            chosen.up(args.devices, build=not args.no_build, fast_kdf=args.fast_kdf)
        elif args.order == "down":
            chosen.down(keep_data=args.keep_data)
        elif args.order == "status":
            chosen.status()
        elif args.order == "partition":
            chosen.partition(_sides(args.sides))
        elif args.order == "logs":
            chosen.logs(args.to)
        elif args.order == "rejoin":
            chosen.rejoin(args.names)
        else:
            getattr(chosen, args.order)(args.names)
    except UsageError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except ClusterError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_FAILED
    return EXIT_OK


def main() -> None:  # pragma: no cover - the program itself
    sys.exit(run())


if __name__ == "__main__":  # pragma: no cover
    main()
