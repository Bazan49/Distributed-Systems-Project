"""Start every node and device as a local process, and always stop them (phase 2).

    python -m source.composition.launcher                           # the nodes
    python -m source.composition.launcher --device alice --device bob
    python -m source.composition.launcher --config config/other.json

The same programs that run in Docker, started here as processes of this
machine: ``node_main`` for each node of the configuration, then
``device_main`` for each device. The automatic tests use it through the
``local_cluster`` fixture (``tests/conftest.py``), so they never need Docker.

What it does:

1. Reads the configuration (``cluster_config.py``) and the devices to start:
   the ``clients`` of the file plus every ``--device``.
2. Starts every node at once and waits until each says ``READY``. Only then
   the devices: they ask the seeds for the list of nodes when they start.
3. Prints the ``READY`` line of each process, then its own ``READY``, and
   waits until it gets SIGTERM or SIGINT (Ctrl+C).
4. Stops the devices first (they go offline while the nodes still answer),
   then the nodes.

It always stops what it started:

* if a process cannot start (exits, or does not say ``READY`` in time),
  every process already started is stopped and ``LaunchError`` says which
  one failed, with its exit code and the last lines it wrote to stderr;
* stopping sends SIGTERM and waits; a process still alive after
  ``stop_timeout_s`` is killed (SIGKILL) and that is logged.

The processes run in their own session, so Ctrl+C in the terminal reaches
only the launcher, which stops them in order. If the launcher itself is
killed (SIGKILL), nothing can stop them: ``kill`` them by hand.

Devices in the file (the same format as the Ray launcher)::

    "clients": [{"id": "alice"}, {"id": "bob", "options": {"kdf": "fast"}}]

``kdf`` is ``"secure"`` (default) or ``"fast"`` (only for tests: it protects
the private key with the minimum cost). No other option is supported.

Each process writes its own log (``<log_dir>/<node-id>.jsonl``,
``device-<name>.jsonl``); the launcher writes ``launcher.jsonl``:
``launcher.ready`` (INFO) when everything answers, ``launcher.start_failed``
(ERROR) when something could not start, ``launcher.process_exited`` (WARNING)
when a process ends while nobody is stopping it, ``launcher.killed``
(WARNING) when one had to be killed, and ``launcher.stopped`` (INFO).

``launch(config, fault_injection=True)`` starts every device with
``--fault-injection`` and its own loopback address, so ``local_faults.py``
can kill, stop, isolate and partition the cluster as ``deploy/cluster.py``
does in Docker.

Exit codes: 0 stopped cleanly; 1 something could not start; 2 bad arguments
or configuration.
"""

from __future__ import annotations

import argparse
import collections
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any, TextIO

from source.application.observability import get_logger
from source.composition.client import valid_device_name
from source.composition.cluster_config import (
    DEFAULT_CONFIG,
    ClusterConfig,
    ConfigError,
    parse_cluster_config,
    read_config_file,
)
from source.composition.logging_setup import configure_logging
from source.domain.endpoint import Endpoint
from source.domain.node_id import NodeId

log = get_logger(__name__)

ROOT = Path(__file__).resolve().parents[2]
"""The project folder: the processes run there, so ``python -m source...`` works."""

EXIT_OK = 0
EXIT_CANNOT_START = 1
EXIT_USAGE = 2

DEFAULT_READY_TIMEOUT_S = 30.0
DEFAULT_STOP_TIMEOUT_S = 10.0
LOOPBACK = "127.0.0.1"
_STDERR_LINES = 20  # how much of a failed process's stderr goes in the error
_KDF = {"secure": False, "fast": True}  # option value -> --fast-kdf


class LaunchError(RuntimeError):
    """A process could not start; everything already started was stopped."""


@dataclass(frozen=True)
class DeviceSpec:
    name: str
    fast_kdf: bool = False


@dataclass(frozen=True)
class LaunchConfig:
    path: Path  # absolute: the processes run in another folder
    cluster: ClusterConfig
    devices: tuple[DeviceSpec, ...]


# ============================ the configuration ============================
def _device(raw: Any) -> DeviceSpec:
    if not isinstance(raw, dict) or not set(raw) <= {"id", "options"}:
        raise ConfigError('each client must be {"id": ..., "options": {...}}')
    name = raw.get("id")
    if not isinstance(name, str) or not valid_device_name(name):
        raise ConfigError(f"{name!r} is not a valid device name")
    options = raw.get("options", {})
    if not isinstance(options, dict) or not set(options) <= {"kdf"}:
        raise ConfigError(f"device {name}: the only option is kdf")
    kdf = options.get("kdf", "secure")
    if kdf not in _KDF:
        raise ConfigError(f'device {name}: kdf must be "secure" or "fast"')
    return DeviceSpec(name, _KDF[kdf])


def load_launch_config(
    path: str | Path = DEFAULT_CONFIG,
    devices: Iterable[str] = (),
    *,
    fast_kdf: bool = False,
) -> LaunchConfig:
    """The configuration file plus ``devices`` (secure, or fast with ``fast_kdf``).

    Raises:
        ConfigError: the file cannot be used, or a device is not valid or
            appears twice.
    """
    path = Path(path).resolve()
    raw = read_config_file(path)
    cluster = parse_cluster_config(raw, path.parent)
    clients = raw.get("clients", [])
    if not isinstance(clients, list):
        raise ConfigError("clients must be a list")
    specs = [_device(item) for item in clients]
    for name in devices:
        if not valid_device_name(name):
            raise ConfigError(f"{name!r} is not a valid device name")
        specs.append(DeviceSpec(name, fast_kdf))
    names = [spec.name for spec in specs]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise ConfigError(f"devices listed twice: {', '.join(repeated)}")
    return LaunchConfig(path, cluster, tuple(specs))


# ============================ one process ============================
class ManagedProcess:
    """One child process: started at once, ready when it prints ``READY``.

    Two threads read its output, so it never blocks writing: one waits for
    the ``READY`` line on stdout (and then keeps reading), the other keeps
    the last lines of stderr for the error message if it fails.
    """

    def __init__(self, name: str, argv: Sequence[str]) -> None:
        self.name = name
        self.argv = list(argv)  # to start it again, the same way
        self.ready_line: str | None = None
        self._ready = threading.Event()
        self._ended = threading.Event()
        self._stopping = False
        self._stderr: collections.deque[str] = collections.deque(maxlen=_STDERR_LINES)
        self.popen = subprocess.Popen(  # noqa: S603 - our own programs
            list(argv),
            cwd=ROOT,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,  # Ctrl+C reaches only the launcher
        )
        stdout, stderr = self.popen.stdout, self.popen.stderr
        if stdout is None or stderr is None:  # pragma: no cover - PIPE gives both
            raise RuntimeError("the process has no pipes")
        self._readers = [
            threading.Thread(
                target=self._read_stdout,
                args=(stdout,),
                name=f"stdout-{name}",
                daemon=True,
            ),
            threading.Thread(
                target=self._read_stderr,
                args=(stderr,),
                name=f"stderr-{name}",
                daemon=True,
            ),
        ]
        for reader in self._readers:
            reader.start()

    def _read_stdout(self, stream: IO[str]) -> None:
        for line in stream:
            if self.ready_line is None and line.startswith("READY "):
                self.ready_line = line.strip()
                self._ready.set()
        self._ended.set()  # the process closed its output: it ended
        code = self.popen.wait()
        if self._ready.is_set() and not self._stopping:
            log.warning("launcher.process_exited", process=self.name, code=code)

    def _read_stderr(self, stream: IO[str]) -> None:
        for line in stream:
            self._stderr.append(line.rstrip())

    def wait_ready(self, deadline: float) -> str:
        """The ``READY`` line, once printed before ``deadline`` (``time.monotonic``).

        Raises:
            LaunchError: the process ended first, or the deadline passed.
        """
        while not self._ready.wait(timeout=0.05):
            if self._ended.is_set():
                code = self.popen.wait()
                self._readers[1].join(timeout=1)  # the rest of its stderr
                said = " | ".join(self._stderr) or "nothing"
                raise LaunchError(
                    f"{self.name} exited with code {code} before READY; stderr: {said}"
                )
            if time.monotonic() >= deadline:
                raise LaunchError(f"{self.name} did not say READY in time")
        return self.ready_line or ""  # set before the event

    def kill(self, timeout_s: float) -> int:
        """Kill it at once (SIGKILL), as a crash would; its exit code."""
        self._stopping = True
        if self.popen.poll() is None:
            self.popen.kill()
        return self.wait_or_kill(time.monotonic() + timeout_s)

    def terminate(self) -> None:
        """Ask it to stop (SIGTERM), without waiting."""
        self._stopping = True
        if self.popen.poll() is None:
            self.popen.terminate()

    def wait_or_kill(self, deadline: float) -> int:
        """Its exit code; killed (SIGKILL) if still alive at ``deadline``."""
        self._stopping = True
        try:
            self.popen.wait(timeout=max(0.0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            log.warning("launcher.killed", process=self.name)
            self.popen.kill()
        code = self.popen.wait()
        for reader in self._readers:
            reader.join(timeout=1)
        for stream in (self.popen.stdout, self.popen.stderr):
            if stream is not None:
                stream.close()
        return code


def stop_processes(processes: Sequence[ManagedProcess], timeout_s: float) -> None:
    """Stop them all at once: SIGTERM to each, then wait at most ``timeout_s``."""
    for process in processes:
        process.terminate()
    deadline = time.monotonic() + timeout_s
    for process in processes:
        process.wait_or_kill(deadline)


# ============================ the whole cluster ============================
class LocalCluster:
    """The processes started by ``launch``. ``stop`` stops them all."""

    def __init__(
        self,
        config: LaunchConfig,
        stop_timeout_s: float = DEFAULT_STOP_TIMEOUT_S,
        *,
        ready_timeout_s: float = DEFAULT_READY_TIMEOUT_S,
        fault_injection: bool = False,
    ) -> None:
        self.config = config
        self.fault_injection = fault_injection
        self.nodes: dict[NodeId, ManagedProcess] = {}
        self.devices: dict[str, ManagedProcess] = {}
        self._stop_timeout_s = stop_timeout_s
        self._ready_timeout_s = ready_timeout_s
        self._stopped = False

    def device_host(self, device: str) -> str:
        """The host ``device``'s direct path listens on (and is reached at).

        With fault injection each device has its own loopback address,
        ``127.0.1.<n>``, as each container has its own name in Docker: a rule
        can then block one device whatever port it opens. Without it, every
        device is at ``127.0.0.1``.
        """
        if not self.fault_injection:
            return LOOPBACK
        names = [spec.name for spec in self.config.devices]
        return device_loopback(names.index(device))

    def process(self, name: str) -> ManagedProcess:
        """The process of the node or device called ``name``.

        Raises:
            KeyError: no node or device of this cluster is called so.
        """
        if name in self.devices:
            return self.devices[name]
        return self.nodes[NodeId(name)]

    def kill_process(self, name: str) -> None:
        """Kill ``name`` at once (SIGKILL), as a crash would. It stays down."""
        self.process(name).kill(self._stop_timeout_s)

    def stop_process(self, name: str) -> None:
        """Stop ``name`` cleanly (SIGTERM, then SIGKILL if it does not end)."""
        stop_processes([self.process(name)], self._stop_timeout_s)

    def start_process(self, name: str) -> None:
        """Start ``name`` again, the same way, and wait until it says READY.

        It reopens the same data: a node finds its databases, a device its
        store. If it does not start, it is stopped and the error goes up.

        Raises:
            LaunchError: it exited or did not say ``READY`` in time.
        """
        old = self.process(name)
        new = ManagedProcess(old.name, old.argv)
        try:
            new.wait_ready(time.monotonic() + self._ready_timeout_s)
        except BaseException:
            stop_processes([new], self._stop_timeout_s)
            raise
        if name in self.devices:
            self.devices[name] = new
        else:
            self.nodes[NodeId(name)] = new

    def address_of(self, node: NodeId) -> Endpoint:
        """Where ``node`` answers (the address of the configuration)."""
        return self.config.cluster.cluster.address_of(node)

    def control_of(self, device: str) -> Endpoint:
        """Where the interfaces of ``device`` connect: ``READY <name> control=<h:p>``."""
        line = self.devices[device].ready_line or ""
        return Endpoint.parse(line.rpartition("control=")[2])

    def ready_lines(self) -> list[str]:
        processes = [*self.nodes.values(), *self.devices.values()]
        return [p.ready_line for p in processes if p.ready_line is not None]

    def stop(self) -> None:
        """Devices first, then nodes. Idempotent."""
        if self._stopped:
            return
        self._stopped = True
        stop_processes(list(self.devices.values()), self._stop_timeout_s)
        stop_processes(list(self.nodes.values()), self._stop_timeout_s)

    def __enter__(self) -> LocalCluster:
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()


def _node_argv(config: LaunchConfig, node: NodeId) -> list[str]:
    module = "source.composition.node_main"
    return [
        sys.executable,
        "-m",
        module,
        "--node",
        node.value,
        "--config",
        str(config.path),
    ]


def device_loopback(index: int) -> str:
    """The loopback address of the ``index``-th device: ``127.0.1.<index + 1>``."""
    return f"127.0.1.{index + 1}"


def _device_argv(
    config: LaunchConfig, spec: DeviceSpec, cluster: LocalCluster
) -> list[str]:
    module = "source.composition.device_main"
    argv = [sys.executable, "-m", module, "--device", spec.name]
    argv += ["--config", str(config.path)]
    if cluster.fault_injection:
        argv += ["--fault-injection", "--bind", cluster.device_host(spec.name)]
    return [*argv, "--fast-kdf"] if spec.fast_kdf else argv


def _start_all(
    group: dict[Any, ManagedProcess],
    starts: dict[Any, tuple[str, list[str]]],
    timeout_s: float,
) -> None:
    """Start every process of ``starts`` at once, then wait until each is ready."""
    for key, (name, argv) in starts.items():
        group[key] = ManagedProcess(name, argv)
    deadline = time.monotonic() + timeout_s
    for process in group.values():
        process.wait_ready(deadline)


def launch(
    config: LaunchConfig,
    *,
    ready_timeout_s: float = DEFAULT_READY_TIMEOUT_S,
    stop_timeout_s: float = DEFAULT_STOP_TIMEOUT_S,
    fault_injection: bool = False,
) -> LocalCluster:
    """Start every node, wait until they answer, then every device.

    All or nothing: if anything fails, whatever was started is stopped
    before the error goes up. With ``fault_injection`` the devices obey the
    rules of ``local_faults.py`` and each one has its own loopback address
    (``LocalCluster.device_host``).

    Raises:
        LaunchError: a process exited or did not say ``READY`` in time.
        OSError: a process could not even be created.
    """
    cluster = LocalCluster(
        config,
        stop_timeout_s,
        ready_timeout_s=ready_timeout_s,
        fault_injection=fault_injection,
    )
    try:
        nodes = {
            node: (node.value, _node_argv(config, node))
            for node in config.cluster.cluster.node_ids
        }
        _start_all(cluster.nodes, nodes, ready_timeout_s)
        devices = {
            spec.name: (f"device-{spec.name}", _device_argv(config, spec, cluster))
            for spec in config.devices
        }
        _start_all(cluster.devices, devices, ready_timeout_s)
    except BaseException:
        cluster.stop()
        raise
    log.info("launcher.ready", nodes=len(cluster.nodes), devices=len(cluster.devices))
    return cluster


# ============================ command line ============================
def _arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    """Read the command line; argparse exits with 2 if it is wrong."""
    parser = argparse.ArgumentParser(
        prog="python -m source.composition.launcher",
        description="Start every node, and the given devices, as local processes.",
    )
    parser.add_argument(
        "--config", default=str(DEFAULT_CONFIG), help="the cluster's configuration"
    )
    parser.add_argument(
        "--device",
        action="append",
        default=[],
        help="a device to start as well (repeat it for several)",
    )
    parser.add_argument(
        "--fast-kdf",
        action="store_true",
        help="the --device ones protect their key with the minimum cost (tests only)",
    )
    parser.add_argument(
        "--ready-timeout-s",
        type=float,
        default=DEFAULT_READY_TIMEOUT_S,
        help="how long each group of processes has to say READY",
    )
    return parser.parse_args(argv)


def run(
    argv: Sequence[str] | None, stop: threading.Event, out: TextIO = sys.stdout
) -> int:
    """Start everything, wait until ``stop`` is set, stop it. Returns the exit code."""
    # 1. Arguments and configuration: anything wrong is a usage error (2).
    args = _arguments(argv)
    try:
        config = load_launch_config(args.config, args.device, fast_kdf=args.fast_kdf)
    except ConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE

    # 2. The launcher's own log: ``<log_dir>/launcher.jsonl``.
    configure_logging(process="launcher", log_dir=config.cluster.log_dir)

    # 3. Start every process; if one cannot, the rest are already stopped.
    try:
        cluster = launch(config, ready_timeout_s=args.ready_timeout_s)
    except (LaunchError, OSError) as exc:
        log.error("launcher.start_failed", error=str(exc))
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_CANNOT_START

    # 4. Say what answers where, and wait. Leaving the ``with`` block stops
    #    every process, also after an error.
    with cluster:
        for line in cluster.ready_lines():
            print(line, file=out)
        nodes, devices = len(cluster.nodes), len(cluster.devices)
        print(f"READY nodes={nodes} devices={devices}", file=out, flush=True)
        stop.wait()
        print("STOPPING", file=out, flush=True)
    log.info("launcher.stopped")
    print("STOPPED", file=out, flush=True)
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    """Program entry: ``run`` until SIGTERM or SIGINT."""
    stop = threading.Event()

    def request_stop(_signum: int, _frame: object) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    return run(argv, stop)


if __name__ == "__main__":
    sys.exit(main())
