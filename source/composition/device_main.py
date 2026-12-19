"""Start one device as its own process (phase 2, without Ray).

    python -m source.composition.device_main --device alice
    python -m source.composition.device_main --device bob --config config/other.json
    python -m source.composition.device_main --device alice \\
        --bind 0.0.0.0 --advertise dev-alice                       # Docker
    python -m source.composition.device_main --device alice --fault-injection

A device is one account on one machine: its store, its client and its two
ports. Any name is a device; none has to be listed in the configuration.

What it does:

1. Reads the configuration (``cluster_config.py``) and configures this
   process's log: ``<log_dir>/device-<device>.jsonl``.
2. Asks the seeds for the list of nodes (``list_nodes``): any one live seed
   is enough.
3. Opens its store, ``<data_dir>/devices/<device>.db``, and builds its client
   (``ClientHost``: the client, its lock and its loop).
4. Opens the control port on a free port of ``127.0.0.1``, writes it to
   ``<data_dir>/devices/<device>.control`` for the interfaces
   (``control_file.py``), prints ``READY <device> control=<host>:<port>`` and
   runs until it gets SIGTERM or SIGINT (Ctrl+C). Then it closes cleanly and
   removes the file.

The direct path opens on each login, on a free port of ``--bind``, and is
announced in the presence with the host ``--advertise`` (``tcp_network.py``).

With ``--fault-injection`` (tests and experiments only), every call of the
device first asks the rules in ``<data_dir>/devices/<device>.faults``, read
again whenever that file changes: they block, delay or drop the calls to
some addresses (``fault_hooks.py``). Without the option the file is
never read, whatever it says.

A device whose control file answers is already running: a second one does
not start, since two processes must not share one store. A file nobody
answers at was left by a device that died, and is written over.

Exit codes: 0 stopped cleanly; 1 it could not start (no seed answered, already
running, store that cannot be opened...); 2 bad arguments or configuration.

Logs: ``device.started`` (INFO, with ``control``) once it answers, and
``device.stopped`` (INFO) when it closes.
"""

from __future__ import annotations

import argparse
import signal
import sys
import threading
from collections.abc import Sequence
from contextlib import ExitStack
from pathlib import Path
from typing import TextIO

from source.adapters.system.client_host import DEFAULT_TICK_INTERVAL_MS, ClientHost
from source.adapters.system.clock import SystemClock
from source.adapters.system.net.control_server import ControlServer
from source.adapters.system.net.fault_hooks import FaultHooks, faults_file
from source.adapters.system.net.rpc import RpcClient
from source.adapters.system.net.tcp_gateway import TcpNodeGateway
from source.adapters.system.net.tcp_peer_transport import check_hosts
from source.adapters.system.sqlite.sqlite_local_store import SqliteLocalStore
from source.application.observability import get_logger
from source.application.use_cases.client_app import ClientApp
from source.composition.client import (
    ClientSettings,
    KdfStrength,
    build_client,
    make_crypto,
    valid_device_name,
)
from source.composition.cluster_config import (
    DEFAULT_CONFIG,
    ClusterConfig,
    ConfigError,
    load_cluster_config,
)
from source.composition.control_file import (
    control_file,
    is_running,
    remove_control_file,
    write_control_file,
)
from source.composition.logging_setup import configure_logging
from source.composition.tcp_network import TcpNetwork
from source.domain.cluster import ClusterMap
from source.domain.endpoint import Endpoint

__all__ = [
    "EXIT_CANNOT_START",
    "EXIT_OK",
    "EXIT_USAGE",
    "AlreadyRunningError",
    "Device",
    "main",
    "run",
    "start_device",
]

log = get_logger(__name__)

EXIT_OK = 0
EXIT_CANNOT_START = 1
EXIT_USAGE = 2


class AlreadyRunningError(Exception):
    """The device is already running: its control port answers."""


class Device:
    """A running device: its client, its control port and its control file.

    Built by ``start_device``. ``close`` stops it: the interfaces first, then
    the client (which goes offline), then its connections and its store.
    """

    def __init__(
        self,
        name: str,
        host: ClientHost,
        control: ControlServer,
        gateway: TcpNodeGateway,
        rpc: RpcClient,
        store: SqliteLocalStore,
        control_path: Path,
    ) -> None:
        self.name = name
        self.host = host
        self._control = control
        self._gateway = gateway
        self._rpc = rpc
        self._store = store
        self._control_path = control_path
        self._closed = False

    @property
    def control(self) -> Endpoint:
        """Where the interfaces connect (also written in the control file)."""
        return self._control.endpoint

    @property
    def cluster(self) -> ClusterMap:
        """The list of nodes the seeds gave."""
        return self._gateway.cluster

    def __enter__(self) -> Device:
        """Use the device in a ``with`` block."""
        return self

    def __exit__(self, *_: object) -> None:
        """Stop the device when the ``with`` block ends, even after an error."""
        self.close()

    def close(self) -> None:
        """Stop the device and remove its control file. Idempotent."""
        # 1. Closing twice does nothing.
        if self._closed:
            return
        self._closed = True
        # 2. Remember the control address before closing it: the file is
        #    removed only if it still holds this one.
        endpoint = self.control
        # 3. Close the control port: no more calls from the interfaces.
        self._control.close()
        # 4. Stop the client: its loop ends, and logging out stops the
        #    direct path.
        self.host.close()
        # 5. Close the connections to the nodes and to other devices.
        self._rpc.close()
        # 6. Close the store, now that nobody uses it.
        self._store.close()
        # 7. Remove the control file, unless a newer device wrote its own.
        remove_control_file(self._control_path, endpoint)


def start_device(
    config: ClusterConfig,
    device: str,
    *,
    kdf: KdfStrength = KdfStrength.SECURE,
    bind: str = "127.0.0.1",
    advertise: str | None = None,
    tick_interval_ms: int | None = DEFAULT_TICK_INTERVAL_MS,
    fault_injection: bool = False,
) -> Device:
    """Find the nodes, build the client of ``device`` and open its control port.

    ``fault_injection``: obey the rules of ``faults_file(devices_dir, device)``
    in every call (``fault_hooks.py``). Off by default.

    Raises:
        ValueError: ``device`` is not a valid name, or ``bind`` and
            ``advertise`` cannot be used for the direct path.
        AlreadyRunningError: the device is already running.
        DiscoveryError: no seed gave the list of nodes.
        StoreError: the store cannot be opened.
        OSError: the control file cannot be written.
    """
    # 1. Check the arguments before opening anything.
    if not valid_device_name(device):
        raise ValueError(
            "a device name is 1 to 32 lowercase letters, digits, '-' or '_', "
            "starting with a letter or digit"
        )
    check_hosts(bind, advertise)

    # 2. Two processes must not share one store: refuse if this device's
    #    control file answers.
    devices_dir = config.devices_dir()
    control_path = control_file(devices_dir, device)
    if is_running(control_path):
        raise AlreadyRunningError(f"device {device} is already running")

    # Each step registers how to close what it opened: if a later step
    # fails, ``opened`` closes them all, in reverse order.
    with ExitStack() as opened:
        # 3. ONE RPC client for the whole device: the nodes and the other
        #    devices. So the rules of fault injection, if on, reach every call.
        faults = None
        if fault_injection:
            faults = FaultHooks(faults_file(devices_dir, device))
            log.warning("fault.injection_on", device=device, file=str(faults.path))
        rpc = RpcClient(faults)
        opened.callback(rpc.close)

        # 4. Ask the seeds for the list of nodes (``list_nodes``).
        cluster = config.cluster
        gateway = TcpNodeGateway.from_seeds(
            [(seed, cluster.address_of(seed)) for seed in cluster.seeds], client=rpc
        )

        # 5. Open this device's store.
        store = SqliteLocalStore(devices_dir / f"{device}.db")
        opened.callback(store.close)
        settings = ClientSettings(kdf=kdf)  # the store is opened above

        def make_app(lock: threading.RLock) -> ClientApp:
            """Build the client; ``lock`` is the host's, which guards the transport."""
            return build_client(
                network=TcpNetwork(gateway, rpc, lock, bind, advertise),
                store=store,
                crypto=make_crypto(kdf),
                clock=SystemClock(),
                settings=settings,
            )

        # 6. Build the client; ``ClientHost`` calls ``make_app`` with its lock
        #    and starts its loop.
        host = ClientHost(make_app, tick_interval_ms)
        opened.callback(host.close)

        # 7. Open the control port, on a free port of 127.0.0.1.
        control = ControlServer(host)
        opened.callback(control.close)

        # 8. Tell the interfaces where it is.
        write_control_file(control_path, control.endpoint)

        # 9. All went well: nothing is closed here; from now on the device
        #    closes everything.
        opened.pop_all()
    return Device(device, host, control, gateway, rpc, store, control_path)


def _arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    """Read the command line; argparse exits with 2 if it is wrong."""
    parser = argparse.ArgumentParser(
        prog="python -m source.composition.device_main",
        description="Run one device: its client, its control port and its direct path.",
    )
    parser.add_argument("--device", required=True, help="the device's name, e.g. alice")
    parser.add_argument(
        "--config", default=str(DEFAULT_CONFIG), help="the cluster's configuration"
    )
    parser.add_argument(
        "--bind",
        default="127.0.0.1",
        help="interface the direct path listens on (in Docker: 0.0.0.0)",
    )
    parser.add_argument(
        "--advertise",
        default=None,
        help="host the other devices use to reach this one (in Docker: the "
        "container's name); default: --bind",
    )
    parser.add_argument(
        "--fault-injection",
        action="store_true",
        help="obey the fault rules of <data_dir>/devices/<device>.faults "
        "(tests and experiments only)",
    )
    parser.add_argument(
        "--fast-kdf",
        action="store_true",
        help="protect the private key with the minimum cost (tests only)",
    )
    return parser.parse_args(argv)


def run(
    argv: Sequence[str] | None, stop: threading.Event, out: TextIO = sys.stdout
) -> int:
    """Start the device, serve until ``stop`` is set, close it. Returns the exit code."""
    # 1. Read the arguments and the configuration. Anything wrong here is a
    #    usage error (2), found before touching anything.
    args = _arguments(argv)
    try:
        if not valid_device_name(args.device):
            raise ValueError(f"{args.device!r} is not a valid device name")
        check_hosts(args.bind, args.advertise)
        config = load_cluster_config(args.config)
    except (ConfigError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE

    # 2. This process's log: ``<log_dir>/device-<device>.jsonl``.
    configure_logging(
        process=f"device-{args.device}", log_dir=config.log_dir, device=args.device
    )

    # 3. Start the device. If it cannot (no seed answered, already running,
    #    store...), say why and exit with 1.
    try:
        device = start_device(
            config,
            args.device,
            kdf=KdfStrength.FAST if args.fast_kdf else KdfStrength.SECURE,
            bind=args.bind,
            advertise=args.advertise,
            fault_injection=args.fault_injection,
        )
    except Exception as exc:  # no seed answered, already running, store...
        log.exception("device.start_failed", device=args.device)
        print(f"error: device {args.device} cannot start: {exc}", file=sys.stderr)
        return EXIT_CANNOT_START
    # 4. Say it is ready, and serve until told to stop. Leaving the ``with``
    #    block closes the device, also after an error.
    with device:
        log.info("device.started", device=args.device, control=str(device.control))
        print(f"READY {args.device} control={device.control}", file=out, flush=True)
        stop.wait()

    # 5. Closed cleanly.
    log.info("device.stopped", device=args.device)
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    """Program entry: ``run`` until SIGTERM or SIGINT."""
    # 1. ``stop`` is the signal ``run`` waits for.
    stop = threading.Event()

    def request_stop(_signum: int, _frame: object) -> None:
        stop.set()

    # 2. SIGTERM (``kill``, ``docker stop``) and SIGINT (Ctrl+C) set it.
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    # 3. Run the device until then.
    return run(argv, stop)


if __name__ == "__main__":
    sys.exit(main())
