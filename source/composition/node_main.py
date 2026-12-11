"""Start one service node as its own process (phase 2, without Ray).

    python -m source.composition.node_main --node node-1
    python -m source.composition.node_main --node node-2 --config config/cluster.json
    python -m source.composition.node_main --node node-1 --bind 0.0.0.0   # Docker

What it does:

1. Reads the configuration (``cluster_config.py``) and finds the node in the
   list of nodes. The port it listens on is the one of its address there,
   the one every client uses.
2. Configures this process's log: ``<log_dir>/<node-id>.jsonl``.
3. Opens the node's databases in ``<data_dir>/nodes/<node-id>/``. Started
   again over the same folder, the node finds every accepted envelope and
   record.
4. Listens on ``--bind`` (default: the host of its address; in Docker,
   ``0.0.0.0``), prints ``READY <node-id> <host>:<port>`` and answers until
   it gets SIGTERM or SIGINT (Ctrl+C). Then it closes cleanly.

Exit codes: 0 stopped cleanly; 1 it could not start (port in use, database
that cannot be opened...); 2 bad arguments or configuration.

Logs: ``node.listening`` (INFO, with ``address``) once it answers, and
``node.stopped`` (INFO) when it closes.
"""

from __future__ import annotations

import argparse
import signal
import sys
import threading
from collections.abc import Sequence
from typing import TextIO

from source.adapters.system.net.node_server import NodeServer
from source.adapters.system.service_node import ServiceNode
from source.application.observability import get_logger
from source.composition.cluster_config import (
    DEFAULT_CONFIG,
    ClusterConfig,
    ConfigError,
    load_cluster_config,
)
from source.composition.logging_setup import configure_logging
from source.domain.node_id import NodeId

log = get_logger(__name__)

EXIT_OK = 0
EXIT_CANNOT_START = 1
EXIT_USAGE = 2


def start_node(
    config: ClusterConfig, node: NodeId, bind: str | None = None
) -> NodeServer:
    """Open ``node``'s databases and serve it at the port of its address.

    Raises:
        ConfigError: ``node`` is not in the list of nodes.
        OSError: the port cannot be bound.
        StoreError: a database cannot be opened.
    """
    if node not in config.cluster.node_ids:
        known = ", ".join(n.value for n in config.cluster.node_ids)
        raise ConfigError(f"{node} is not in the list of nodes ({known})")
    address = config.cluster.address_of(node)
    others = [n for n in config.cluster.node_ids if n != node]
    service = ServiceNode(
        node.value, str(config.node_dir()), node_lister=lambda: list(others)
    )
    try:
        return NodeServer(service, config.cluster, bind or address.host, address.port)
    except BaseException:
        service.close()  # the port is taken: do not leave the databases open
        raise


def _arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m source.composition.node_main",
        description="Run one service node of the cluster.",
    )
    parser.add_argument("--node", required=True, help="the node's id, e.g. node-1")
    parser.add_argument(
        "--config", default=str(DEFAULT_CONFIG), help="the cluster's configuration"
    )
    parser.add_argument(
        "--bind",
        default=None,
        help="interface to listen on (default: the host of the node's address)",
    )
    return parser.parse_args(argv)


def run(
    argv: Sequence[str] | None, stop: threading.Event, out: TextIO = sys.stdout
) -> int:
    """Start the node, serve until ``stop`` is set, close it. Returns the exit code."""
    args = _arguments(argv)
    try:
        node = NodeId(args.node)
        config = load_cluster_config(args.config)
        if node not in config.cluster.node_ids:
            raise ConfigError(f"{node} is not in the list of nodes")
    except (ConfigError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    configure_logging(process=node.value, log_dir=config.log_dir, node=node.value)
    try:
        server = start_node(config, node, args.bind)
    except Exception as exc:  # port in use, database that cannot be opened...
        log.exception("node.start_failed", node=node)
        print(f"error: {node} cannot start: {exc}", file=sys.stderr)
        return EXIT_CANNOT_START
    with server:
        host, port = server.address
        log.info("node.listening", node=node, address=f"{host}:{port}")
        print(f"READY {node.value} {host}:{port}", file=out, flush=True)
        stop.wait()
    log.info("node.stopped", node=node)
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
