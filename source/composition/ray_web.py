"""Open the graphical interface of one device, in the browser.

Like ``source.composition.ray_cli``, but the interface is a local web page::

    python -m source.composition.ray_launcher                          # terminal 1
    python -m source.composition.ray_web --device alice --port 8001  # terminal 2
    # then open http://127.0.0.1:8001

It joins the running Ray cluster, starts the device's actor (or finds it, if
the terminal interface already started it) and serves its web interface. It
only listens on 127.0.0.1: the page is for the user of this machine.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from dataclasses import dataclass

import ray
from aiohttp import web

from source.adapters.system.ray.ray_gateway import DiscoveryError, RayNodeGateway
from source.adapters.system.ray.remote_client import RemoteClient
from source.adapters.web.server import create_app
from source.composition.client import ClientSettings
from source.composition.logging_setup import configure_logging
from source.composition.ray_cli import DEFAULT_RAY_ADDRESS, CliOptions
from source.composition.ray_cli import parse_args as parse_cli_args
from source.composition.ray_network import start_ray_client

HOST = "127.0.0.1"
DEFAULT_PORT = 8000


@dataclass(frozen=True)
class WebOptions:
    client: CliOptions  # the same options as the terminal interface
    port: int


def parse_args(argv: Sequence[str] | None = None) -> WebOptions:
    """Read the command line: the terminal interface's options plus ``--port``."""
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    known, rest = parser.parse_known_args(argv)
    if not 1 <= known.port <= 65535:
        parser.error("--port: a number from 1 to 65535")
    return WebOptions(client=parse_cli_args(rest), port=known.port)


def main(argv: Sequence[str] | None = None) -> int:  # pragma: no cover - needs Ray
    options = parse_args(argv)
    client = options.client
    configure_logging(process=f"web-{client.device}", log_dir=client.log_dir)
    try:
        ray.init(
            address=client.address or DEFAULT_RAY_ADDRESS,
            namespace=client.namespace,
            log_to_driver=False,
        )
    except ConnectionError:
        print(
            "No encuentro el clúster de Ray. Arranca antes el sistema:\n"
            "  python -m source.composition.ray_launcher",
            file=sys.stderr,
        )
        return 2
    try:
        try:
            RayNodeGateway.from_seeds(list(client.seeds), client.namespace)
        except DiscoveryError:
            print(
                "Ningún nodo inicial responde. ¿Está el lanzador en marcha?",
                file=sys.stderr,
            )
            return 2
        handle = start_ray_client(
            client.device,
            [s.value for s in client.seeds],
            namespace=client.namespace,
            settings=ClientSettings(data_dir=client.data_dir, kdf=client.kdf),
            log_dir=client.log_dir,
        )
        print(f"Interfaz de «{client.device}»: http://{HOST}:{options.port}")
        web.run_app(
            create_app(RemoteClient(handle)),
            host=HOST,
            port=options.port,
            print=None,
        )
    finally:
        ray.shutdown()
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
