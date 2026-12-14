"""Open the graphical interface of one running device, in the browser.

Like ``source.composition.cli``, but the interface is a local web page::

    python -m source.composition.device_main --device alice          # terminal 1
    python -m source.composition.web --device alice --port 8001      # terminal 2
    # then open http://127.0.0.1:8001

It only connects to the device, through its control file, and never starts
one. It only listens on 127.0.0.1: the page is for the user of this machine.

Exit codes: 0 normal; 2 bad arguments, or the device is not running.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from dataclasses import dataclass

from aiohttp import web

from source.adapters.web.server import create_app
from source.composition.cli import (
    EXIT_NOT_RUNNING,
    EXIT_OK,
    InterfaceOptions,
    connect,
)
from source.composition.cli import parse_args as parse_cli_args
from source.composition.logging_setup import configure_logging

__all__ = ["DEFAULT_PORT", "HOST", "WebOptions", "main", "parse_args"]

HOST = "127.0.0.1"
DEFAULT_PORT = 8000


@dataclass(frozen=True)
class WebOptions:
    """The terminal interface's options, plus the page's port."""

    client: InterfaceOptions
    port: int


def parse_args(argv: Sequence[str] | None = None) -> WebOptions:
    """Read the command line: the terminal interface's options plus ``--port``."""
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    known, rest = parser.parse_known_args(argv)
    if not 1 <= known.port <= 65535:
        parser.error("--port: a number from 1 to 65535")
    return WebOptions(client=parse_cli_args(rest), port=known.port)


def main(argv: Sequence[str] | None = None) -> int:
    """Serve the device's page until Ctrl+C. Returns the exit code."""
    # 1. The arguments (argparse exits with 2 if they are wrong).
    options = parse_args(argv)
    device = options.client.device
    # 2. This process's log.
    configure_logging(
        process=f"web-{device}", log_dir=options.client.log_dir, device=device
    )
    # 3. The device, or a message saying how to start it.
    client = connect(options.client)
    if client is None:
        return EXIT_NOT_RUNNING
    # 4. The page, until Ctrl+C. If the device stops meanwhile, the page says
    #    so on its next request.
    with client:
        print(f"Interfaz de «{device}»: http://{HOST}:{options.port}", flush=True)
        web.run_app(create_app(client), host=HOST, port=options.port, print=None)
    return EXIT_OK


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
