"""Open the command-line interface of one running device (phase 2, without Ray).

    python -m source.composition.device_main --device alice   # terminal 1
    python -m source.composition.cli --device alice           # terminal 2

The interface and the device are separate processes. The interface only
connects: it never starts a device. If the device is not running, it says how
to start it and exits.

What it does:

1. Reads the configuration (``cluster_config.py``): only to know where the
   devices keep their files.
2. Configures this process's log: ``<log_dir>/cli-<device>.jsonl``.
3. Reads the device's control file, ``<data_dir>/devices/<device>.control``
   (``control_file.py``), and checks that the device answers there.
4. Runs the interface (``source.adapters.cli``) over the control port
   (``TcpRemoteClient``) until the user exits. If the device stops meanwhile,
   the interface says so and closes.

Exit codes: 0 normal; 2 bad arguments, or the device is not running.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

from source.adapters.cli.app import Cli
from source.adapters.cli.console import Console, TerminalConsole
from source.adapters.system.net.tcp_remote_client import TcpRemoteClient
from source.composition.client import valid_device_name
from source.composition.cluster_config import (
    DEFAULT_CONFIG,
    ConfigError,
    load_cluster_config,
)
from source.composition.control_file import (
    control_file,
    device_answers,
    read_control_file,
)
from source.composition.logging_setup import configure_logging

__all__ = [
    "EXIT_NOT_RUNNING",
    "EXIT_OK",
    "InterfaceOptions",
    "connect",
    "main",
    "parse_args",
    "run",
]

EXIT_OK = 0
EXIT_NOT_RUNNING = 2


@dataclass(frozen=True)
class InterfaceOptions:
    """What an interface needs to reach its device."""

    device: str
    control_file: Path  # where the device wrote its control port
    log_dir: Path | None


def parse_args(argv: Sequence[str] | None = None) -> InterfaceOptions:
    """Read the command line; argparse exits with 2 and a message if it is wrong."""
    parser = argparse.ArgumentParser(
        prog="python -m source.composition.cli",
        description="Open the interface of one running device.",
    )
    parser.add_argument("--device", required=True, help="device name, e.g. alice")
    parser.add_argument(
        "--config",
        default=str(DEFAULT_CONFIG),
        help=f"the cluster's configuration (default: {DEFAULT_CONFIG})",
    )
    args = parser.parse_args(argv)

    # 1. The name is a file name: check it before building a path with it.
    if not valid_device_name(args.device):
        parser.error(
            "--device: 1 to 32 lowercase letters, digits, '-' or '_', "
            "starting with a letter or digit"
        )
    # 2. The configuration only says where the devices keep their files.
    try:
        config = load_cluster_config(args.config)
    except ConfigError as exc:
        parser.error(f"--config: {exc}")
    return InterfaceOptions(
        device=args.device,
        control_file=control_file(config.devices_dir(), args.device),
        log_dir=config.log_dir,
    )


def connect(
    options: InterfaceOptions, err: TextIO | None = None
) -> TcpRemoteClient | None:
    """The device's client, or None after saying why it cannot be reached."""
    # 1. Where the device wrote its control port, and whether it answers
    #    there. No file, or nobody answering: the device is not running (a
    #    device that died leaves its file behind).
    endpoint = read_control_file(options.control_file)
    if endpoint is None or not device_answers(endpoint):
        print(
            f"El dispositivo «{options.device}» no está en marcha. Arráncalo antes:\n"
            f"  python -m source.composition.device_main --device {options.device}",
            file=err if err is not None else sys.stderr,
        )
        return None
    # 2. The client the interface uses, on that port.
    return TcpRemoteClient(endpoint)


def run(argv: Sequence[str] | None, console: Console) -> int:
    """Open the interface on ``console`` until the user exits. Returns the exit code."""
    # 1. The arguments (argparse exits with 2 if they are wrong).
    options = parse_args(argv)
    # 2. This process's log.
    configure_logging(
        process=f"cli-{options.device}", log_dir=options.log_dir, device=options.device
    )
    # 3. The device, or a message saying how to start it.
    client = connect(options)
    if client is None:
        return EXIT_NOT_RUNNING
    # 4. The interface, until the user exits or the device stops.
    with client:
        Cli(client, console, device=options.device).run()
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    """Program entry: the interface on this terminal."""
    return run(argv, TerminalConsole())


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
