"""Where a running device's control port is: a small file next to its store.

A device and its interface (CLI, web) are different processes, and the
control port listens on a free port of ``127.0.0.1``. So the device writes
that address to ``<devices_dir>/<device>.control``, next to ``<device>.db``,
and the interface reads it: ``--device alice`` is all it needs.

Many devices can run on one machine, each on its own free port, without
being listed anywhere. In Docker the interface runs inside the device's
container (``docker exec``) and reads the same file.

The file holds the endpoint and a newline (``127.0.0.1:41873``). It is
written whole (a temporary file renamed over it), so a reader never sees half
of it, and removed when the device stops cleanly. A device that died leaves
it behind: whoever reads it finds nobody answering there, and ``is_running``
tells the two apart.
"""

from __future__ import annotations

import contextlib
import os
from pathlib import Path

from source.adapters.cli.client_api import ClientUnavailableError
from source.adapters.system.net.tcp_remote_client import ControlError, TcpRemoteClient
from source.domain.endpoint import Endpoint

__all__ = [
    "control_file",
    "device_answers",
    "is_running",
    "read_control_file",
    "remove_control_file",
    "write_control_file",
]

SUFFIX = ".control"

RUNNING_CHECK_MS = 1_000
"""How long to wait for the control port of a device that may be running."""


def control_file(devices_dir: Path, device: str) -> Path:
    """The control file of ``device``, in the folder of every device's files."""
    return devices_dir / f"{device}{SUFFIX}"


def write_control_file(path: Path, endpoint: Endpoint) -> None:
    """Write ``endpoint`` to ``path`` whole, creating its folder if needed.

    Raises:
        OSError: the file cannot be written.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp")
    temporary.write_text(f"{endpoint}\n", encoding="utf-8")
    os.replace(temporary, path)


def read_control_file(path: Path) -> Endpoint | None:
    """The endpoint written in ``path``; None if there is no file or it is not one."""
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    try:
        return Endpoint.parse(text.removesuffix("\n"))
    except ValueError:
        return None


def remove_control_file(path: Path, endpoint: Endpoint) -> None:
    """Remove ``path`` if it still holds ``endpoint``; another one is left alone."""
    if read_control_file(path) == endpoint:
        with contextlib.suppress(FileNotFoundError):
            path.unlink()


def device_answers(endpoint: Endpoint) -> bool:
    """Does a device answer at the control port ``endpoint``?"""
    # Ask the cheapest question there is, and wait only a little.
    with TcpRemoteClient(endpoint, timeout_ms=RUNNING_CHECK_MS) as client:
        try:
            client.logged_in()
        except (ClientUnavailableError, ControlError):
            # Nobody answers, or something that is not a device.
            return False
    return True


def is_running(path: Path) -> bool:
    """Does a device answer at the control port written in ``path``?

    False if there is no file, or if nobody answers there: then the file was
    left by a device that died.
    """
    endpoint = read_control_file(path)
    return endpoint is not None and device_answers(endpoint)
