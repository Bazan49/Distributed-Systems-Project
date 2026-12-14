"""Read ``config/cluster.json`` for the processes of phase 2 (without Ray).

The file is shared with the launcher. What a node and a device need from it:

==============  =========  ===================================================
Key             Required   Meaning
==============  =========  ===================================================
``version``     yes        Version of the list of nodes.
``nodes``       yes        ``[{"id": "node-1", "address": "host:port"}, ...]``.
``seeds``       yes        Nodes a new client asks for the list.
``data_dir``    no         Folder of the data, relative to the file
                           (default ``data``). Each node keeps its databases
                           in ``<data_dir>/nodes/<node-id>/``, and each device
                           its own in ``<data_dir>/devices/``.
``log_dir``     no         Folder of the logs, relative to the file (default:
                           ``P08_LOG_DIR``, else ``logs``).
==============  =========  ===================================================

``clients`` (the devices to start) is read by the launcher
(``launcher.py``). Other keys (``namespace``, ``ray_address``...) belong to
the Ray launcher and are not read here. ``version``, ``nodes`` and ``seeds``
are checked by the domain's ``parse_cluster_map``: the same rules a client
applies to the list a seed sends.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from source.domain.canonical import FormatError
from source.domain.cluster import ClusterMap, parse_cluster_map

DEFAULT_CONFIG = Path("config") / "cluster.json"
DEFAULT_DATA_DIR = "data"


class ConfigError(ValueError):
    """The configuration cannot be used; the message says why."""


@dataclass(frozen=True)
class ClusterConfig:
    cluster: ClusterMap
    data_dir: Path  # absolute
    log_dir: Path | None = None  # absolute; None: P08_LOG_DIR, else ./logs

    def node_dir(self) -> Path:
        """Parent folder of every node's own folder."""
        return self.data_dir / "nodes"

    def devices_dir(self) -> Path:
        """Folder of every device's files."""
        return self.data_dir / "devices"


def _folder(raw: dict[str, Any], key: str, base_dir: Path) -> Path | None:
    """The folder under ``key``, relative to ``base_dir``; None if it is not set.

    Raises:
        ConfigError: the value is not a non-empty string.
    """
    if key not in raw:
        return None
    value = raw[key]
    if not isinstance(value, str) or not value:
        raise ConfigError(f"{key} must be a non-empty string")
    path = Path(value)
    return path if path.is_absolute() else base_dir / path


def parse_cluster_config(raw: Any, base_dir: Path) -> ClusterConfig:
    """Validate a decoded configuration; relative folders hang from ``base_dir``.

    Raises:
        ConfigError: with a message that says what is wrong.
    """
    if not isinstance(raw, dict):
        raise ConfigError("the configuration must be a JSON object")
    missing = [key for key in ("version", "nodes", "seeds") if key not in raw]
    if missing:
        raise ConfigError(f"missing keys: {', '.join(missing)}")
    try:
        cluster = parse_cluster_map({k: raw[k] for k in ("version", "nodes", "seeds")})
    except FormatError as exc:
        raise ConfigError(str(exc)) from exc
    data_dir = _folder(raw, "data_dir", base_dir) or base_dir / DEFAULT_DATA_DIR
    return ClusterConfig(cluster, data_dir, _folder(raw, "log_dir", base_dir))


def read_config_file(path: str | Path) -> Any:
    """The decoded JSON of a configuration file, not validated yet.

    Raises:
        ConfigError: the file cannot be read or is not JSON.
    """
    path = Path(path)
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ConfigError(f"cannot read {path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ConfigError(f"{path} is not valid JSON: {exc}") from exc


def load_cluster_config(path: str | Path = DEFAULT_CONFIG) -> ClusterConfig:
    """Read and validate a configuration file.

    Raises:
        ConfigError: the file cannot be read, is not JSON, or is not valid.
    """
    path = Path(path)
    return parse_cluster_config(read_config_file(path), path.resolve().parent)
