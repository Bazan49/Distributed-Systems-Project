"""Configure logging for one process: JSON Lines to ``<log_dir>/<process>.jsonl``.

Call ``configure_logging`` ONCE, at the start of every process
(``node_main``, ``device_main``, the interfaces)::

    configure_logging(process="node-1", node="node-1")

Nothing is written to the console: the console belongs to the users. Each
record is written and flushed at once, so the file can be followed live
(``tail -f logs/device-alice.jsonl``). Runs append to the same file, and
two fields of every event tell them apart:

* ``boot``: the boot number of the process, 1 the first time it starts with
  this log folder, then 2, 3... So a node restarted by Docker writes
  ``boot: 2`` and ``logview`` shows it as ``node-1#2``. The last one is kept
  in ``<log_dir>/<process>.boot``, next to the log: the folder is the one
  thing a process keeps across restarts in every setting (a Docker volume,
  or a local folder).
* ``run``: a random id of the run, unique even across log folders.

The folder comes from the argument, else from ``P08_LOG_DIR``, else
``logs`` in the current directory. The level comes from the argument, else
from ``P08_LOG_LEVEL``, else ``INFO``.
"""

from __future__ import annotations

import logging
import os
import re
import secrets
from pathlib import Path

from source.adapters.system.json_logs import JsonLinesFormatter
from source.application.observability import get_logger, set_process_context

__all__ = [
    "BOOT_SUFFIX",
    "DEFAULT_LOG_DIR",
    "DIR_ENV_VAR",
    "LEVELS",
    "LEVEL_ENV_VAR",
    "configure_logging",
]

DEFAULT_LOG_DIR = Path("logs")
LEVEL_ENV_VAR = "P08_LOG_LEVEL"
DIR_ENV_VAR = "P08_LOG_DIR"
LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")
BOOT_SUFFIX = ".boot"  # <log_dir>/<process>.boot keeps the last boot number

# Third-party loggers that would otherwise flood the file.
_QUIET = ("asyncio",)
_PROCESS_NAME = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}")

log = get_logger(__name__)


def configure_logging(
    *,
    process: str,
    log_dir: Path | None = None,
    level: str | None = None,
    **context: object,
) -> Path:
    """Send every log record of this process to ``<log_dir>/<process>.jsonl``.

    Replaces any handler configured before, so calling it again does not
    duplicate lines.

    Args:
        process: names the file and the ``process`` field (``node-2``,
            ``device-alice``...).
        log_dir: folder of the log files; created if missing.
            Defaults to ``P08_LOG_DIR``, else ``logs``.
        level: ``DEBUG``, ``INFO``, ``WARNING`` or ``ERROR``.
        context: extra fields for every event of the process, e.g.
            ``node="node-2"``.

    Returns:
        The path of the log file.

    Raises:
        ValueError: invalid ``process`` name or ``level``.
    """
    if not _PROCESS_NAME.fullmatch(process):
        raise ValueError("process must be lowercase letters, digits, '.', '-' or '_'")
    chosen = (level or os.environ.get(LEVEL_ENV_VAR) or "INFO").upper()
    if chosen not in LEVELS:
        raise ValueError(f"level must be one of {', '.join(LEVELS)}")

    folder = log_dir or Path(os.environ.get(DIR_ENV_VAR) or DEFAULT_LOG_DIR)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{process}.jsonl"
    handler = logging.FileHandler(path, mode="a", encoding="utf-8")
    handler.setFormatter(JsonLinesFormatter())

    root = logging.getLogger()
    for old in root.handlers[:]:
        root.removeHandler(old)
        old.close()
    root.addHandler(handler)
    root.setLevel(chosen)
    for name in _QUIET:
        logging.getLogger(name).setLevel(logging.WARNING)
    logging.captureWarnings(True)

    boot, unreadable = _next_boot(folder / f"{process}{BOOT_SUFFIX}")
    set_process_context(process=process, boot=boot, run=secrets.token_hex(4), **context)
    if unreadable:
        log.warning("logging.boot_unreadable", file=f"{process}{BOOT_SUFFIX}")
    log.info("logging.configured", log_level=chosen, file=str(path))
    return path


def _next_boot(path: Path) -> tuple[int, bool]:
    """Count one more boot in ``path``; return it and whether ``path`` was unreadable.

    A missing file is the first boot. A file that is not a boot number
    (damaged, edited by hand) starts again at 1, and the caller says so in
    the log. The new number replaces the file in one step (``os.replace``),
    so a crash while writing never leaves it half written.

    Raises:
        OSError: the folder cannot be written (like the log file itself).
    """
    try:
        text = path.read_text(encoding="ascii").strip()
    except FileNotFoundError:
        last, unreadable = 0, False
    except (OSError, UnicodeDecodeError):
        last, unreadable = 0, True
    else:
        last = int(text) if text.isdigit() else 0
        unreadable = not text.isdigit()
    boot = last + 1
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(f"{boot}\n", encoding="ascii")
    os.replace(temporary, path)
    return boot, unreadable
