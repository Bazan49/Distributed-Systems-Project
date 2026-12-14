"""What every experiment shares: a real cluster, its devices, timing and the record.

Each experiment script:

1. starts a cluster of service nodes with the launcher, in a namespace of its
   own, and turns devices on as client actors (each one a Ray process);
2. drives them through ``RemoteClient``, exactly as the user interface does;
3. writes its evidence to ``experiments/results/<experiment>/``:

   * ``run.json``: parameters, seed, git commit, Ray and Python versions;
   * ``messages.csv``: one row per message sent, with its timing and outcome;
   * ``summary.json``: the aggregated metrics;
   * ``observed.md``: the measured part of the course's experiment record;
   * ``trace/``: the JSON Lines log of every process of the run.

The rest of the record, the prediction, the conclusion and the remaining
uncertainty, is written by hand in ``experiments/records/<experiment>.md``.

Nothing is hidden in the code: every knob is a command-line option and is
written to ``run.json``. The devices' databases live in a temporary folder
and are deleted at the end; only the evidence is kept.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import ray

from source.adapters.system.ray.remote_client import RemoteClient
from source.application.use_cases.client_app import EntryKind, Profile
from source.composition.client import ClientSettings, KdfStrength
from source.composition.ray_launcher import RunningCluster, launch, parse_config
from source.composition.ray_network import start_ray_client
from source.domain.contacts import ContactState
from source.domain.identifiers import UserId

RESULTS = Path(__file__).parent / "results"
PASSWORD = "experiment password"  # noqa: S105 - throwaway accounts of a test run
CALL_TIMEOUT_S = 60.0
WAIT_S = 120.0
HISTORY_LIMIT = 10_000
# What a run depends on: changes here make its result "dirty".
ROOT = Path(__file__).resolve().parent.parent
CODE_PATHS = ("source", "experiments/*.py", "pyproject.toml")
# Hand-written part of each record: prediction, conclusion, uncertainty.
RECORDS = Path(__file__).parent / "records"


# ---------------------------------------------------------------- the run


def base_parser(description: str) -> argparse.ArgumentParser:
    """The options every experiment has."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--nodes", type=int, default=3, help="service nodes")
    parser.add_argument("--seed", type=int, default=7, help="seed of the run")
    parser.add_argument(
        "--tick-ms", type=int, default=200, help="period of each device's loop"
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="results folder (default: results/<name>)",
    )
    return parser


def git_state() -> dict[str, Any]:
    """The commit that produced the result, and whether its code had local changes.

    Only what changes the outcome of a run counts: the system (``source/``),
    the experiments' own code (``experiments/*.py``) and the pinned
    dependencies (``pyproject.toml``). Anything else (tests, documentation,
    earlier results) does not make a run dirty. ``uncommitted`` lists the
    changes that do, as ``git status --short`` shows them.
    """

    def run(*args: str) -> str:
        try:
            done = subprocess.run(  # noqa: S603 - fixed command, no user input
                ["git", *args],  # noqa: S607 - git from PATH
                capture_output=True,
                text=True,
                check=False,
                cwd=ROOT,  # the paths in CODE_PATHS are relative to it
            )
        except OSError:
            return ""
        return done.stdout.rstrip()

    changes = [
        line
        for line in run("status", "--porcelain", "--", *CODE_PATHS).splitlines()
        if line
    ]
    return {
        "commit": run("rev-parse", "--short", "HEAD"),
        "dirty": bool(changes),
        "uncommitted": changes,
    }


@dataclass
class Run:
    """One execution of an experiment: where its evidence goes, and what it used."""

    name: str
    params: dict[str, Any]
    out: Path
    started: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    @classmethod
    def start(cls, name: str, args: argparse.Namespace) -> Run:
        params = {
            k: (str(v) if isinstance(v, Path) else v) for k, v in vars(args).items()
        }
        out = args.out if args.out is not None else RESULTS / name
        if out.exists():
            shutil.rmtree(out)
        out.mkdir(parents=True)
        run = cls(name=name, params=params, out=out)
        write_json(
            out / "run.json",
            {
                "experiment": name,
                "started_utc": run.started,
                "params": params,
                "git": git_state(),
                "ray": ray.__version__,
                "python": platform.python_version(),
                "platform": platform.platform(),
                "cpus": os.cpu_count(),
            },
        )
        return run


# ------------------------------------------------------------ the cluster


class Cluster:
    """Service nodes started by the launcher, plus the devices turned on here."""

    def __init__(self, run: Run, nodes: int, tick_ms: int) -> None:
        self._tmp = Path(tempfile.mkdtemp(prefix=f"p08-{run.name}-"))
        self.trace = run.out / "trace"
        namespace = f"exp-{run.name}-{os.getpid()}"
        config = parse_config(
            {
                "namespace": namespace,
                "data_dir": str(self._tmp / "data"),
                "log_dir": str(self.trace),
                "nodes": [f"node-{i}" for i in range(1, nodes + 1)],
                "clients": [],
            },
            self._tmp,
        )
        self.running: RunningCluster = launch(config)
        self.namespace = namespace
        self.seeds = [n.value for n in config.seeds]
        self._settings = ClientSettings(
            data_dir=config.devices_dir(), kdf=KdfStrength.FAST
        )
        self._tick_ms = tick_ms
        self._handles: list[Any] = []

    def device(self, name: str) -> RemoteClient:
        """Turn on the device ``name``: a client actor, reached like the interface does."""
        handle = start_ray_client(
            name,
            self.seeds,
            namespace=self.namespace,
            settings=self._settings,
            log_dir=self.trace,
            tick_interval_ms=self._tick_ms,
        )
        self._handles.append(handle)
        return RemoteClient(handle, timeout_s=CALL_TIMEOUT_S)

    def turn_off_devices(self) -> None:
        for handle in self._handles:
            ray.kill(handle, no_restart=True)
        self._handles.clear()

    def close(self) -> None:
        self.turn_off_devices()
        self.running.stop()
        ray.shutdown()
        shutil.rmtree(self._tmp, ignore_errors=True)


@contextmanager
def cluster(run: Run, args: argparse.Namespace) -> Iterator[Cluster]:
    made = Cluster(run, args.nodes, args.tick_ms)
    try:
        yield made
    finally:
        made.close()


# ------------------------------------------------------------- the users


def wait_until(
    condition: Callable[[], bool], what: str, timeout_s: float = WAIT_S
) -> float:
    """Poll ``condition``; return how long it took. Raise if it never held."""
    started = time.monotonic()
    while not condition():
        if time.monotonic() - started > timeout_s:
            raise TimeoutError(f"never happened: {what}")
        time.sleep(0.05)
    return time.monotonic() - started


def register(device: RemoteClient, alias: str) -> Profile:
    return device.register(alias, PASSWORD)


def befriend(a: RemoteClient, b: RemoteClient) -> tuple[Profile, Profile]:
    """Make ``a`` and ``b`` (already registered) active contacts of each other."""
    pa, pb = a.profile(), b.profile()
    a.add_contact(pb.link)
    wait_until(lambda: bool(b.pending_requests()), "the request arrives")
    b.accept(pa.user_id)
    wait_until(lambda: bool(a.contacts(ContactState.ACTIVE)), "the acceptance arrives")
    return pa, pb


def received_bodies(device: RemoteClient, sender: UserId) -> list[str]:
    """Texts ``device`` has from ``sender``, in the order its history shows them."""
    return [
        e.body
        for e in device.history(sender, HISTORY_LIMIT)
        if e.kind is EntryKind.RECEIVED
    ]


# --------------------------------------------------------------- numbers


def percentile(values: Sequence[float], q: float) -> float:
    """The ``q`` percentile (0-100), by nearest rank. ``nan`` if there are none."""
    if not values:
        return float("nan")
    ordered = sorted(values)
    rank = max(1, min(len(ordered), round(q / 100 * len(ordered) + 0.5)))
    return ordered[rank - 1]


def latency_summary(latencies_ms: Sequence[float]) -> dict[str, float]:
    return {
        "count": float(len(latencies_ms)),
        "p50_ms": round(percentile(latencies_ms, 50), 1),
        "p95_ms": round(percentile(latencies_ms, 95), 1),
        "max_ms": round(max(latencies_ms), 1) if latencies_ms else float("nan"),
        "mean_ms": round(sum(latencies_ms) / len(latencies_ms), 1)
        if latencies_ms
        else float("nan"),
    }


# ------------------------------------------------------------- evidence


def write_json(path: Path, data: Any) -> None:
    path.write_text(
        json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )


def write_csv(path: Path, rows: Iterable[dict[str, Any]]) -> None:
    rows = list(rows)
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def write_observed(run: Run, **fields: str) -> None:
    """The measured part of the course's experiment record, in ``observed.md``.

    It is rewritten on every run. The prediction, the conclusion and the
    remaining uncertainty are written by hand in ``records/<experiment>.md``,
    which no run touches.
    """
    titles = {
        "scenario": "Escenario",
        "workload": "Carga de trabajo",
        "configuration": "Configuración",
        "fault_trigger": "Disparador del fallo",
        "evidence": "Evidencia",
        "observed_result": "Resultado observado",
    }
    lines = [
        f"# Ejecución: {run.name}",
        "",
        f"Predicción y conclusión: `experiments/records/{run.name}.md`.",
        "",
    ]
    for key, title in titles.items():
        lines += [f"## {title}", "", fields.get(key, "—").strip(), ""]
    (run.out / "observed.md").write_text("\n".join(lines), encoding="utf-8")


def log(message: str) -> None:
    print(message, flush=True, file=sys.stderr)


# ------------------------------------------------------- concurrent sends


@dataclass(frozen=True)
class Sender:
    """One sending thread: who sends, to whom, and a label for the CSV."""

    name: str
    device: RemoteClient
    to: UserId
    group: str


def send_burst(
    senders: Sequence[Sender], messages: int, prefix: str
) -> tuple[list[dict[str, Any]], float]:
    """Every sender sends ``messages`` texts, all senders at the same time.

    Each sender is a thread that waits at a barrier and then sends its texts
    back to back, timing each call. Returns one row per message and the wall
    time of the whole burst (from the barrier to the last reply).
    """
    import threading

    barrier = threading.Barrier(len(senders) + 1)
    rows: list[dict[str, Any]] = []
    lock = threading.Lock()

    def work(sender: Sender) -> None:
        barrier.wait()
        for i in range(messages):
            body = f"{prefix}-{sender.name}-{i:04d}"
            started = time.perf_counter()
            outcome = sender.device.send(sender.to, body)
            elapsed_ms = (time.perf_counter() - started) * 1000
            with lock:
                rows.append(
                    {
                        "group": sender.group,
                        "sender": sender.name,
                        "index": i,
                        "body": body,
                        "started_s": round(started - t0, 4),
                        "latency_ms": round(elapsed_ms, 2),
                        "status": outcome.status.value,
                    }
                )

    threads = [threading.Thread(target=work, args=(s,)) for s in senders]
    for thread in threads:
        thread.start()
    barrier.wait()
    t0 = time.perf_counter()
    for thread in threads:
        thread.join()
    wall_s = time.perf_counter() - t0
    rows.sort(key=lambda r: (r["sender"], r["index"]))
    return rows, wall_s


def check_delivery(
    receiver: RemoteClient, sender_id: UserId, expected: Sequence[str]
) -> dict[str, Any]:
    """Wait until ``receiver`` has every expected text from ``sender_id``; check them.

    Returns whether all arrived, how many are duplicated, and whether they
    are in the order they were sent.
    """
    try:
        waited = wait_until(
            lambda: set(expected) <= set(received_bodies(receiver, sender_id)),
            "every message arrives",
        )
    except TimeoutError:
        waited = float("nan")
    got = [b for b in received_bodies(receiver, sender_id) if b in set(expected)]
    return {
        "expected": len(expected),
        "received": len(set(got)),
        "duplicates": len(got) - len(set(got)),
        "in_order": got == [b for b in expected if b in set(got)],
        "waited_s": round(waited, 2),
    }


def status_counts(rows: Iterable[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in rows:
        counts[row["status"]] = counts.get(row["status"], 0) + 1
    return counts
