"""The Docker image, checked without Docker: its files, its entry point, its config.

The automated tests never need Docker. What can break the image is checked
here with the same pieces it is made of: the entry point is run as a local
process, with Ray hidden as it is in the image, and the files the Dockerfile
copies are checked against ``.dockerignore``.
"""

from __future__ import annotations

import fnmatch
import os
import select
import signal
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from source.composition.cluster_config import load_cluster_config
from source.domain.endpoint import Endpoint
from tests.support.local_cluster import write_cluster_config

ROOT = Path(__file__).resolve().parents[2]
DOCKERFILE = ROOT / "deploy" / "Dockerfile"
ENTRYPOINT = ROOT / "deploy" / "entrypoint.sh"
DOCKERIGNORE = ROOT / ".dockerignore"
NODE_PORT = 7000
CONTAINER = "dev-alice"


# =============================== the config ===============================
def test_the_docker_config_names_each_node_by_its_container() -> None:
    docker = load_cluster_config(ROOT / "config" / "docker.json")
    local = load_cluster_config(ROOT / "config" / "cluster.json")
    assert docker.cluster.node_ids == local.cluster.node_ids
    assert docker.cluster.seeds == local.cluster.seeds
    for node in docker.cluster.node_ids:
        assert docker.cluster.address_of(node) == Endpoint(str(node), NODE_PORT)
    assert docker.data_dir == Path("/data")
    assert docker.log_dir == Path("/data/logs")


# ============================ what goes inside ============================
def ignore_rules() -> list[tuple[bool, str]]:
    """``(included, pattern)`` for each line of ``.dockerignore``, in order."""
    rules = []
    for line in DOCKERIGNORE.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        included = line.startswith("!")
        rules.append((included, line.removeprefix("!").rstrip("/")))
    return rules


def sent_to_docker(path: str) -> bool:
    """Whether ``path`` reaches the build: the last rule matching it decides."""
    sent = True
    for included, pattern in ignore_rules():
        if (
            path == pattern
            or path.startswith(pattern + "/")
            or fnmatch.fnmatch(path, pattern)
        ):
            sent = included
    return sent


def copied_files() -> list[str]:
    """The sources of every ``COPY`` of the Dockerfile."""
    sources: list[str] = []
    for line in DOCKERFILE.read_text(encoding="utf-8").splitlines():
        words = line.split()
        if words[:1] != ["COPY"]:
            continue
        paths = [word for word in words[1:] if not word.startswith("--")]
        sources.extend(path.rstrip("/") for path in paths[:-1])
    return sources


def test_every_file_the_dockerfile_copies_is_sent_to_docker() -> None:
    copied = copied_files()
    assert copied == [
        "pyproject.toml",
        "source",
        "config/docker.json",
        "deploy/entrypoint.sh",
    ]
    for path in copied:
        assert (ROOT / path).exists(), path
        assert sent_to_docker(path), path
    assert sent_to_docker("source/composition/node_main.py")


@pytest.mark.parametrize(
    "path",
    [
        ".env",
        "data/cluster/nodes/node-1/mailbox.db",
        "logs/node-1.jsonl",
        ".venv/bin/python",
        ".git/HEAD",
        "tests/conftest.py",
        "config/cluster.json",
        "source/__pycache__/x.pyc",
        "source/domain/__pycache__/quorum.cpython-312.pyc",
    ],
)
def test_nothing_else_reaches_the_image(path: str) -> None:
    assert not sent_to_docker(path)


@pytest.mark.skipif(
    sys.version_info < (3, 11), reason="tomllib, as in the image's Python 3.12"
)
def test_the_image_installs_the_dependencies_of_pyproject_but_ray() -> None:
    """Runs the Dockerfile's own command that writes requirements.txt."""
    line = next(
        line
        for line in DOCKERFILE.read_text(encoding="utf-8").splitlines()
        if line.startswith("RUN python -c")
    )
    code = line.split('"')[1]
    done = subprocess.run(  # noqa: S603 - the Dockerfile's own command
        [sys.executable, "-c", code],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    installed = done.stdout.splitlines()
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert "pynacl==1.6.2" in installed
    for dep in installed:
        assert f'"{dep}"' in pyproject
        assert not dep.startswith("ray")


# ============================ the entry point ============================
@pytest.fixture
def without_ray(tmp_path: Path) -> dict[str, str]:
    """An environment like the image's: ``import ray`` fails.

    The entry point calls ``python``: the one of this test comes first. Its
    host name is ``CONTAINER``, as ``docker run --hostname`` would give it:
    this machine's own may not be a valid DNS name.
    """
    fake = tmp_path / "no-ray" / "ray"
    fake.mkdir(parents=True)
    (fake / "__init__.py").write_text(
        'raise ImportError("ray is not in the image")\n', encoding="utf-8"
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    uname = bin_dir / "uname"
    uname.write_text(f"#!/bin/sh\necho {CONTAINER}\n", encoding="utf-8")
    uname.chmod(0o755)
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(fake.parent), str(ROOT)])
    env["PATH"] = os.pathsep.join(
        [str(bin_dir), str(Path(sys.executable).parent), env["PATH"]]
    )
    return env


class Started:
    """``deploy/entrypoint.sh <args>`` in its own process."""

    def __init__(self, env: dict[str, str], *args: str) -> None:
        self.process = subprocess.Popen(  # noqa: S603 - our own script
            ["/bin/sh", str(ENTRYPOINT), *args],
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def ready_line(self, timeout_s: float = 15) -> str:
        assert self.process.stdout is not None
        ready, _, _ = select.select([self.process.stdout], [], [], timeout_s)
        if not ready:
            self.process.kill()
            _, err = self.process.communicate()
            pytest.fail(f"no READY in time; stderr:\n{err}")
        return self.process.stdout.readline().strip()

    def stop(self) -> int:
        """SIGTERM, as ``docker stop`` sends: the program itself gets it."""
        self.process.send_signal(signal.SIGTERM)
        code = self.process.wait(timeout=10)
        for stream in (self.process.stdout, self.process.stderr):
            if stream is not None:
                stream.close()
        return code


@pytest.fixture
def started() -> Iterator[list[Started]]:
    processes: list[Started] = []
    yield processes
    for one in processes:
        if one.process.poll() is None:
            one.process.kill()
            one.stop()


def test_the_entry_point_starts_a_node_and_a_device_without_ray(
    tmp_path: Path, without_ray: dict[str, str], started: list[Started]
) -> None:
    """The image's two roles start and stop cleanly with no Ray installed."""
    config = write_cluster_config(tmp_path, nodes=1)
    cluster = load_cluster_config(config).cluster
    port = cluster.address_of(cluster.node_ids[0]).port

    node = Started(without_ray, "node", "--node", "node-1", "--config", str(config))
    started.append(node)
    assert node.ready_line() == f"READY node-1 0.0.0.0:{port}"

    device = Started(
        without_ray,
        "device",
        "--device",
        "alice",
        "--config",
        str(config),
        "--fast-kdf",
    )
    started.append(device)
    assert device.ready_line().startswith("READY alice control=127.0.0.1:")

    assert device.stop() == 0
    assert node.stop() == 0


def test_the_options_after_the_role_win(
    tmp_path: Path, without_ray: dict[str, str], started: list[Started]
) -> None:
    config = write_cluster_config(tmp_path, nodes=1)
    node = Started(
        without_ray,
        "node",
        "--node",
        "node-1",
        "--config",
        str(config),
        "--bind",
        "127.0.0.1",
    )
    started.append(node)
    assert node.ready_line().startswith("READY node-1 127.0.0.1:")
    assert node.stop() == 0


def test_any_other_command_runs_as_it_is(without_ray: dict[str, str]) -> None:
    done = subprocess.run(  # noqa: S603 - our own script
        ["/bin/sh", str(ENTRYPOINT), "python", "-c", "print('as it is')"],
        cwd=ROOT,
        env=without_ray,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    assert done.stdout == "as it is\n"


@pytest.mark.parametrize("args", [[], ["--help"], ["-h"]])
def test_without_a_role_it_says_how_to_use_it(
    args: list[str], without_ray: dict[str, str]
) -> None:
    done = subprocess.run(  # noqa: S603 - our own script
        ["/bin/sh", str(ENTRYPOINT), *args],
        cwd=ROOT,
        env=without_ray,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    assert done.stdout.startswith("Entry point of the image")
    assert "node --node node-1" in done.stdout
    assert "#" not in done.stdout
