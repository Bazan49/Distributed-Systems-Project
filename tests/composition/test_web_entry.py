"""``python -m source.composition.web``: the page of a device that runs apart."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from aiohttp import web as aiohttp_web
from aiohttp.test_utils import TestClient, TestServer

from source.composition import web
from source.composition.cli import EXIT_NOT_RUNNING, EXIT_OK
from source.composition.web import DEFAULT_PORT, HOST, main, parse_args
from tests.composition.conftest import PASSWORD, Devices


@pytest.fixture
def no_log_file(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """``main`` configures the process's log; here, only record how."""
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(web, "configure_logging", lambda **kwargs: calls.append(kwargs))
    return calls


# ============================ the command line ============================
def test_the_port_defaults_and_the_rest_is_the_terminal_interface(
    config_file: Path,
) -> None:
    options = parse_args(["--device", "alice", "--config", str(config_file)])
    assert options.port == DEFAULT_PORT
    assert options.client.device == "alice"


def test_the_port_can_be_chosen(config_file: Path) -> None:
    argv = ["--device", "bob", "--port", "8001", "--config", str(config_file)]
    assert parse_args(argv).port == 8001


@pytest.mark.parametrize("port", ["0", "70000"])
def test_a_port_out_of_range_is_refused(config_file: Path, port: str) -> None:
    with pytest.raises(SystemExit):
        parse_args(["--device", "alice", "--port", port, "--config", str(config_file)])


# ============================ reaching the device ============================
def test_without_a_device_it_says_how_to_start_one(
    config_file: Path,
    no_log_file: list[dict[str, Any]],
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    served: list[object] = []
    monkeypatch.setattr(aiohttp_web, "run_app", lambda *a, **k: served.append(a))
    code = main(["--device", "alice", "--config", str(config_file)])
    assert code == EXIT_NOT_RUNNING
    assert "device_main --device alice" in capsys.readouterr().err
    assert served == []  # no page without a device
    assert [call["process"] for call in no_log_file] == ["web-alice"]


def test_the_page_works_against_a_running_device(
    config_file: Path,
    devices: Devices,
    no_log_file: list[dict[str, Any]],
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    alice = devices("alice")
    answers: list[tuple[int, Any]] = []

    def run_app(
        app: aiohttp_web.Application, *, host: str, port: int, **_: Any
    ) -> None:
        """Instead of serving until Ctrl+C: one request, then return."""
        assert (host, port) == (HOST, 8001)

        async def create_account() -> tuple[int, Any]:
            async with TestClient(TestServer(app)) as http:
                response = await http.post(
                    "/api/account",
                    headers={"Content-Type": "application/json"},
                    data=json.dumps({"alias": "Alice", "password": PASSWORD}),
                )
                return response.status, await response.json()

        answers.append(asyncio.run(create_account()))

    monkeypatch.setattr(aiohttp_web, "run_app", run_app)
    argv = ["--device", "alice", "--port", "8001", "--config", str(config_file)]
    assert main(argv) == EXIT_OK

    assert "http://127.0.0.1:8001" in capsys.readouterr().out
    assert len(answers) == 1 and answers[0][0] == 201  # created
    assert alice.host.profile().alias.value == "Alice"  # created on the device
