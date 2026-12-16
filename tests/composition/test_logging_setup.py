"""Tests for configure_logging: where the log goes, and that it can be read live."""

from __future__ import annotations

import json
import logging
import pickle
from pathlib import Path

import pytest

from source.application.observability import get_logger, log_context
from source.composition.logging_setup import (
    BOOT_SUFFIX,
    DIR_ENV_VAR,
    LEVEL_ENV_VAR,
    LogSetup,
    configure_logging,
)


def read(path: Path) -> list[dict[str, object]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_it_writes_json_lines_to_log_dir_slash_process(tmp_path: Path) -> None:
    path = configure_logging(process="client-alice", log_dir=tmp_path / "logs")

    assert path == tmp_path / "logs" / "client-alice.jsonl"
    first = read(path)[0]
    assert first["event"] == "logging.configured"
    assert first["process"] == "client-alice"
    assert isinstance(first["run"], str) and len(first["run"]) == 8


def test_each_event_is_on_disk_at_once_so_it_can_be_followed_live(
    tmp_path: Path,
) -> None:
    """``tail -f`` must see an event as soon as it happens, without closing."""
    path = configure_logging(process="client-alice", log_dir=tmp_path)

    get_logger("x").info("message.queued", seq=1)

    assert read(path)[-1]["event"] == "message.queued"


def test_the_context_reaches_the_file(tmp_path: Path) -> None:
    path = configure_logging(process="node-2", log_dir=tmp_path, node="node-2")

    with log_context(client="3fa2c1d0"):
        get_logger("x").info("anything")

    last = read(path)[-1]
    assert (last["process"], last["node"], last["client"]) == (
        "node-2",
        "node-2",
        "3fa2c1d0",
    )


def test_runs_append_and_are_told_apart_by_their_run_id(tmp_path: Path) -> None:
    path = configure_logging(process="client-alice", log_dir=tmp_path)
    configure_logging(process="client-alice", log_dir=tmp_path)

    runs = [line["run"] for line in read(path) if line["event"] == "logging.configured"]
    assert len(runs) == 2 and runs[0] != runs[1]


def boots(path: Path) -> list[object]:
    return [
        line["boot"] for line in read(path) if line["event"] == "logging.configured"
    ]


def test_each_boot_of_a_process_gets_the_next_number(tmp_path: Path) -> None:
    """A restarted process writes a new boot number on every event."""
    path = configure_logging(process="node-1", log_dir=tmp_path)
    get_logger("x").info("before")
    configure_logging(process="node-1", log_dir=tmp_path)
    get_logger("x").info("after")

    assert boots(path) == [1, 2]
    by_event = {line["event"]: line["boot"] for line in read(path)}
    assert (by_event["before"], by_event["after"]) == (1, 2)
    assert (tmp_path / f"node-1{BOOT_SUFFIX}").read_text() == "2\n"


def test_each_process_counts_its_own_boots(tmp_path: Path) -> None:
    configure_logging(process="node-1", log_dir=tmp_path)
    configure_logging(process="node-1", log_dir=tmp_path)
    other = configure_logging(process="node-2", log_dir=tmp_path)

    assert boots(other) == [1]


def test_the_boot_number_survives_the_log_being_rotated(tmp_path: Path) -> None:
    """It is kept in its own file: deleting the log does not start it again."""
    path = configure_logging(process="node-1", log_dir=tmp_path)
    logging.getLogger().handlers[0].close()
    path.unlink()

    configure_logging(process="node-1", log_dir=tmp_path)

    assert boots(path) == [2]


@pytest.mark.parametrize("content", [b"", b"two\n", b"-3\n", b"\xff\xfe"])
def test_an_unreadable_boot_file_starts_again_at_one_and_says_so(
    tmp_path: Path, content: bytes
) -> None:
    (tmp_path / f"node-1{BOOT_SUFFIX}").write_bytes(content)

    path = configure_logging(process="node-1", log_dir=tmp_path)

    lines = read(path)
    assert boots(path) == [1]
    assert [line["event"] for line in lines][:1] == ["logging.boot_unreadable"]
    assert lines[0]["level"] == "WARNING" and lines[0]["boot"] == 1


def test_a_boot_file_that_cannot_be_read_starts_again_at_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*_: object, **__: object) -> str:
        raise PermissionError("no")

    monkeypatch.setattr(Path, "read_text", refuse)
    configure_logging(process="node-1", log_dir=tmp_path)
    monkeypatch.undo()

    assert boots(tmp_path / "node-1.jsonl") == [1]
    assert (tmp_path / f"node-1{BOOT_SUFFIX}").read_text() == "1\n"


def test_no_temporary_file_is_left_behind(tmp_path: Path) -> None:
    configure_logging(process="node-1", log_dir=tmp_path)
    configure_logging(process="node-1", log_dir=tmp_path)

    assert sorted(p.name for p in tmp_path.iterdir()) == [
        f"node-1{BOOT_SUFFIX}",
        "node-1.jsonl",
    ]


def test_configuring_again_does_not_duplicate_lines(tmp_path: Path) -> None:
    configure_logging(process="client-alice", log_dir=tmp_path)
    path = configure_logging(process="client-alice", log_dir=tmp_path)

    get_logger("x").info("once")

    assert [line["event"] for line in read(path)].count("once") == 1


def test_the_level_filters_events(tmp_path: Path) -> None:
    path = configure_logging(process="client-alice", log_dir=tmp_path, level="WARNING")
    log = get_logger("x")

    log.info("hidden")
    log.warning("shown")

    assert [line["event"] for line in read(path)] == ["shown"]


def test_the_level_can_come_from_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(LEVEL_ENV_VAR, "debug")
    configure_logging(process="client-alice", log_dir=tmp_path)
    assert logging.getLogger().level == logging.DEBUG


def test_noisy_libraries_are_quieted(tmp_path: Path) -> None:
    configure_logging(process="client-alice", log_dir=tmp_path, level="DEBUG")
    assert logging.getLogger("ray").level == logging.WARNING


def test_nothing_goes_to_the_console(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    configure_logging(process="client-alice", log_dir=tmp_path)
    get_logger("x").warning("not.on.screen")

    captured = capsys.readouterr()
    assert "not.on.screen" not in captured.out + captured.err


@pytest.mark.parametrize("process", ["", "Client", "a b", "../x", "-x"])
def test_the_process_name_must_be_safe_as_a_file_name(
    tmp_path: Path, process: str
) -> None:
    with pytest.raises(ValueError):
        configure_logging(process=process, log_dir=tmp_path)


def test_an_unknown_level_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        configure_logging(process="client-alice", log_dir=tmp_path, level="LOUD")


def test_the_folder_can_come_from_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """How a Ray launcher gives every actor the same absolute folder."""
    monkeypatch.setenv(DIR_ENV_VAR, str(tmp_path / "shared"))
    path = configure_logging(process="node-1")
    assert path == tmp_path / "shared" / "node-1.jsonl"


# ---------------- LogSetup: configure_logging for another process ----------------
def test_log_setup_configures_this_process_like_configure_logging(
    tmp_path: Path,
) -> None:
    setup = LogSetup(
        process="node-7",
        log_dir=str(tmp_path),
        level="DEBUG",
        context=(("node", "node-7"),),
    )
    path = setup()
    get_logger("test").debug("probe.logged", n=1)

    assert path == tmp_path / "node-7.jsonl"
    lines = [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines()]
    assert [x["event"] for x in lines] == ["logging.configured", "probe.logged"]
    assert all(x["node"] == "node-7" and x["process"] == "node-7" for x in lines)


def test_log_setup_is_plain_picklable_data() -> None:
    setup = LogSetup(process="node-7", log_dir="/abs/logs", context=(("node", "n"),))
    assert pickle.loads(pickle.dumps(setup)) == setup  # noqa: S301 - our own bytes
