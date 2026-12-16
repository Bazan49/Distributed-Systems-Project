"""logview: who wrote each line, with its boot number."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tools import logview


def event(**fields: object) -> dict[str, object]:
    return {
        "ts": "2026-12-15T10:00:00.000Z",
        "level": "INFO",
        "event": "node.listening",
        **fields,
    }


def who_column(line: str) -> str:
    return line.split()[2]


def test_the_boot_goes_with_who_wrote_the_line() -> None:
    line = logview.render(event(process="node-1", node="node-1", boot=2, run="ab"))
    assert who_column(line) == "node-1#2"
    assert "boot=" not in line and "run=" not in line and "node=" not in line


def test_a_line_without_a_boot_shows_just_the_name() -> None:
    """Logs written before the boot number existed still read the same."""
    assert who_column(logview.render(event(process="node-1"))) == "node-1"


def test_a_node_it_talks_about_is_still_shown() -> None:
    line = logview.render(
        event(process="client-alice", boot=3, node="node-2", event="node.down")
    )
    assert who_column(line) == "client-alice#3"
    assert "node=node-2" in line


def write(path: Path, events: list[dict[str, object]]) -> Path:
    path.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
    return path


def test_two_boots_of_one_node_are_told_apart_and_can_be_picked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    log = write(
        tmp_path / "node-1.jsonl",
        [
            event(ts="2026-12-15T10:00:00.000Z", process="node-1", boot=1),
            event(ts="2026-12-15T10:00:05.000Z", process="node-1", boot=2),
            event(ts="2026-12-15T10:00:06.000Z", process="node-10", boot=2),
        ],
    )

    assert logview.main([str(log)]) == 0
    assert [who_column(x) for x in capsys.readouterr().out.splitlines()] == [
        "node-1#1",
        "node-1#2",
        "node-10#2",
    ]

    assert logview.main([str(log), "--who", "node-1#2"]) == 0
    assert [who_column(x) for x in capsys.readouterr().out.splitlines()] == ["node-1#2"]
