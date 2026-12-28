"""The terminal keeps the colours only where they can be shown."""

from __future__ import annotations

import pytest

from source.adapters.cli.console import TerminalConsole, supports_color
from source.adapters.cli.style import plain, tick


def test_without_colours_the_codes_are_removed(
    capsys: pytest.CaptureFixture[str],
) -> None:
    TerminalConsole(color=False).show(f"hi {tick('✓✓')}")
    assert capsys.readouterr().out == "hi ✓✓\n"


def test_with_colours_the_codes_reach_the_terminal(
    capsys: pytest.CaptureFixture[str],
) -> None:
    TerminalConsole(color=True).show(tick("✓✓"))
    out = capsys.readouterr().out
    assert out != "✓✓\n" and plain(out) == "✓✓\n"


def test_no_color_or_an_output_that_is_not_a_terminal_turns_them_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.setenv("TERM", "xterm-256color")
    monkeypatch.setattr("sys.stdout.isatty", lambda: True)
    assert supports_color()
    monkeypatch.setenv("NO_COLOR", "1")
    assert not supports_color()
    monkeypatch.delenv("NO_COLOR")
    monkeypatch.setattr("sys.stdout.isatty", lambda: False)
    assert not supports_color()
