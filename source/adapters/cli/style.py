"""The colours of the command-line interface: a pastel palette in ANSI codes.

The screens always paint their text by its role (a title, a time, a tick...);
the console decides whether the codes reach the terminal. ``TerminalConsole``
removes them when the output is not a terminal or ``NO_COLOR`` is set, and
the tests read the text without them (``plain``).

The colours are from the 256-colour palette, which almost every terminal
supports, and are chosen for a dark background.
"""

from __future__ import annotations

import re

__all__ = [
    "error",
    "greeting",
    "key",
    "link",
    "me",
    "muted",
    "notice",
    "peer",
    "plain",
    "strong",
    "success",
    "tick",
    "title",
    "warning",
]

_BOLD = "1"
_UNDERLINE = "4"
_LAVENDER = "38;5;183"
_BLUE = "38;5;111"
_SKY = "38;5;117"
_GREEN = "38;5;151"
_PINK = "38;5;217"
_ROSE = "38;5;218"
_PEACH = "38;5;223"
_YELLOW = "38;5;229"
_RED = "38;5;210"
_GREY = "38;5;245"

_ANSI = re.compile(r"\x1b\[[0-9;]*m")


def _paint(text: str, *codes: str) -> str:
    if not text:
        return text
    return f"\x1b[{';'.join(codes)}m{text}\x1b[0m"


def plain(text: str) -> str:
    """``text`` without its colours."""
    return _ANSI.sub("", text)


def greeting(text: str) -> str:
    """Hello and goodbye."""
    return _paint(text, _BOLD, _ROSE)


def title(text: str) -> str:
    """Screen titles."""
    return _paint(text, _BOLD, _LAVENDER)


def key(text: str) -> str:
    """What the user types to choose: menu numbers, ``[a]``..."""
    return _paint(text, _BOLD, _LAVENDER)


def strong(text: str) -> str:
    """A name in a list."""
    return _paint(text, _BOLD)


def me(text: str) -> str:
    """The local user's name in a conversation."""
    return _paint(text, _BOLD, _GREEN)


def peer(text: str) -> str:
    """The contact's name in a conversation."""
    return _paint(text, _BOLD, _PINK)


def tick(text: str) -> str:
    """The delivery ticks of a sent message."""
    return _paint(text, _BLUE)


def link(text: str) -> str:
    """Something to copy and share, shown like a link: the contact link."""
    return _paint(text, _UNDERLINE, _SKY)


def muted(text: str) -> str:
    """Secondary text: times, ids, help, separators."""
    return _paint(text, _GREY)


def notice(text: str) -> str:
    """Something new that asks for attention (pending requests)."""
    return _paint(text, _PEACH)


def success(text: str) -> str:
    """Something that was done."""
    return _paint(text, _GREEN)


def warning(text: str) -> str:
    """A risk the user should check (a look-alike contact)."""
    return _paint(text, _YELLOW)


def error(text: str) -> str:
    """Something that failed or was refused."""
    return _paint(text, _RED)
