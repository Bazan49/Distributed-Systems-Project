"""Faults injected in our own RPC: block, delay or drop calls to some addresses.

A partition is made of rules in our own RPC that block some
destinations in each process. They are deterministic, need no privileges
(unlike iptables) and are undone by removing them. They act on the CALLER's
side: ``RpcClient`` asks its ``FaultHooks`` before every call. That is
enough, because every call starts at a device: the nodes never call anyone.
So a partition is a rule in each device of one side, blocking the other
side's addresses; with a partition 2|3, each side only reaches its own.

They are off unless the process starts with fault injection
(``device_main --fault-injection``). Then the device reads its rules from a
file, ``<data_dir>/devices/<device>.faults``, and reads it again whenever it
changes, so a script changes them while it runs (``write_rules``). No file,
or a file with no rules, is no fault: removing it puts everything back.

The file (strict JSON; ``seed`` is optional)::

    {"seed": 7,
     "rules": [
       {"to": ["127.0.0.1:7103", "node-4"], "action": "block"},
       {"to": ["node-1"], "action": "delay", "ms": 300},
       {"to": ["node-2"], "action": "drop", "what": "answer", "probability": 0.5}
     ]}

- ``to``: the destinations, each ``host:port`` (that address) or ``host``
  (any port of that host, e.g. a container's name).
- The FIRST rule whose ``to`` has the destination applies; no rule, no fault.
- ``block``: the call ends at once as ``unreachable``, as if nothing listened.
- ``delay``: the call waits ``ms`` before it starts; it still has to finish
  within its own deadline, or it is a ``timeout``.
- ``drop``: lost on the way, so it ends as a ``timeout`` at its deadline.
  ``what`` says which half is lost: ``request`` (the node never sees it) or
  ``answer`` (the node does it, and its answer is lost).
- ``probability`` (default 1): how often a ``drop`` or ``delay`` applies.
  ``seed`` makes the choices repeatable; without it they are random.

A file that cannot be read as rules (half written by hand, a typo) changes
nothing: the rules in use stay, and ``fault.rules_invalid`` says why.
``write_rules`` replaces the file in one step, so a reader never sees half.
"""

from __future__ import annotations

import json
import os
import random
import threading
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any

from source.application.observability import get_logger
from source.domain.canonical import FormatError, is_int, parse_json_object
from source.domain.endpoint import Endpoint

__all__ = [
    "FAULTS_SUFFIX",
    "Action",
    "FaultHooks",
    "FaultRule",
    "FaultRules",
    "Lost",
    "destinations",
    "faults_file",
    "write_rules",
]

log = get_logger(__name__)

FAULTS_SUFFIX = ".faults"  # <data_dir>/devices/<device>.faults
MAX_RULES_BYTES = 64 * 1024
MAX_DELAY_MS = 60_000


class Action(str, Enum):
    BLOCK = "block"
    DELAY = "delay"
    DROP = "drop"


class Lost(str, Enum):
    """Which half of a dropped call is lost."""

    REQUEST = "request"
    ANSWER = "answer"


@dataclass(frozen=True)
class FaultRule:
    """One rule: what happens to the calls to ``to``.

    Raises:
        ValueError: a field that does not fit the action.
    """

    to: tuple[str, ...]
    action: Action
    ms: int = 0  # delay only
    what: Lost = Lost.REQUEST  # drop only
    probability: float = 1.0

    def __post_init__(self) -> None:
        if not self.to or not all(_is_destination(each) for each in self.to):
            raise ValueError("to: one or more 'host' or 'host:port'")
        if not isinstance(self.action, Action):
            raise ValueError("action must be an Action")
        if self.action is Action.DELAY:
            if not is_int(self.ms) or not 1 <= self.ms <= MAX_DELAY_MS:
                raise ValueError(f"ms: a delay of 1 to {MAX_DELAY_MS} ms")
        elif self.ms != 0:
            raise ValueError("ms is only for a delay")
        if not isinstance(self.what, Lost):
            raise ValueError("what must be request or answer")
        if self.action is not Action.DROP and self.what is not Lost.REQUEST:
            raise ValueError("what is only for a drop")
        if (
            isinstance(self.probability, bool)
            or not isinstance(self.probability, int | float)
            or not 0 <= self.probability <= 1
        ):
            raise ValueError("probability: a number from 0 to 1")
        if self.action is Action.BLOCK and self.probability != 1:
            raise ValueError("a block always applies: no probability")

    def matches(self, address: Endpoint) -> bool:
        return address.host in self.to or str(address) in self.to

    def to_json(self) -> dict[str, Any]:
        obj: dict[str, Any] = {"to": list(self.to), "action": self.action.value}
        if self.action is Action.DELAY:
            obj["ms"] = self.ms
        if self.action is Action.DROP:
            obj["what"] = self.what.value
        if self.probability != 1:
            obj["probability"] = self.probability
        return obj

    @classmethod
    def from_json(cls, obj: Any) -> FaultRule:
        """Read one rule strictly.

        Raises:
            FormatError: not a rule.
        """
        if not isinstance(obj, dict) or "action" not in obj:
            raise FormatError("a rule is an object with an action")
        try:
            action = Action(obj["action"])
        except ValueError as exc:
            raise FormatError(f"unknown action {obj['action']!r}") from exc
        allowed = {"to", "action", "probability"} | {
            Action.BLOCK: set(),
            Action.DELAY: {"ms"},
            Action.DROP: {"what"},
        }[action]
        if not {"to", "action"} <= set(obj) <= allowed:
            raise FormatError(f"a {action.value} rule has {sorted(allowed)}")
        to = obj["to"]
        if not isinstance(to, list):
            raise FormatError("to: a list of destinations")
        try:
            return cls(
                to=tuple(to),
                action=action,
                ms=obj.get("ms", 0),
                what=Lost(obj.get("what", Lost.REQUEST.value)),
                probability=obj.get("probability", 1.0),
            )
        except ValueError as exc:  # also an unknown ``what``
            raise FormatError(str(exc)) from exc


@dataclass(frozen=True)
class FaultRules:
    """Every rule of one process, and the seed of its random choices."""

    rules: tuple[FaultRule, ...] = ()
    seed: int | None = None

    def __post_init__(self) -> None:
        if self.seed is not None and not is_int(self.seed):
            raise ValueError("seed must be an integer")

    def rule_for(self, address: Endpoint) -> FaultRule | None:
        """The first rule for ``address``, or None: no fault."""
        return next((rule for rule in self.rules if rule.matches(address)), None)

    def to_bytes(self) -> bytes:
        obj: dict[str, Any] = {"rules": [rule.to_json() for rule in self.rules]}
        if self.seed is not None:
            obj["seed"] = self.seed
        return json.dumps(obj, indent=2).encode("utf-8") + b"\n"

    @classmethod
    def from_bytes(cls, data: bytes) -> FaultRules:
        """Read a rules file strictly.

        Raises:
            FormatError: not a rules file.
        """
        obj = parse_json_object(data, MAX_RULES_BYTES)
        if not {"rules"} <= set(obj) <= {"rules", "seed"}:
            raise FormatError("a rules file has rules and, optionally, seed")
        if not isinstance(obj["rules"], list):
            raise FormatError("rules: a list")
        rules = tuple(FaultRule.from_json(each) for each in obj["rules"])
        try:
            return cls(rules, obj.get("seed"))
        except ValueError as exc:
            raise FormatError(str(exc)) from exc


def faults_file(devices_dir: Path, device: str) -> Path:
    """Where the rules of ``device`` are: ``<devices_dir>/<device>.faults``."""
    return devices_dir / f"{device}{FAULTS_SUFFIX}"


def write_rules(path: Path, rules: FaultRules | Iterable[FaultRule]) -> None:
    """Replace the rules in ``path`` in one step (a reader never sees half).

    Raises:
        OSError: the file cannot be written.
    """
    chosen = rules if isinstance(rules, FaultRules) else FaultRules(tuple(rules))
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_bytes(chosen.to_bytes())
    os.replace(temporary, path)


class FaultHooks:
    """The rules of one process, read again from ``path`` whenever it changes.

    Thread-safe: every call of the ``RpcClient`` asks it, from many threads.
    Looking at the file costs one ``stat`` per call, and only in a process
    started with fault injection.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._version: tuple[int, int, int] | None = None
        self._rules = FaultRules()
        self._random = random.Random()  # noqa: S311 - faults, not security

    def rule_for(self, address: Endpoint) -> FaultRule | None:
        """The rule that applies to a call to ``address`` now, or None.

        A ``drop`` or ``delay`` with a ``probability`` below 1 applies only
        when the random choice says so; otherwise there is no fault.
        """
        with self._lock:
            self._reload()
            rule = self._rules.rule_for(address)
            if rule is None or rule.probability >= 1:
                return rule
            return rule if self._random.random() < rule.probability else None

    def _reload(self) -> None:
        """Read the file again if it changed since the last look."""
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            if self._version is not None:
                log.info("fault.rules_loaded", rules=0, file=str(self.path))
            self._version, self._rules = None, FaultRules()
            return
        except OSError as exc:
            log.warning("fault.rules_invalid", file=str(self.path), error=str(exc))
            return
        version = (stat.st_mtime_ns, stat.st_size, stat.st_ino)
        if version == self._version:
            return
        self._version = version  # also when it is invalid: said only once
        try:
            rules = FaultRules.from_bytes(self.path.read_bytes())
        except (OSError, FormatError) as exc:
            log.warning("fault.rules_invalid", file=str(self.path), error=str(exc))
            return
        self._rules = rules
        self._random = random.Random(rules.seed)  # noqa: S311 - faults, not security
        log.info("fault.rules_loaded", rules=len(rules.rules), file=str(self.path))


def _is_destination(text: Any) -> bool:
    """``host`` or ``host:port``, as ``Endpoint`` reads them."""
    if not isinstance(text, str) or not text:
        return False
    try:
        Endpoint.parse(text if ":" in text else f"{text}:1")
    except ValueError:
        return False
    return True


def destinations(addresses: Sequence[Endpoint]) -> tuple[str, ...]:
    """The ``to`` of a rule for exactly these addresses."""
    return tuple(str(address) for address in addresses)
