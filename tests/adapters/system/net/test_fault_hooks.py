"""The rules of fault injection: how they read, match and change."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import pytest

from source.adapters.system.net.fault_hooks import (
    Action,
    FaultHooks,
    FaultRule,
    FaultRules,
    Lost,
    destinations,
    faults_file,
    write_rules,
)
from source.domain.canonical import FormatError
from source.domain.endpoint import Endpoint
from tests.support.logs import has_event

NODE_1 = Endpoint("127.0.0.1", 7101)
NODE_3 = Endpoint("127.0.0.1", 7103)
IN_DOCKER = Endpoint("node-4", 7000)


# ============================ one rule ============================
def test_a_rule_matches_its_address_or_any_port_of_its_host() -> None:
    rule = FaultRule(("127.0.0.1:7103", "node-4"), Action.BLOCK)
    assert rule.matches(NODE_3)
    assert rule.matches(IN_DOCKER)  # "node-4": any port of that host
    assert not rule.matches(NODE_1)


def test_the_first_rule_for_an_address_applies() -> None:
    delay = FaultRule(("node-4",), Action.DELAY, ms=100)
    block = FaultRule(("node-4:7000",), Action.BLOCK)
    assert FaultRules((delay, block)).rule_for(IN_DOCKER) == delay
    assert FaultRules((block, delay)).rule_for(IN_DOCKER) == block
    assert FaultRules((block,)).rule_for(NODE_1) is None  # no rule: no fault


RULES = FaultRules(
    (
        FaultRule(("127.0.0.1:7103", "node-4"), Action.BLOCK),
        FaultRule(("node-1",), Action.DELAY, ms=300),
        FaultRule(("node-2",), Action.DROP, what=Lost.ANSWER, probability=0.5),
        FaultRule(("node-5",), Action.DROP),
    ),
    seed=7,
)


def test_rules_go_to_a_file_and_back() -> None:
    assert FaultRules.from_bytes(RULES.to_bytes()) == RULES
    assert FaultRules.from_bytes(FaultRules().to_bytes()) == FaultRules()


def test_the_file_of_the_documentation_reads() -> None:
    text = b"""{"seed": 7,
     "rules": [
       {"to": ["127.0.0.1:7103", "node-4"], "action": "block"},
       {"to": ["node-1"], "action": "delay", "ms": 300},
       {"to": ["node-2"], "action": "drop", "what": "answer", "probability": 0.5},
       {"to": ["node-5"], "action": "drop"}
     ]}"""
    assert FaultRules.from_bytes(text) == RULES


def rules_file(*rules: Any, **top: Any) -> bytes:
    return json.dumps({"rules": list(rules), **top}).encode()


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"[]",
        b'{"rules": [], "rules": []}',  # repeated key
        rules_file(seed="7"),
        rules_file(other=1),
        b'{"seed": 7}',
        b'{"rules": {}}',
        rules_file("block"),
        rules_file({"to": ["node-1"]}),
        rules_file({"to": ["node-1"], "action": "explode"}),
        rules_file({"to": "node-1", "action": "block"}),
        rules_file({"to": [], "action": "block"}),
        rules_file({"to": ["node 1"], "action": "block"}),
        rules_file({"to": ["node-1:99999"], "action": "block"}),
        rules_file({"to": [7101], "action": "block"}),
        rules_file({"to": ["node-1"], "action": "block", "ms": 5}),
        rules_file({"to": ["node-1"], "action": "block", "probability": 0.5}),
        rules_file({"to": ["node-1"], "action": "delay"}),
        rules_file({"to": ["node-1"], "action": "delay", "ms": 0}),
        rules_file({"to": ["node-1"], "action": "delay", "ms": 60_001}),
        rules_file({"to": ["node-1"], "action": "delay", "ms": 1.5}),
        rules_file({"to": ["node-1"], "action": "delay", "ms": 5, "what": "answer"}),
        rules_file({"to": ["node-1"], "action": "drop", "what": "both"}),
        rules_file({"to": ["node-1"], "action": "drop", "probability": 2}),
        rules_file({"to": ["node-1"], "action": "drop", "probability": True}),
        rules_file({"to": ["node-1"], "action": "drop", "probability": "1"}),
    ],
)
def test_a_file_that_is_not_rules_is_refused(data: bytes) -> None:
    with pytest.raises(FormatError):
        FaultRules.from_bytes(data)


def test_rules_cannot_be_built_wrong() -> None:
    with pytest.raises(ValueError):
        FaultRule(("node-1",), "block")
    with pytest.raises(ValueError):
        FaultRule(("node-1",), Action.DROP, what="answer")
    with pytest.raises(ValueError, match="only for a delay"):
        FaultRule(("node-1",), Action.BLOCK, ms=5)
    with pytest.raises(ValueError, match="only for a drop"):
        FaultRule(("node-1",), Action.DELAY, ms=5, what=Lost.ANSWER)
    with pytest.raises(ValueError):
        FaultRules(seed=True)


def test_helpers_name_the_file_and_the_destinations(tmp_path: Path) -> None:
    assert faults_file(tmp_path, "alice") == tmp_path / "alice.faults"
    assert destinations([NODE_1, IN_DOCKER]) == ("127.0.0.1:7101", "node-4:7000")


# ============================ the hooks of a process ============================
def test_without_a_file_there_is_no_fault(tmp_path: Path) -> None:
    hooks = FaultHooks(tmp_path / "alice.faults")
    assert hooks.rule_for(NODE_3) is None


def test_the_rules_are_read_again_when_the_file_changes(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="p08")
    path = tmp_path / "alice.faults"
    hooks = FaultHooks(path)
    block = FaultRule(destinations([NODE_3]), Action.BLOCK)

    write_rules(path, [block])
    assert hooks.rule_for(NODE_3) == block
    assert has_event(caplog, "fault.rules_loaded", rules=1)

    write_rules(path, [])
    assert hooks.rule_for(NODE_3) is None  # no rules: everything is back

    write_rules(path, [block])
    assert hooks.rule_for(NODE_3) == block
    path.unlink()
    assert hooks.rule_for(NODE_3) is None  # no file: everything is back
    assert has_event(caplog, "fault.rules_loaded", rules=0)


def test_a_file_that_is_not_rules_keeps_the_rules_in_use(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="p08")
    path = tmp_path / "alice.faults"
    hooks = FaultHooks(path)
    block = FaultRule(destinations([NODE_3]), Action.BLOCK)
    write_rules(path, [block])
    assert hooks.rule_for(NODE_3) == block

    path.write_text('{"rules": [', encoding="utf-8")  # half written by hand
    assert hooks.rule_for(NODE_3) == block
    assert hooks.rule_for(NODE_3) == block
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1  # said once, not on every call
    assert has_event(caplog, "fault.rules_invalid")


def test_a_file_that_cannot_be_looked_at_keeps_the_rules_in_use(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="p08")
    path = tmp_path / "alice.faults"
    hooks = FaultHooks(path)
    block = FaultRule(destinations([NODE_3]), Action.BLOCK)
    write_rules(path, [block])
    assert hooks.rule_for(NODE_3) == block

    def refuse(*_: object, **__: object) -> None:
        raise PermissionError("no")

    monkeypatch.setattr(Path, "stat", refuse)
    assert hooks.rule_for(NODE_3) == block
    assert has_event(caplog, "fault.rules_invalid")


def test_writing_rules_leaves_no_temporary_file(tmp_path: Path) -> None:
    path = tmp_path / "devices" / "alice.faults"
    write_rules(path, RULES)
    write_rules(path, RULES)
    assert [p.name for p in path.parent.iterdir()] == ["alice.faults"]
    assert FaultRules.from_bytes(path.read_bytes()) == RULES


def chosen(hooks: FaultHooks, address: Endpoint, times: int) -> list[bool]:
    return [hooks.rule_for(address) is not None for _ in range(times)]


def test_a_probability_applies_sometimes_and_a_seed_repeats_the_choices(
    tmp_path: Path,
) -> None:
    drop = FaultRule(("node-2",), Action.DROP, probability=0.5)
    first, second = tmp_path / "a.faults", tmp_path / "b.faults"
    write_rules(first, FaultRules((drop,), seed=7))
    write_rules(second, FaultRules((drop,), seed=7))
    address = Endpoint("node-2", 7000)

    choices = chosen(FaultHooks(first), address, 200)
    assert 40 < sum(choices) < 160  # sometimes, not always nor never
    assert chosen(FaultHooks(second), address, 200) == choices  # same seed


@pytest.mark.parametrize(("probability", "applies"), [(0, False), (1, True)])
def test_a_probability_of_0_never_applies_and_of_1_always(
    tmp_path: Path, probability: float, applies: bool
) -> None:
    path = tmp_path / "alice.faults"
    write_rules(path, [FaultRule(("node-2",), Action.DROP, probability=probability)])
    assert chosen(FaultHooks(path), Endpoint("node-2", 7000), 20) == [applies] * 20
