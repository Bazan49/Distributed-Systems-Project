"""The command line of the web interface: the terminal one's options plus --port."""

from __future__ import annotations

import pytest

from source.composition.ray_web import DEFAULT_PORT, parse_args


def test_the_port_defaults_and_the_rest_is_the_terminal_interface() -> None:
    options = parse_args(["--device", "alice"])
    assert options.port == DEFAULT_PORT
    assert options.client.device == "alice"


def test_the_port_can_be_chosen() -> None:
    assert parse_args(["--device", "bob", "--port", "8001"]).port == 8001


@pytest.mark.parametrize("port", ["0", "70000"])
def test_a_port_out_of_range_is_refused(port: str) -> None:
    with pytest.raises(SystemExit):
        parse_args(["--device", "alice", "--port", port])
