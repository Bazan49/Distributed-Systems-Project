"""Tests for the canonical TCP endpoint (pure domain)."""

import pytest
from hypothesis import given
from hypothesis import strategies as st

from source.domain.endpoint import MAX_HOST_LENGTH, MAX_PORT, Endpoint


@pytest.mark.parametrize(
    "text,host,port",
    [
        ("node-3:7000", "node-3", 7000),
        ("dev-a:7100", "dev-a", 7100),
        ("127.0.0.1:7101", "127.0.0.1", 7101),
        ("a.b.example:1", "a.b.example", 1),
        (f"x:{MAX_PORT}", "x", MAX_PORT),
        ("1node:80", "1node", 80),
    ],
)
def test_parse_reads_host_and_port(text: str, host: str, port: int) -> None:
    endpoint = Endpoint.parse(text)
    assert (endpoint.host, endpoint.port) == (host, port)
    assert str(endpoint) == text


@pytest.mark.parametrize(
    "text",
    [
        "",
        "node-3",  # no port
        ":7000",  # no host
        "node-3:",  # empty port
        "node-3:0",
        f"node-3:{MAX_PORT + 1}",
        "node-3:07000",  # leading zero: not canonical
        "node-3:+7000",
        "node-3:7000 ",
        " node-3:7000",
        "NODE-3:7000",  # uppercase: not canonical
        "-node:7000",
        "node-:7000",
        "no_de:7000",
        "node..3:7000",
        ".node:7000",
        "node.:7000",
        "999.1.1.1:7000",  # numeric but not an IPv4 address
        "010.0.0.1:7000",  # IPv4 with a leading zero
        "1.2.3:7000",  # numeric, three parts
        "[::1]:7000",  # IPv6 is not supported
        "node:3:7000",
        "nñ:7000",
        "a" * (MAX_HOST_LENGTH + 1) + ":7000",
    ],
)
def test_parse_rejects_anything_not_canonical(text: str) -> None:
    with pytest.raises(ValueError):
        Endpoint.parse(text)


_labels = st.from_regex(r"[a-z0-9]([a-z0-9-]{0,10}[a-z0-9])?", fullmatch=True)


@given(
    labels=st.lists(_labels, min_size=1, max_size=4),
    port=st.integers(min_value=1, max_value=MAX_PORT),
)
def test_text_form_round_trips(labels: list[str], port: int) -> None:
    host = ".".join(labels)
    if all(label.isdigit() for label in labels):
        host += ".x"  # all-numeric hosts must be IPv4; covered above
    endpoint = Endpoint(host, port)
    assert Endpoint.parse(str(endpoint)) == endpoint
