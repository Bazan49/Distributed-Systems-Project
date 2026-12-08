"""The static list of nodes: ids, addresses, version and seeds."""

from __future__ import annotations

from typing import Any

import pytest

from source.domain.canonical import FormatError
from source.domain.cluster import ClusterMap, NodeAddress, parse_cluster_map
from source.domain.node_id import NodeId


def cluster(**overrides: Any) -> dict[str, Any]:
    raw: dict[str, Any] = {
        "version": 1,
        "nodes": [
            {"id": f"node-{i}", "address": f"127.0.0.1:710{i}"} for i in range(1, 6)
        ],
        "seeds": ["node-1", "node-2", "node-3"],
    }
    raw.update(overrides)
    return raw


def test_a_valid_list_is_read_as_written() -> None:
    cmap = parse_cluster_map(cluster())
    assert cmap.version == 1
    assert cmap.node_ids == tuple(NodeId(f"node-{i}") for i in range(1, 6))
    assert cmap.seeds == (NodeId("node-1"), NodeId("node-2"), NodeId("node-3"))
    assert cmap.address_of(NodeId("node-4")) == NodeAddress("127.0.0.1", 7104)
    with pytest.raises(KeyError):
        cmap.address_of(NodeId("node-9"))


def test_the_json_form_goes_there_and_back() -> None:
    """What a seed sends with list_nodes is read back into the same list."""
    cmap = parse_cluster_map(cluster())
    assert cmap.to_json() == cluster()
    assert parse_cluster_map(cmap.to_json()) == cmap


@pytest.mark.parametrize(
    ("text", "host", "port"),
    [
        ("127.0.0.1:7101", "127.0.0.1", 7101),
        ("node-1:7100", "node-1", 7100),  # a Docker container name
        ("msg.example.org:1", "msg.example.org", 1),
        ("[::1]:65535", "::1", 65535),
        ("[2001:db8:0:0:0:0:0:1]:80", "2001:db8::1", 80),  # kept compressed
    ],
)
def test_valid_addresses(text: str, host: str, port: int) -> None:
    address = NodeAddress.parse(text)
    assert (address.host, address.port) == (host, port)
    assert NodeAddress.parse(str(address)) == address


@pytest.mark.parametrize(
    "text",
    [
        7101,  # not text
        "",
        "127.0.0.1",  # no port
        "127.0.0.1:",
        ":7101",  # no host
        "127.0.0.1:0",
        "127.0.0.1:65536",
        "127.0.0.1:07101",  # leading zero
        "127.0.0.1:+80",
        "127.0.0.1: 80",
        "127.0.0.1:80x",
        "256.0.0.1:7101",  # not an IPv4 address
        "127.0.0.01:7101",
        "1.2.3:7101",
        "0.0.0.0:7101",  # nobody can connect to it
        "Node-1:7100",  # uppercase
        "node_1:7100",
        "-node:7100",
        "node-:7100",
        "node..1:7100",
        "no de:7100",
        ("a" * 64) + ":7100",  # a label longer than 63
        "::1:7101",  # IPv6 without brackets
        "[::1]",
        "[::1]7101",
        "[::1:7101",
        "[nope]:7101",
        "[::]:7101",
    ],
)
def test_malformed_addresses_are_rejected(text: Any) -> None:
    with pytest.raises(FormatError):
        NodeAddress.parse(text)


def node(node_id: Any, address: Any) -> dict[str, Any]:
    return {"id": node_id, "address": address}


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        ([], "JSON object"),
        ({"nodes": [], "seeds": []}, "unexpected set of fields"),
        (cluster(extra=1), "unexpected set of fields"),
        (cluster(version=0), "version"),
        (cluster(version="1"), "version"),
        (cluster(version=True), "version"),  # a bool is not a version
        (cluster(version=1.5), "version"),
        (cluster(nodes=[]), "non-empty list"),
        (cluster(nodes={"node-1": "127.0.0.1:7101"}), "non-empty list"),
        (cluster(nodes=["node-1"]), "exactly"),
        (cluster(nodes=[{"id": "node-1"}]), "exactly"),
        (cluster(nodes=[{**node("node-1", "127.0.0.1:1"), "x": 1}]), "exactly"),
        (cluster(nodes=[node("Node 1", "127.0.0.1:7101")]), "not a node id"),
        (cluster(nodes=[node(1, "127.0.0.1:7101")]), "not a node id"),
        (cluster(nodes=[node("node-1", "127.0.0.1")]), "host:port"),
        (
            cluster(
                nodes=[
                    node("node-1", "127.0.0.1:7101"),
                    node("node-1", "127.0.0.1:7102"),
                ],
                seeds=["node-1"],
            ),
            "repeated node id node-1",
        ),
        (
            cluster(
                nodes=[
                    node("node-1", "127.0.0.1:7101"),
                    node("node-2", "127.0.0.1:7101"),
                ],
                seeds=["node-1"],
            ),
            "same address",
        ),
        (
            cluster(
                nodes=[node("node-1", "[::1]:7101"), node("node-2", "[0::1]:7101")]
            ),
            "same address",  # two spellings of one address
        ),
        (cluster(seeds=[]), "seeds"),
        (cluster(seeds="node-1"), "seeds"),
        (cluster(seeds=["node-1", "node-1"]), "repeated"),
        (cluster(seeds=["node-9"]), "unknown"),
        (cluster(seeds=["NODE"]), "not a node id"),
    ],
)
def test_invalid_lists_say_what_is_wrong(raw: Any, message: str) -> None:
    with pytest.raises(FormatError, match=message):
        parse_cluster_map(raw)


def test_a_cluster_map_is_a_value() -> None:
    assert isinstance(parse_cluster_map(cluster()), ClusterMap)
    assert parse_cluster_map(cluster()) == parse_cluster_map(cluster())
    assert parse_cluster_map(cluster()) != parse_cluster_map(cluster(version=2))
