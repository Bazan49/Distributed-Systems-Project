"""The static list of service nodes: ids, network addresses, version and seeds.

Decision D3 of Phase 2: the configuration names every node with its id and
its address, plus a version number of the configuration. That list is the
authority on which nodes exist; placement depends on it, so every client must
hold the same one. A new client only knows some seeds and asks them for the
full list (``list_nodes``): the list a seed sends goes through the same
``parse_cluster_map`` as the file, so it is validated just as strictly.

JSON form (the ``version``, ``nodes`` and ``seeds`` keys of
``config/cluster.json``)::

    {
      "version": 1,
      "nodes": [{"id": "node-1", "address": "127.0.0.1:7101"}, ...],
      "seeds": ["node-1", "node-2"]
    }

An address is ``host:port``: a lowercase host name, an IPv4 address, or an
IPv6 address in brackets (``[::1]:7101``), and a port from 1 to 65535.
"""

from __future__ import annotations

import ipaddress
import re
from dataclasses import dataclass
from typing import Any

from source.domain.canonical import FormatError, is_int, require_keys
from source.domain.node_id import NodeId

_PORT = re.compile(r"[1-9][0-9]{0,4}")  # no sign, no spaces, no leading zeros
_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_MAX_HOST_NAME = 253


@dataclass(frozen=True, order=True)
class NodeAddress:
    """Where a node listens: ``host`` and ``port``, already validated.

    ``host`` is kept in a single canonical form (an IPv6 address compressed,
    without brackets), so two spellings of one address compare equal.
    """

    host: str
    port: int

    @classmethod
    def parse(cls, text: Any) -> NodeAddress:
        """Read ``host:port``.

        Raises:
            FormatError: it is not text, or the host or the port is not valid.
        """
        if not isinstance(text, str):
            raise FormatError("an address must be text like host:port")
        if text.startswith("["):
            close = text.find("]")
            if close < 0 or text[close + 1 : close + 2] != ":":
                raise FormatError(f"address {text!r}: expected [ipv6]:port")
            host_text, port_text = text[1:close], text[close + 2 :]
            host = _ipv6(host_text, text)
        else:
            host_text, sep, port_text = text.rpartition(":")
            if not sep or ":" in host_text:
                raise FormatError(f"address {text!r}: expected host:port")
            host = _host(host_text, text)
        if not _PORT.fullmatch(port_text) or int(port_text) > 65535:
            raise FormatError(f"address {text!r}: the port must be 1 to 65535")
        return cls(host, int(port_text))

    def __str__(self) -> str:
        host = f"[{self.host}]" if ":" in self.host else self.host
        return f"{host}:{self.port}"


def _ipv6(host: str, text: str) -> str:
    try:
        address = ipaddress.IPv6Address(host)
    except ValueError as exc:
        raise FormatError(f"address {text!r}: not a valid IPv6 address") from exc
    if address.is_unspecified:
        raise FormatError(f"address {text!r}: nobody can connect to [::]")
    return address.compressed


def _host(host: str, text: str) -> str:
    """A host name or an IPv4 address."""
    labels = host.split(".")
    if labels[-1].isdigit():  # looks numeric: it must be a real IPv4 address
        try:
            address = ipaddress.IPv4Address(host)
        except ValueError as exc:
            raise FormatError(f"address {text!r}: not a valid IPv4 address") from exc
        if address.is_unspecified:
            raise FormatError(f"address {text!r}: nobody can connect to 0.0.0.0")
        return str(address)
    if len(host) > _MAX_HOST_NAME or not all(_LABEL.fullmatch(lb) for lb in labels):
        raise FormatError(
            f"address {text!r}: the host must be lowercase letters, digits, '-' and '.'"
        )
    return host


@dataclass(frozen=True)
class ClusterMap:
    """The validated list of nodes. Build it with ``parse_cluster_map``.

    ``nodes`` keeps the order of the file; placement does not depend on it.
    """

    version: int
    nodes: tuple[tuple[NodeId, NodeAddress], ...]
    seeds: tuple[NodeId, ...]

    @property
    def node_ids(self) -> tuple[NodeId, ...]:
        return tuple(node for node, _ in self.nodes)

    def address_of(self, node: NodeId) -> NodeAddress:
        """The address of ``node``. Raises ``KeyError`` if it is not in the list."""
        for known, address in self.nodes:
            if known == node:
                return address
        raise KeyError(node)

    def to_json(self) -> dict[str, Any]:
        """The JSON form, the inverse of ``parse_cluster_map`` (what a seed sends)."""
        return {
            "version": self.version,
            "nodes": [
                {"id": str(node), "address": str(address)}
                for node, address in self.nodes
            ],
            "seeds": [str(seed) for seed in self.seeds],
        }


def parse_cluster_map(raw: Any) -> ClusterMap:
    """Validate the JSON form of the list of nodes.

    Rejects, with a message that says why: a version that is not an integer
    from 1; an empty list of nodes; an entry other than exactly
    ``{"id", "address"}``; a malformed id or address; a repeated id; two nodes
    with the same address; and seeds that are empty, repeated or not nodes of
    the list.

    Raises:
        FormatError: the data breaks one of those rules.
    """
    if not isinstance(raw, dict):
        raise FormatError("the list of nodes must be a JSON object")
    require_keys(raw, {"version", "nodes", "seeds"})
    version = raw["version"]
    if not is_int(version) or version < 1:
        raise FormatError("version must be an integer from 1")
    nodes = _nodes(raw["nodes"])
    seeds = _seeds(raw["seeds"], {node for node, _ in nodes})
    return ClusterMap(version=version, nodes=nodes, seeds=seeds)


def _node_id(value: Any, what: str) -> NodeId:
    try:
        return NodeId(value)
    except ValueError as exc:
        raise FormatError(f"{what}: {value!r} is not a node id ({exc})") from exc


def _nodes(value: Any) -> tuple[tuple[NodeId, NodeAddress], ...]:
    if not isinstance(value, list) or not value:
        raise FormatError('nodes must be a non-empty list of {"id", "address"}')
    nodes: list[tuple[NodeId, NodeAddress]] = []
    for entry in value:
        if not isinstance(entry, dict) or set(entry) != {"id", "address"}:
            raise FormatError('each node must be exactly {"id": ..., "address": ...}')
        node = _node_id(entry["id"], "nodes")
        address = NodeAddress.parse(entry["address"])
        for known, known_address in nodes:
            if known == node:
                raise FormatError(f"nodes: repeated node id {node}")
            if known_address == address:
                raise FormatError(
                    f"nodes: {known} and {node} have the same address {address}"
                )
        nodes.append((node, address))
    return tuple(nodes)


def _seeds(value: Any, known: set[NodeId]) -> tuple[NodeId, ...]:
    if not isinstance(value, list) or not value:
        raise FormatError("seeds must be a non-empty list of node ids")
    seeds = tuple(_node_id(v, "seeds") for v in value)
    if len(set(seeds)) != len(seeds):
        raise FormatError("seeds has repeated node ids")
    unknown = sorted(str(s) for s in set(seeds) - known)
    if unknown:
        raise FormatError(f"seeds must be nodes of the list (unknown: {unknown})")
    return seeds
