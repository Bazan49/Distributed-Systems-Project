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

Every address is an ``Endpoint`` (``source/domain/endpoint.py``), the same
type and the same single text form as the device's address in its presence:
a lowercase host name or a dotted IPv4 address, and a port from 1 to 65535.
A node address also cannot be ``0.0.0.0``: a client has to connect to it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from source.domain.canonical import FormatError, is_int, require_keys
from source.domain.endpoint import Endpoint
from source.domain.node_id import NodeId

# "Every interface": a server may bind it, but nobody can connect to it.
_UNSPECIFIED = "0.0.0.0"  # noqa: S104 - compared, never bound


def parse_node_address(text: Any) -> Endpoint:
    """A node's address: an ``Endpoint`` a client can connect to.

    Raises:
        FormatError: it is not the canonical ``host:port`` text, or it is
            ``0.0.0.0``.
    """
    try:
        address = Endpoint.parse(text)
    except ValueError as exc:
        raise FormatError(f"address {text!r}: {exc}") from exc
    if address.host == _UNSPECIFIED:
        raise FormatError(f"address {text!r}: nobody can connect to 0.0.0.0")
    return address


@dataclass(frozen=True)
class ClusterMap:
    """The validated list of nodes. Build it with ``parse_cluster_map``.

    ``nodes`` keeps the order of the file; placement does not depend on it.
    """

    version: int
    nodes: tuple[tuple[NodeId, Endpoint], ...]
    seeds: tuple[NodeId, ...]

    @property
    def node_ids(self) -> tuple[NodeId, ...]:
        return tuple(node for node, _ in self.nodes)

    def address_of(self, node: NodeId) -> Endpoint:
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


def _nodes(value: Any) -> tuple[tuple[NodeId, Endpoint], ...]:
    if not isinstance(value, list) or not value:
        raise FormatError('nodes must be a non-empty list of {"id", "address"}')
    nodes: list[tuple[NodeId, Endpoint]] = []
    for entry in value:
        if not isinstance(entry, dict) or set(entry) != {"id", "address"}:
            raise FormatError('each node must be exactly {"id": ..., "address": ...}')
        node = _node_id(entry["id"], "nodes")
        address = parse_node_address(entry["address"])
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
