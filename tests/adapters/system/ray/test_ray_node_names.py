"""Names of the node actors in Ray (no Ray cluster needed)."""

from __future__ import annotations

import pytest

from source.adapters.system.ray.ray_node import (
    actor_name,
    node_of_actor,
    node_resource,
)
from source.domain.node_id import NodeId


def test_the_actor_name_is_derived_from_the_node_id() -> None:
    assert actor_name("node-1") == "service-node-node-1"
    assert node_resource("node-1") == "service-node-node-1"


def test_an_invalid_node_id_has_no_actor_name() -> None:
    with pytest.raises(ValueError):
        actor_name("../etc")


def test_node_of_actor_reads_back_the_node_id() -> None:
    assert node_of_actor(actor_name("node-3")) == NodeId("node-3")
    assert node_of_actor("echo") is None  # some other actor
    assert node_of_actor("service-node-Not Valid") is None
