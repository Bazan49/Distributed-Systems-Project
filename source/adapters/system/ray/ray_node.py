"""The service node as a Ray actor (phase 1).

The node's logic is ``ServiceNode`` (``service_node.py``), without Ray. This
module only adds what Ray needs:

* ``RayServiceNode``: the node, told whether Ray restarted it and finding the
  other nodes among the registered actors;
* ``ServiceNodeActor``, that class turned into a Ray actor, and
  ``start_service_node``, which creates it with the right options;
* the actor names (``actor_name``, ``node_of_actor``, ``registered_nodes``)
  and the resource that pins a node to its machine (``node_resource``).

Restart: the actor is created with ``max_restarts``. If its process dies
(crash, ``ray.kill(actor, no_restart=False)``), Ray starts a NEW process and
runs ``__init__`` again with the same arguments; the node reopens the same
SQLite files (see ``service_node.py``).

The actor runs one call at a time (Ray's default ``max_concurrency=1``); the
purge thread runs beside it, which is why the node holds its lock.

Logs: an actor is its own process, so the driver's logging configuration
does not reach it; ``log_setup`` (see ``ServiceNode``) sets it up first.
"""

from __future__ import annotations

import warnings
from collections.abc import Callable
from pathlib import Path
from typing import Any

import ray
from ray.util import list_named_actors

from source.adapters.system.service_node import ServiceNode
from source.domain.node_id import NodeId

# -1 = restart forever. A service node is meant to live as long as the cluster;
# a finite number would leave it dead after that many crashes over its life.
DEFAULT_MAX_RESTARTS = -1
ACTOR_PREFIX = "service-node-"


def _restarted_by_ray() -> bool:
    """True inside a Ray actor whose ``__init__`` runs again after a crash.

    False outside an actor (a plain ``ServiceNode`` in tests, or the driver).
    """
    if not ray.is_initialized():
        return False
    context = ray.get_runtime_context()
    if context.get_actor_id() is None:  # the driver, not an actor
        return False
    with warnings.catch_warnings():
        # Ray implements this property with its own deprecated ``actor_id``.
        warnings.simplefilter("ignore", DeprecationWarning)
        return bool(context.was_current_actor_reconstructed)


def actor_name(node_id: str) -> str:
    """Name under which the actor of ``node_id`` is registered in Ray.

    Lets anyone find it with ``ray.get_actor(actor_name(...))`` (the gateway), and the name survives restarts.
    """
    return f"{ACTOR_PREFIX}{NodeId(node_id).value}"


def node_resource(node_id: str) -> str:
    """Name of the Ray custom resource that pins ``node_id`` to its machine.

    The machine that keeps the node's files starts Ray with
    ``--resources '{"service-node-<id>": 1}'``.
    """
    return actor_name(node_id)


def node_of_actor(name: str) -> NodeId | None:
    """The node whose actor is called ``name``, or None if it is not a node actor."""
    if not name.startswith(ACTOR_PREFIX):
        return None
    try:
        return NodeId(name[len(ACTOR_PREFIX) :])
    except ValueError:
        return None


def registered_nodes(namespace: str | None = None) -> list[NodeId]:
    """Every service node whose actor is registered in Ray right now (discovery).

    Ray keeps the name of an actor while it lives or is being restarted, and
    drops it when the actor dies for good. So this is the list of nodes that
    exist now, not the list of nodes that ever existed.

    ``namespace``: where the node actors live. ``None`` = the namespace of the
    current job. Careful: INSIDE an actor that is the namespace of the job that
    created it, not the actor's own, which is why a node is told its namespace.
    """
    wanted = namespace if namespace is not None else ray.get_runtime_context().namespace
    found = {
        node_of_actor(entry["name"])
        for entry in list_named_actors(all_namespaces=True)
        if entry["namespace"] == wanted
    }
    return sorted(n for n in found if n is not None)


class RayServiceNode(ServiceNode):
    """``ServiceNode`` with what only Ray knows: its restarts and its actors.

    Ray runs ``__init__`` again, with the same arguments, after the process
    died: then ``restarted`` is True. All arguments must be picklable: Ray
    stores them for that.

    ``namespace`` is the Ray namespace of the node actors: ``list_nodes``
    answers the node actors registered there. ``node_lister`` replaces that
    lookup (tests without Ray). The rest are ``ServiceNode``'s arguments.
    """

    def __init__(
        self,
        node_id: str,
        data_dir: str,
        *,
        namespace: str | None = None,
        node_lister: Callable[[], list[NodeId]] | None = None,
        **node_options: Any,
    ) -> None:
        super().__init__(
            node_id,
            data_dir,
            node_lister=(
                node_lister
                if node_lister is not None
                else lambda: registered_nodes(namespace)
            ),
            restarted=_restarted_by_ray(),
            **node_options,
        )


# The Ray actor: the same class, restarted by Ray if its process dies.
# max_task_retries=0: a call in flight when the process dies FAILS instead of
# being run again on the new process. The client's quorum logic already treats
# a failed call as "no answer" and retries with a NEW signed request, which is
# what the mailbox protocol requires (a nonce is never reused).
ServiceNodeActor = ray.remote(max_restarts=DEFAULT_MAX_RESTARTS, max_task_retries=0)(
    RayServiceNode
)


def start_service_node(
    node_id: str,
    data_dir: str | Path,
    *,
    max_restarts: int = DEFAULT_MAX_RESTARTS,
    namespace: str | None = None,
    resources: dict[str, float] | None = None,
    **node_options: Any,
) -> Any:
    """Create (or find, if it already exists) the actor of ``node_id``.

    The actor is registered under ``actor_name(node_id)`` in ``namespace``
    (``None`` = the current job's namespace). If an actor with that name
    already exists, it is returned as is and ``node_options`` are ignored.
    ``node_options`` are the keyword arguments of ``ServiceNode``.

    ``resources``: Ray custom resources the actor needs. Used to PIN a node to
    the machine (container) that holds its files: that machine joins Ray
    offering the resource, so Ray can only place, and restart, the actor
    there (see ``node_resource``).

    Returns:
        The Ray actor handle (``ray.actor.ActorHandle``).
    """
    if namespace is None:
        namespace = ray.get_runtime_context().namespace
    return ServiceNodeActor.options(
        name=actor_name(node_id),
        namespace=namespace,
        max_restarts=max_restarts,
        resources=resources or {},
        get_if_exists=True,
    ).remote(node_id, str(data_dir), namespace=namespace, **node_options)
