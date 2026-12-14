"""The client as a Ray actor (phase 1).

The client of one device is ``ClientHost`` (``client_host.py``), without Ray.
This module only adds what Ray needs:

* ``ClientActor``, that class turned into a Ray actor, and ``start_client``,
  which creates it with the right options;
* the actor's name, ``client-device-<device>``. It cannot be named after the
  user, because a Ray name is fixed when the actor is created and the user id
  only exists after ``register`` or ``login``. The user's name,
  ``client-<user_id>``, belongs to the inbox (``RayPeerTransport``), which
  lives while the user is listening.

The factory that builds the client is called inside the actor's process.

Concurrency: the actor accepts several calls at once (``max_concurrency``)
so that a call waits for the host's lock instead of queueing behind the
whole actor.
"""

from __future__ import annotations

from typing import Any

import ray

from source.adapters.system.client_host import (
    DEFAULT_TICK_INTERVAL_MS,
    AppFactory,
    ClientHost,
)

__all__ = [
    "DEFAULT_MAX_CONCURRENCY",
    "DEVICE_ACTOR_PREFIX",
    "ClientActor",
    "device_actor_name",
    "start_client",
]

DEVICE_ACTOR_PREFIX = "client-device-"
DEFAULT_MAX_CONCURRENCY = 4


def device_actor_name(device: str) -> str:
    """Name under which the actor of ``device`` is registered in Ray."""
    return f"{DEVICE_ACTOR_PREFIX}{device}"


# The Ray actor. Not restarted: a device that crashes is a phone that turned
# off. It is started again by whoever runs it, and finds its identity and
# history in its local store.
ClientActor = ray.remote(max_restarts=0, max_task_retries=0)(ClientHost)


def start_client(
    device: str,
    make_app: AppFactory,
    *,
    namespace: str | None = None,
    tick_interval_ms: int | None = DEFAULT_TICK_INTERVAL_MS,
    max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
) -> Any:
    """Create (or find, if it already exists) the actor of ``device``.

    The actor is registered under ``device_actor_name(device)`` in
    ``namespace`` (``None`` = the current job's namespace). If it already
    exists it is returned as is and the other arguments are ignored.

    Returns:
        The Ray actor handle (``ray.actor.ActorHandle``).
    """
    if namespace is None:
        namespace = ray.get_runtime_context().namespace
    return ClientActor.options(
        name=device_actor_name(device),
        namespace=namespace,
        max_concurrency=max_concurrency,
        get_if_exists=True,
    ).remote(make_app, tick_interval_ms)
