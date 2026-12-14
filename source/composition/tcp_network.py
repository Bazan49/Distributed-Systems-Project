"""Clients over TCP: the deployment a device joins, without Ray.

``TcpNetwork`` is the ``Network`` of phase 2, the counterpart of
``RayNetwork``: the service nodes are reached through ``TcpNodeGateway`` and
other devices through ``TcpPeerTransport``.

ONE ``RpcClient`` serves the whole device: the gateway and every transport
use it, so the connections to the nodes and to other devices are reused, and
whoever made it closes it once, when the device stops. The transports are
many because ``ClientApp`` makes one on each login (``peers_for``); if each
made its own client, every session would leave one behind, since logging
out only stops listening.

Where the direct path listens:

* ``bind``: the interface to listen on. ``127.0.0.1`` for local processes;
  ``0.0.0.0`` in Docker, to listen on every interface of the container.
* ``advertise``: the host the other devices use to reach this one, announced
  in its presence. Required with ``0.0.0.0``, which nobody can connect to
  (in Docker, the container's name).

The port is always a free one: the other devices learn it from the presence.
"""

from __future__ import annotations

import threading

from source.adapters.system.net.rpc import RpcClient
from source.adapters.system.net.tcp_peer_transport import TcpPeerTransport, check_hosts
from source.application.ports.node_gateway import NodeGatewayPort
from source.application.ports.peer_transport import PeerTransportPort
from source.composition.client import Network
from source.domain.identifiers import UserId

__all__ = ["TcpNetwork"]


class TcpNetwork(Network):
    """The cluster and the other devices, over TCP, as one device sees them.

    Args:
        gateway: the device's connection to the service nodes.
        rpc: the device's RPC client, shared with the gateway; whoever made
            it closes it.
        guard: lock held while a direct envelope is handed to the client
            (``ClientHost``'s).
        bind: the interface the direct path listens on.
        advertise: the host announced in the presence; ``None``: ``bind``.

    Raises:
        ValueError: see ``check_hosts`` (checked here, at start-up, and not
            only at the first login, when a transport is made).
    """

    def __init__(
        self,
        gateway: NodeGatewayPort,
        rpc: RpcClient,
        guard: threading.RLock | None = None,
        bind: str = "127.0.0.1",
        advertise: str | None = None,
    ) -> None:
        check_hosts(bind, advertise)
        self._gateway = gateway
        self._rpc = rpc
        self._guard = guard
        self._bind = bind
        self._advertise = advertise

    @property
    def gateway(self) -> NodeGatewayPort:
        return self._gateway

    def peers_for(self, user_id: UserId) -> PeerTransportPort:
        """A direct transport for the session of ``user_id``, on a free port."""
        return TcpPeerTransport(
            host=self._bind,
            advertised_host=self._advertise,
            guard=self._guard,
            rpc=self._rpc,
        )
