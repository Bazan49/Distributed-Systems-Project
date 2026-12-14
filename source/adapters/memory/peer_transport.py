"""In-memory fake of direct client-to-client delivery.

One ``InMemoryPeerNetwork`` plays "the network"; each client gets its own
transport from ``network.transport_for(user)``.

Like a real listener, every ``start_listening`` gets a new endpoint, and a
send reaches whoever listens at the endpoint it is given, and brings back
whatever acknowledgement they return. Like the real transport it checks
nothing: telling the receiver's acknowledgement from anyone else's is the
caller's job.
"""

import itertools

from source.application.ports.peer_transport import DirectHandler
from source.domain.direct_ack import DirectAck
from source.domain.endpoint import Endpoint
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId

LISTEN_PORT = 7100


class InMemoryPeerNetwork:
    def __init__(self) -> None:
        self._listeners: dict[Endpoint, DirectHandler] = {}
        self._hosts = itertools.count(1)

    def transport_for(self, user: UserId) -> "InMemoryPeerTransport":
        return InMemoryPeerTransport(self)

    def _open(self, handler: DirectHandler) -> Endpoint:
        endpoint = Endpoint(f"peer-{next(self._hosts)}", LISTEN_PORT)
        self._listeners[endpoint] = handler
        return endpoint

    def _close(self, endpoint: Endpoint) -> None:
        self._listeners.pop(endpoint, None)

    def _listener(self, endpoint: Endpoint) -> DirectHandler | None:
        return self._listeners.get(endpoint)


class InMemoryPeerTransport:
    """The transport of ONE client."""

    def __init__(self, network: InMemoryPeerNetwork) -> None:
        self._network = network
        self._endpoint: Endpoint | None = None

    def send_direct(
        self,
        receiver: UserId,
        endpoint: Endpoint,
        envelope: Envelope,
        timeout_ms: int,
    ) -> DirectAck | None:
        handler = self._network._listener(endpoint)
        if handler is None:
            return None  # nobody listens there
        try:
            return handler(envelope)
        except Exception:
            # A failing peer is a normal outcome, not an error: the caller falls back to the mailbox.
            return None

    def start_listening(self, on_envelope: DirectHandler) -> Endpoint:
        self.stop_listening()
        self._endpoint = self._network._open(on_envelope)
        return self._endpoint

    def stop_listening(self) -> None:
        if self._endpoint is not None:
            self._network._close(self._endpoint)
            self._endpoint = None
