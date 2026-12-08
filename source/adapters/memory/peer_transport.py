"""In-memory fake of direct client-to-client delivery.

One ``InMemoryPeerNetwork`` plays "the network"; each client gets its own
transport from ``network.transport_for(user)``.

Like a real listener, every ``start_listening`` gets a new endpoint, and a
send reaches whoever listens at the endpoint it is given. It counts as
delivered only if that is the receiver: the real transport demands the
receiver's signed acknowledgement, which nobody else can produce.
"""

import itertools
from collections.abc import Callable

from source.domain.endpoint import Endpoint
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from source.domain.records import DirectSendResult

Handler = Callable[[Envelope], None]

LISTEN_PORT = 7100


class InMemoryPeerNetwork:
    def __init__(self) -> None:
        self._listeners: dict[Endpoint, tuple[UserId, Handler]] = {}
        self._hosts = itertools.count(1)

    def transport_for(self, user: UserId) -> "InMemoryPeerTransport":
        return InMemoryPeerTransport(self, user)

    def _open(self, user: UserId, handler: Handler) -> Endpoint:
        endpoint = Endpoint(f"peer-{next(self._hosts)}", LISTEN_PORT)
        self._listeners[endpoint] = (user, handler)
        return endpoint

    def _close(self, endpoint: Endpoint) -> None:
        self._listeners.pop(endpoint, None)

    def _listener(self, endpoint: Endpoint) -> tuple[UserId, Handler] | None:
        return self._listeners.get(endpoint)


class InMemoryPeerTransport:
    """The transport of ONE client (``user``)."""

    def __init__(self, network: InMemoryPeerNetwork, user: UserId) -> None:
        self._network = network
        self._user = user
        self._endpoint: Endpoint | None = None

    def send_direct(
        self,
        receiver: UserId,
        endpoint: Endpoint,
        envelope: Envelope,
        timeout_ms: int,
    ) -> DirectSendResult:
        listener = self._network._listener(endpoint)
        if listener is None:
            return DirectSendResult.UNREACHABLE  # nobody listens there
        user, handler = listener
        if user != receiver:
            return DirectSendResult.UNREACHABLE  # someone else: no valid ack
        try:
            handler(envelope)
        except Exception:
            # A failing peer is a normal outcome, not an error: the caller falls back to the mailbox.
            return DirectSendResult.UNREACHABLE
        return DirectSendResult.DELIVERED

    def start_listening(self, on_envelope: Handler) -> Endpoint:
        self.stop_listening()
        self._endpoint = self._network._open(self._user, on_envelope)
        return self._endpoint

    def stop_listening(self) -> None:
        if self._endpoint is not None:
            self._network._close(self._endpoint)
            self._endpoint = None
