from collections.abc import Callable
from typing import Protocol, runtime_checkable

from source.domain.direct_ack import DirectAck
from source.domain.endpoint import Endpoint
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId

DirectHandler = Callable[[Envelope], DirectAck]
"""What a listening client does with a direct envelope: store it and return
its signed acknowledgement. Raising means "not stored": no acknowledgement
goes back."""


@runtime_checkable
class PeerTransportPort(Protocol):
    """Direct client-to-client delivery (used when both users are online).

    Adapters: a TCP connection to the receiver's device
    (``TcpPeerTransport``), and one in memory for tests. The transport only
    carries bytes: the envelope one way, the receiver's
    acknowledgement back. Signing the acknowledgement and checking it belong
    to the application, which holds the keys. A failed
    direct send is a normal outcome, not an error: the delivery policy falls
    back to the mailbox.
    """

    def send_direct(
        self,
        receiver: UserId,
        endpoint: Endpoint,
        envelope: Envelope,
        timeout_ms: int,
    ) -> DirectAck | None:
        """Hand ``envelope`` to ``receiver``, at ``endpoint``, within ``timeout_ms``.

        ``endpoint`` comes from the receiver's signed presence. Returns the
        acknowledgement that came back, checked only for its format: anyone
        may be listening at ``endpoint``, so whether it proves the delivery
        is for the caller to check. None if none came (offline, slow, the
        listener refused it, transport error, unreadable answer). Never
        raises for those.
        """
        ...

    def start_listening(self, on_envelope: DirectHandler) -> Endpoint:
        """Start receiving direct envelopes.

        Each one is validated (``Envelope.from_bytes``) and handed to
        ``on_envelope``; the acknowledgement it returns goes back to the
        sender. Returns the endpoint where peers reach this client, to be
        announced in its presence. Listening again replaces the previous
        listener.
        """
        ...

    def stop_listening(self) -> None:
        """Stop receiving. The user then looks offline to direct senders."""
        ...
