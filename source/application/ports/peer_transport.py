from collections.abc import Callable
from typing import Protocol, runtime_checkable

from source.domain.endpoint import Endpoint
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from source.domain.records import DirectSendResult


@runtime_checkable
class PeerTransportPort(Protocol):
    """Direct client-to-client delivery (used when both users are online).

    Phase 1 adapter: Ray actor to actor. Phase 2: our own connection. A failed
    direct send is a normal outcome, not an error: the delivery policy falls
    back to the mailbox.
    """

    def send_direct(
        self,
        receiver: UserId,
        endpoint: Endpoint,
        envelope: Envelope,
        timeout_ms: int,
    ) -> DirectSendResult:
        """Try to hand ``envelope`` to ``receiver``, at ``endpoint``, within ``timeout_ms``.

        ``endpoint`` comes from the receiver's signed presence. Returns
        ``DELIVERED`` only if ``receiver`` itself stored the envelope: whoever
        else answers at ``endpoint`` does not count. Any failure (offline,
        slow, someone else listening, transport error) is ``UNREACHABLE``.
        Never raises for those.
        """
        ...

    def start_listening(self, on_envelope: Callable[[Envelope], None]) -> Endpoint:
        """Start receiving direct envelopes.

        Returns the endpoint where peers reach this client, to be announced
        in its presence. Listening again replaces the previous listener.
        """
        ...

    def stop_listening(self) -> None:
        """Stop receiving. The user then looks offline to direct senders."""
        ...
