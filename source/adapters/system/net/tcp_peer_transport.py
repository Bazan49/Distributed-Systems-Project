"""``TcpPeerTransport``: direct delivery between devices, over our RPC.

The ``PeerTransportPort`` without Ray. A listening device runs an
``RpcServer`` with a single method, ``deliver``:

* ``args``: the envelope (``Envelope.to_bytes``);
* ``result``: the receiver's acknowledgement (``DirectAck.to_bytes``).

How one direct send works:

1. The sender calls ``deliver`` at the endpoint of the receiver's presence,
   waiting at most ``timeout_ms`` (1.5 s by the delivery policy).
2. The receiver reads the envelope strictly; bytes that are not a valid
   envelope are refused as ``malformed`` and the client never sees them.
3. It hands the envelope to the client (holding ``guard``), which stores it
   and returns its signed acknowledgement: that is the ``result``. If the
   client raises, nothing was stored and the call is refused (``denied``).
4. The sender reads the acknowledgement (``DirectAck.from_bytes``) and
   returns it. No answer, an error or unreadable bytes give None, never an
   exception, and the sender uses the mailboxes.

The transport checks no signature: whoever listens at the endpoint may have
answered, and only the application, which holds the keys, can tell the
receiver's acknowledgement from a false one (``check_direct_ack``).

A send that timed out is not cancelled: its envelope may still be stored
later. That is harmless. The same envelope also goes through the mailboxes,
and the receiver drops duplicates by message id.

Each device holds its own lock while it sends, and the receiver's handler
waits for the receiver's lock. Two devices sending to each other at once may
each wait for the other until the deadline; both then use the mailboxes.
"""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext
from typing import Any

from source.adapters.system.net.rpc import (
    MAX_DEADLINE_MS,
    Method,
    Refused,
    RpcClient,
    RpcServer,
)
from source.application.observability import get_logger
from source.application.ports.peer_transport import DirectHandler
from source.domain.canonical import is_int
from source.domain.direct_ack import DirectAck
from source.domain.endpoint import Endpoint
from source.domain.envelope import Envelope
from source.domain.identifiers import UserId
from source.domain.node_replies import ErrorCode, NodeError

__all__ = ["DELIVER", "TcpPeerTransport", "check_hosts"]

log = get_logger(__name__)

DELIVER = "deliver"
ANY_HOST = "0.0.0.0"  # noqa: S104 - compared, never bound here


def check_hosts(host: str, advertised_host: str | None) -> None:
    """Can a device listen on ``host`` and be announced as ``advertised_host``?

    Raises:
        ValueError: ``host`` is ``0.0.0.0`` without ``advertised_host``, or the
            host to announce is not a valid host name or address.
    """
    if host == ANY_HOST and advertised_host is None:
        raise ValueError(f"listening on {ANY_HOST} needs a host to advertise")
    # Any valid port (the real one is not chosen yet): only the host is checked.
    Endpoint(advertised_host or host, 1)


class TcpPeerTransport:
    """``PeerTransportPort`` over TCP: the direct transport of ONE device.

    Args:
        host: where to listen. ``0.0.0.0`` listens on every interface, and
            then ``advertised_host`` is required.
        port: where to listen; ``0`` picks a free port on each
            ``start_listening``.
        advertised_host: the host peers use to reach this device, announced
            in its presence (in Docker, the container's name). ``None``:
            ``host`` itself.
        guard: held while the client's handler runs, so that envelopes are
            received one at a time and never while the client is busy with
            other work (the client is not thread-safe). ``None`` = no guard.
        rpc: the RPC client for sending, if shared with other parts of the
            device; ``None`` makes one, closed by ``close``.

    Raises:
        ValueError: see ``check_hosts``.
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        advertised_host: str | None = None,
        guard: AbstractContextManager[Any] | None = None,
        rpc: RpcClient | None = None,
    ) -> None:
        check_hosts(host, advertised_host)
        self._host = host
        self._port = port
        self._advertised_host = advertised_host
        self._guard: AbstractContextManager[Any] = (
            guard if guard is not None else nullcontext()
        )
        self._owns_rpc = rpc is None
        self._rpc = rpc if rpc is not None else RpcClient()
        self._server: RpcServer | None = None

    def __enter__(self) -> TcpPeerTransport:
        """Use the transport in a ``with`` block."""
        return self

    def __exit__(self, *_: object) -> None:
        """Close the transport when the ``with`` block ends, even after an error."""
        self.close()

    def close(self) -> None:
        """Stop listening, and close the RPC client if this transport made it."""
        self.stop_listening()
        if self._owns_rpc:
            self._rpc.close()

    # sending
    def send_direct(
        self,
        receiver: UserId,
        endpoint: Endpoint,
        envelope: Envelope,
        timeout_ms: int,
    ) -> DirectAck | None:
        """Call ``deliver`` at ``endpoint``; the acknowledgement that came back, if any.

        Raises:
            ValueError: ``timeout_ms`` is not a non-negative integer (a bug
                of the caller).
        """
        if not is_int(timeout_ms) or timeout_ms < 0:
            raise ValueError("timeout_ms must be a non-negative integer (milliseconds)")
        if timeout_ms == 0:
            return None
        outcome = self._rpc.call(
            endpoint, DELIVER, envelope.to_bytes(), min(timeout_ms, MAX_DEADLINE_MS)
        )
        if outcome.result is None:
            log.debug(
                "direct.unreachable",
                msg=envelope.message_id.value,
                endpoint=str(endpoint),
                reason=outcome.failure
                or (outcome.error.code.value if outcome.error else None),
            )
            return None
        try:
            return DirectAck.from_bytes(outcome.result)
        except ValueError:  # FormatError included: not an acknowledgement
            log.warning(
                "direct.unreadable_ack",
                msg=envelope.message_id.value,
                endpoint=str(endpoint),
            )
            return None

    # receiving
    def start_listening(self, on_envelope: DirectHandler) -> Endpoint:
        """Open the server that takes direct envelopes; where peers reach it.

        Listening again replaces the previous server and handler.

        Raises:
            OSError: the address cannot be bound (port in use, unknown host...).
        """
        self.stop_listening()
        self._server = RpcServer(
            self._host, self._port, {DELIVER: self._deliver(on_envelope)}
        )
        host, port = self._server.address
        endpoint = Endpoint(self._advertised_host or host, port)
        log.info("direct.listening", endpoint=str(endpoint))
        return endpoint

    def stop_listening(self) -> None:
        """Close the server: from then on, senders get no acknowledgement.

        A delivery in progress gets no answer. Idempotent.
        """
        server, self._server = self._server, None
        if server is not None:
            server.close()
            log.info("direct.stopped")

    def _deliver(self, handler: DirectHandler) -> Method:
        """The RPC method ``deliver``: envelope bytes in, acknowledgement bytes out."""

        def deliver(args: bytes) -> bytes:
            # 1. Only a valid envelope reaches the client.
            try:
                envelope = Envelope.from_bytes(args)
            except ValueError as exc:  # FormatError included
                raise Refused(NodeError.of(ErrorCode.MALFORMED, str(exc))) from exc

            # 2. The client stores it and signs the acknowledgement, one
            #    envelope at a time and never while it is busy with other work.
            try:
                with self._guard:
                    ack = handler(envelope)
            except Exception as exc:
                # Not stored: no acknowledgement, the sender uses the mailboxes.
                log.debug(
                    "direct.not_settled",
                    msg=envelope.message_id.value,
                    reason=type(exc).__name__,
                )
                raise Refused(NodeError.of(ErrorCode.DENIED, "not stored")) from exc

            # 3. The acknowledgement is the answer.
            return ack.to_bytes()

        return deliver
