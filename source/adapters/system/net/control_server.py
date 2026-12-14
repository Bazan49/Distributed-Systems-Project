"""The device's client over our RPC, for its interfaces: the control port.

``ClientHost`` runs the device; its interfaces (CLI, web, experiments) run in
other processes and call it here, with the formats of ``control_protocol.py``.
It is the "server stub" of the client, as ``node_server.py`` is the node's.

How each answer is classified:

- What the method returned: a ``result`` with its ``value``.
- An error of the client named in ``ERRORS`` (wrong password, unknown
  contact...): a ``result`` with that ``error``. The call went well; that is
  the method's answer.
- ``args`` that cannot be read: the RPC error ``rejected``/``malformed``,
  before the client sees them.
- Anything else the client raises: ``rpc.py`` answers ``node_error``/
  ``internal`` without details, and logs it.

A ``history`` whose entries do not fit in one frame sends the most recent
that fit (``fit_history``).

By default it listens only on ``127.0.0.1``: the interfaces run on the same
machine (in the same container), and nobody else may use the account.
"""

from __future__ import annotations

from typing import Any

from source.adapters.cli.client_api import ClientApi
from source.adapters.system.net.control_protocol import (
    OPERATIONS,
    Operation,
    encode_error,
    fit_history,
)
from source.adapters.system.net.rpc import Method, Refused, RpcServer
from source.domain.canonical import FormatError
from source.domain.endpoint import Endpoint
from source.domain.node_replies import ErrorCode, NodeError

__all__ = ["CONTROL_WORKERS", "LOCAL_HOST", "ControlServer", "control_methods"]

LOCAL_HOST = "127.0.0.1"
# A ``wait_for_change`` holds a worker while it waits: room for a few other
# processes waiting at once, with workers still free for the other calls.
CONTROL_WORKERS = 8


def control_methods(client: ClientApi) -> dict[str, Method]:
    """The table that ``RpcServer`` serves for ``client``: one method per operation.

    The keys are the names in ``OPERATIONS`` (the methods of ``ClientApi``),
    which are also the ``method`` of the requests; each value takes the
    request's ``args`` and returns the bytes of its ``result``.
    """
    return {name: _method(client, op) for name, op in OPERATIONS.items()}


def _method(client: ClientApi, op: Operation) -> Method:
    """The server stub of ``op``: a function that ``RpcServer`` calls with the ``args``.

    The function reads the ``args`` with the format of ``op``, calls the
    method of ``client`` with the same name and writes what it returned. A
    client error listed in ``ERRORS`` is also written as the answer; any
    other exception is left to ``RpcServer``, which answers ``internal``.
    The function only works with bytes: the request, the connection and the
    response belong to ``rpc.py``.
    """

    def run(args: bytes) -> bytes:
        # 1. From bytes to Python values, strictly: exact keys, valid values
        #    and the canonical form. Nothing has reached the client yet.
        try:
            values: tuple[Any, ...] = op.decode_args(args)
        except FormatError as exc:
            # Bytes that do not follow the format: the call is refused with
            # the RPC error ``malformed``, and the client never sees it.
            raise Refused(NodeError.of(ErrorCode.MALFORMED, str(exc))) from exc

        # 2. The wait travels in milliseconds (an exact integer in JSON);
        #    ``ClientHost.wait_for_change`` takes seconds.
        if op.name == "wait_for_change":
            after, wait_ms = values
            values = (after, wait_ms / 1000)

        # 3. The real call: the method of ``ClientHost`` named like the
        #    operation (``"send"`` -> ``client.send(to, body)``).
        try:
            value = getattr(client, op.name)(*values)
        except Exception as exc:
            # 4a. The client refused it (wrong password, unknown contact...):
            #     the call went well, and this error is its answer, written
            #     as ``{"v":1,"error":{...}}`` inside the ``result``.
            answer = encode_error(exc)
            if answer is None:
                # Not a listed error, so a bug: ``RpcServer`` logs it and
                # answers ``internal``, without telling the caller why.
                raise
            return answer

        # 4b. The client did it. A history is cut to the most recent entries
        #     that fit in one frame, so the answer can always be sent.
        if op.name == "history":
            value = fit_history(value)

        # 5. From Python back to bytes: ``{"v":1,"value":...}``. ``RpcServer``
        #    puts them in the ``result`` of the response and sends it.
        return op.encode_result(value)

    return run


class ControlServer:
    """``client`` reachable over RPC at ``host:port`` (``port=0``: a free one).

    It only joins the pieces: the stubs of ``control_methods`` and an
    ``RpcServer`` that serves them, with its own threads, from the moment it
    is built. Closing the server leaves the client running: it belongs to the
    caller.

    Raises:
        OSError: the address cannot be bound (port in use, unknown host...).
    """

    def __init__(
        self,
        client: ClientApi,
        port: int = 0,
        host: str = LOCAL_HOST,
        workers: int = CONTROL_WORKERS,
    ) -> None:
        self._server = RpcServer(host, port, control_methods(client), workers)

    @property
    def endpoint(self) -> Endpoint:
        """The address the interfaces connect to (``TcpRemoteClient``).

        With ``port=0`` it is the only way to learn the port that was given.
        """
        host, port = self._server.address
        return Endpoint(host, port)

    def __enter__(self) -> ControlServer:
        """Use the server in a ``with`` block, already listening."""
        return self

    def __exit__(self, *_: object) -> None:
        """Close the server when the ``with`` block ends, even after an error."""
        self.close()

    def close(self) -> None:
        """Stop answering: no new connections, the open ones closed.

        Calls in progress get no answer (their callers see the client as
        unavailable).
        """
        self._server.close()
