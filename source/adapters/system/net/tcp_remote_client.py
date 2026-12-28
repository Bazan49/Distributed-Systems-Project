"""``TcpRemoteClient``: a device's client, reached at its control port.

How an interface (CLI, web, an experiment) uses a client that runs in another
process: every method is one RPC call to the device's ``ControlServer``,
waiting for its answer (a long ``wait_for_change`` is several calls in a
row). It is the "client stub".

* An error the client raised (wrong password, invalid link...) arrives by
  name in the answer and is raised again with its class and its text (a
  subclass, as the listed class it belongs to), so the interface sees what
  it would see with a client in its own process.
* If the device does not answer (stopped, or too slow), or answers something
  that cannot be read, the call raises ``ClientUnavailableError``.
* An RPC error (the call could not be served) raises ``ControlError``. Its
  ``message`` only goes into the exception's text: nothing decides on it.

A call that got no answer is never repeated: a send that got no answer may
have been done.
"""

from __future__ import annotations

import math
import time
from typing import Any

from source.adapters.cli.client_api import ClientUnavailableError
from source.adapters.system.net.control_protocol import (
    ANSWER_MARGIN_MS,
    MAX_WAIT_MS,
    OPERATIONS,
)
from source.adapters.system.net.rpc import MAX_DEADLINE_MS, RpcClient
from source.application.use_cases.client_app import HistoryEntry, Profile
from source.application.use_cases.contacts import AddResult, ContactView
from source.domain.canonical import FormatError
from source.domain.contacts import ContactState
from source.domain.endpoint import Endpoint
from source.domain.identifiers import MessageId, UserId
from source.domain.messages import OutgoingMessage

__all__ = ["ControlError", "TcpRemoteClient"]


class ControlError(Exception):
    """The device could not serve the call (an RPC error: malformed, internal...)."""


class TcpRemoteClient:
    """The client of a device, at its control port ``address``.

    ``timeout_ms`` (60 s by default) is how long each call may wait for its
    answer; ``wait_for_change`` waits instead as long as asked plus
    ``ANSWER_MARGIN_MS``. It is generous because some calls take time on the
    device, but not endless: a device that stopped ends in
    ``ClientUnavailableError``. Safe to share between threads; close
    it when done.
    """

    def __init__(self, address: Endpoint, timeout_ms: int = MAX_DEADLINE_MS) -> None:
        self._address = address
        self._timeout_ms = timeout_ms
        self._rpc = RpcClient()

    def __enter__(self) -> TcpRemoteClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._rpc.close()

    def _call(self, name: str, *args: Any, timeout_ms: int | None = None) -> Any:
        """Call operation ``name`` on the device and return its value.

        The arguments are written with the operation's format (an argument
        too long to send raises the client's error before anything is sent),
        and the call waits ``timeout_ms``, or the client's own if not given.
        The value comes back as the client would return it; otherwise:

        * the client refused it: its error is raised again;
        * the answer cannot be read, or none came: ``ClientUnavailableError``;
        * the device could not serve the call: ``ControlError``.
        """
        # The format of this operation: how its arguments and answer are written.
        op = OPERATIONS[name]
        # One RPC call; the outcome has exactly one of result, error, failure.
        outcome = self._rpc.call(
            self._address, name, op.encode_args(*args), timeout_ms or self._timeout_ms
        )
        # The device ran the operation: the result holds its value or its error.
        if outcome.result is not None:
            try:
                answer = op.decode_answer(outcome.result)
            except FormatError as exc:
                # Bytes that do not follow the format: no answer we can trust.
                raise ClientUnavailableError(f"unreadable answer: {exc}") from exc
            # The client refused it (wrong password...): the same error, here.
            if answer.error is not None:
                raise answer.error
            # The client did it: its value, already as Python objects.
            return answer.value
        # The device got the call but could not serve it (malformed, internal...).
        if outcome.error is not None:
            raise ControlError(f"{outcome.error.code.value}: {outcome.error.message}")
        # No answer at all (unreachable or timeout); never repeated, see above.
        raise ClientUnavailableError(f"the client did not answer: {outcome.failure}")

    # account
    def is_registered(self) -> bool:
        result: bool = self._call("is_registered")
        return result

    def logged_in(self) -> bool:
        result: bool = self._call("logged_in")
        return result

    def register(self, alias: str, password: str) -> Profile:
        result: Profile = self._call("register", alias, password)
        return result

    def login(self, password: str) -> Profile:
        result: Profile = self._call("login", password)
        return result

    def logout(self) -> None:
        self._call("logout")

    def profile(self) -> Profile:
        result: Profile = self._call("profile")
        return result

    # contacts
    def add_contact(self, link: str) -> AddResult:
        result: AddResult = self._call("add_contact", link)
        return result

    def contacts(self, state: ContactState | None = None) -> list[ContactView]:
        result: list[ContactView] = self._call("contacts", state)
        return result

    def pending_requests(self) -> list[ContactView]:
        result: list[ContactView] = self._call("pending_requests")
        return result

    def accept(self, user_id: UserId) -> ContactView:
        result: ContactView = self._call("accept", user_id)
        return result

    def reject(self, user_id: UserId) -> None:
        self._call("reject", user_id)

    def remove_contact(self, user_id: UserId) -> bool:
        result: bool = self._call("remove_contact", user_id)
        return result

    # conversations
    def send(self, to: UserId, body: str) -> OutgoingMessage:
        result: OutgoingMessage = self._call("send", to, body)
        return result

    def retry(self, message_id: MessageId) -> OutgoingMessage:
        result: OutgoingMessage = self._call("retry", message_id)
        return result

    def history(self, contact: UserId, limit: int = 50) -> list[HistoryEntry]:
        result: list[HistoryEntry] = self._call("history", contact, limit)
        return result

    # network
    def tick(self) -> None:
        """Run one round on the device now; its report stays there."""
        self._call("tick")

    # changes
    def wait_for_change(self, after: int, timeout_s: float) -> int:
        """Block until the device's count passes ``after``, or ``timeout_s`` ends.

        Each call to the device waits at most ``MAX_WAIT_MS`` (see
        ``control_protocol``), so a longer wait is made of several calls in a
        row: it ends at the first change, or when the whole time asked for
        has passed, as with a client in this process.
        """
        deadline = time.monotonic() + max(timeout_s, 0.0)
        while True:
            # Rounded UP: the last call must cover what is left, or the
            # whole wait would end up to 1 ms before the time asked for.
            left_ms = max(math.ceil((deadline - time.monotonic()) * 1000), 0)
            wait_ms = min(left_ms, MAX_WAIT_MS)
            version: int = self._call(
                "wait_for_change", after, wait_ms, timeout_ms=wait_ms + ANSWER_MARGIN_MS
            )
            if version > after or wait_ms == left_ms:
                return version
