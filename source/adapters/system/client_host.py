"""The client of one device: its lock, its main loop and its API, whatever
carries the calls.

``ClientApp`` is the client's logic and is not thread-safe. A running device
calls it from three places at once, and ``ClientHost`` is what makes that
safe, like an app on a phone:

* it **ticks on its own**: a background thread runs a round of
  ``ClientApp`` every ``tick_interval_ms`` while someone is logged in. That
  pings the nodes when it is due, renews the presence, delivers what is due
  and, right after logging in, collects from the mailboxes (``ClientApp``
  collects on its first tick);
* it **receives direct envelopes**: on login ``ClientApp`` starts listening
  on its peer transport, whose thread hands each envelope to the client;
* it **answers the interface**: register, log in, add contacts, send, read
  the history... each one a call returning plain values.

``ClientHost`` is a plain Python class: it imports nothing of the network.
The device's control server runs it and only carries calls to it.

The host does not build the client: it receives a factory, called once
here, that builds it (stores, cryptography, connections to the nodes) and
receives the host's lock to protect the client from the threads of the
transport. Wiring is the composition root's job, not an adapter's.

Changes: ``wait_for_change`` lets an interface wait until a conversation may
look different (a message stored, a sent message changing state), instead of
asking every second. The host counts the app's change notifications; the call
blocks until the count passes the one the caller already saw. It does not
take the client's lock, so it never holds up the other calls.

Concurrency: every entry (the loop, the interface's calls and the
transport's listening thread) holds the same lock, so the client runs one
call at a time. One wait is left outside it: the ping of the nodes, which
lasts the whole deadline when a node does not answer (a partition, a cut
network). It only waits for the network and changes nothing, so while it
waits a send or a direct envelope goes ahead; what it learnt is noted with
the lock afterwards.
"""

from __future__ import annotations

import threading
from collections.abc import Callable

from source.application.observability import get_logger
from source.application.use_cases.client_app import (
    ClientApp,
    HistoryEntry,
    Profile,
    TickReport,
)
from source.application.use_cases.contacts import AddResult, ContactView
from source.domain.contacts import ContactState
from source.domain.identifiers import MessageId, UserId
from source.domain.messages import OutgoingMessage

__all__ = ["DEFAULT_TICK_INTERVAL_MS", "AppFactory", "ClientHost"]

log = get_logger(__name__)

DEFAULT_TICK_INTERVAL_MS = 500

AppFactory = Callable[[threading.RLock], ClientApp]
"""Builds the client; receives the lock that serialises it."""


class ClientHost:
    """One device's client, its lock and its main loop.

    Args:
        make_app: builds the ``ClientApp``; called once, here.
        tick_interval_ms: how often the loop ticks. ``None`` = no loop: the
            caller ticks with ``tick()`` (tests do, to stay deterministic).
    """

    def __init__(
        self,
        make_app: AppFactory,
        tick_interval_ms: int | None = DEFAULT_TICK_INTERVAL_MS,
    ) -> None:
        if tick_interval_ms is not None and tick_interval_ms < 1:
            raise ValueError(
                "tick_interval_ms must be a positive number of milliseconds"
            )
        self._lock = threading.RLock()
        self._changes = threading.Condition()  # never held with self._lock
        self._version = 0
        self._app = make_app(self._lock)
        self._app.add_change_listener(self._on_change)
        self._stop = threading.Event()
        self._loop: threading.Thread | None = None
        if tick_interval_ms is not None:
            self._loop = threading.Thread(
                target=self._run, args=(tick_interval_ms / 1000,), daemon=True
            )
            self._loop.start()

    # changes
    def _on_change(self) -> None:
        with self._changes:
            self._version += 1
            self._changes.notify_all()

    def wait_for_change(self, after: int, timeout_s: float) -> int:
        """Block until the change count is higher than ``after``; return the count.

        Returns at once if it already is (``after=-1`` gives the current
        count), and after ``timeout_s`` if nothing changed: then the result is
        ``after`` itself. Waiting again with the result never misses a change.
        """
        with self._changes:
            self._changes.wait_for(lambda: self._version > after, timeout=timeout_s)
            return self._version

    # the main loop
    def _run(self, interval_s: float) -> None:
        while not self._stop.wait(interval_s):
            self.tick()

    def tick(self) -> TickReport | None:
        """One round of periodic work; None if nobody is logged in.

        The ping of the nodes, when it is due, runs without the lock (see the
        module docstring). Never raises: a failing round is logged and the
        next one tries again, as the loop must survive a store or network
        error.
        """
        # 1. With the lock: is someone logged in, and is it time to ping? If
        #    so it counts as done at once, so two rounds never both ping.
        with self._lock:
            if not self._app.logged_in:
                return None
            due = self._app.membership_due()
        try:
            # 2. Without the lock: the ping, which may wait the whole deadline
            #    for a node that does not answer. Meanwhile the other calls go
            #    ahead.
            pings = self._app.ping_nodes() if due else None
            # 3. With the lock: note who answered, then the rest of the round.
            #    The user may have logged out during the ping.
            with self._lock:
                if not self._app.logged_in:
                    return None
                return self._app.finish_tick(pings)
        except Exception:
            log.exception("client.tick_failed")
            return None

    def close(self) -> None:
        """Stop the loop and go offline (the inbox disappears). Idempotent."""
        self._stop.set()
        if self._loop is not None and self._loop is not threading.current_thread():
            self._loop.join()
        with self._lock:
            self._app.logout()

    # the client's API, one call at a time
    def is_registered(self) -> bool:
        with self._lock:
            return self._app.is_registered()

    def logged_in(self) -> bool:
        with self._lock:
            return self._app.logged_in

    def register(self, alias: str, password: str) -> Profile:
        with self._lock:
            return self._app.register(alias, password)

    def login(self, password: str) -> Profile:
        with self._lock:
            return self._app.login(password)

    def logout(self) -> None:
        with self._lock:
            self._app.logout()

    def profile(self) -> Profile:
        with self._lock:
            return self._app.profile()

    def add_contact(self, link: str) -> AddResult:
        with self._lock:
            return self._app.add_contact(link)

    def contacts(self, state: ContactState | None = None) -> list[ContactView]:
        with self._lock:
            return self._app.contacts(state)

    def pending_requests(self) -> list[ContactView]:
        with self._lock:
            return self._app.pending_requests()

    def accept(self, user_id: UserId) -> ContactView:
        with self._lock:
            return self._app.accept(user_id)

    def reject(self, user_id: UserId) -> None:
        with self._lock:
            self._app.reject(user_id)

    def remove_contact(self, user_id: UserId) -> bool:
        with self._lock:
            return self._app.remove_contact(user_id)

    def send(self, to: UserId, body: str) -> OutgoingMessage:
        with self._lock:
            return self._app.send(to, body)

    def retry(self, message_id: MessageId) -> OutgoingMessage:
        with self._lock:
            return self._app.retry(message_id)

    def history(self, contact: UserId, limit: int = 50) -> list[HistoryEntry]:
        with self._lock:
            return self._app.history(contact, limit)
