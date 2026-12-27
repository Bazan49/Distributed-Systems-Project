"""Tests of ClientHost: what the host adds around the client.

The host is a lock, a main loop and a set of calls handed to ``ClientApp``.
What the client does with those calls is tested in
``tests/application/use_cases/test_client_app.py``; here a fake client
records them, so each test checks only the host. The device process that
runs it is tested in ``tests/composition/test_device_main.py``.
"""

from __future__ import annotations

import random
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from typing import Any, cast

import pytest

from source.adapters.memory.clock import ManualClock
from source.adapters.memory.crypto import FakeCrypto
from source.adapters.memory.local_store import MemoryLocalStore
from source.adapters.memory.node_gateway import InMemoryNodeGateway
from source.adapters.memory.peer_transport import InMemoryPeerNetwork
from source.adapters.system.client_host import ClientHost
from source.application.use_cases.client_app import ClientApp, ClientPolicy, Profile
from source.domain.contacts import ContactState
from source.domain.identifiers import Alias, MessageId
from source.domain.node_id import NodeId
from source.domain.records import NodeReply
from tests.adapters.cli.support import NODES, PASSWORD, befriend
from tests.support.builders import ALICE, BOB
from tests.support.logs import has_event

PROFILE = Profile(
    user_id=ALICE.user_id,
    alias=Alias("Alice"),
    fingerprint="fingerprint",
    link="p08:contact:link",
)
REPORT = object()  # what the fake client's tick returns
PINGS = [object()]  # what the fake client's ping returns


class FakeApp:
    """Stands in for ``ClientApp``: records every call, answers with markers."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.logged_in = False
        self.ticks = 0
        self.tick_error: Exception | None = None
        self.ping_due = False  # what membership_due answers
        self.on_ping: Callable[[], None] = lambda: None  # runs during the ping
        self.ping_error: Exception | None = None
        self.pings_handed: list[object] = []  # what each round received

    def register(self, alias: str, password: str) -> Profile:
        self.calls.append(("register", (alias, password)))
        self.logged_in = True
        return PROFILE

    def login(self, password: str) -> Profile:
        self.calls.append(("login", (password,)))
        self.logged_in = True
        return PROFILE

    def logout(self) -> None:
        self.calls.append(("logout", ()))
        self.logged_in = False

    def add_change_listener(self, listener: Callable[[], None]) -> None:
        self.listener = listener  # the host subscribes once; not a client call

    def membership_due(self) -> bool:
        return self.ping_due

    def ping_nodes(self) -> object:
        self.on_ping()
        if self.ping_error is not None:
            raise self.ping_error
        return PINGS

    def finish_tick(self, pings: object) -> object:
        self.ticks += 1
        self.pings_handed.append(pings)
        if self.tick_error is not None:
            raise self.tick_error
        return REPORT

    def __getattr__(self, name: str) -> Callable[..., object]:
        def method(*args: Any) -> object:
            self.calls.append((name, args))
            return ("result", name)

        return method


class Built:
    """A host over a fake client, plus the lock the factory received."""

    def __init__(self, tick_interval_ms: int | None = None) -> None:
        self.app = FakeApp()
        self.locks: list[threading.RLock] = []

        def make_app(lock: threading.RLock) -> ClientApp:
            self.locks.append(lock)
            return cast(ClientApp, self.app)

        self.host = ClientHost(make_app, tick_interval_ms)


def test_the_factory_is_called_once_with_the_hosts_lock() -> None:
    built = Built()
    assert len(built.locks) == 1
    assert hasattr(built.locks[0], "acquire")


@pytest.mark.parametrize(
    ("method", "args"),
    [
        ("is_registered", ()),
        ("profile", ()),
        ("add_contact", ("p08:contact:link",)),
        ("contacts", (ContactState.ACTIVE,)),
        ("pending_requests", ()),
        ("accept", (BOB.user_id,)),
        ("remove_contact", (BOB.user_id,)),
        ("send", (BOB.user_id, "hola")),
        ("retry", (MessageId("ab" * 16),)),
        ("history", (BOB.user_id, 10)),
    ],
)
def test_each_call_reaches_the_client_and_returns_its_answer(
    method: str, args: tuple[Any, ...]
) -> None:
    built = Built()
    assert getattr(built.host, method)(*args) == ("result", method)
    assert built.app.calls == [(method, args)]


@pytest.mark.parametrize(
    ("method", "args"),
    [("reject", (BOB.user_id,)), ("logout", ())],
)
def test_calls_without_an_answer_reach_the_client(
    method: str, args: tuple[Any, ...]
) -> None:
    built = Built()
    assert getattr(built.host, method)(*args) is None
    assert built.app.calls == [(method, args)]


@pytest.mark.parametrize(
    ("method", "args"),
    [("register", ("Alice", "password")), ("login", ("password",))],
)
def test_going_online_returns_the_profile(method: str, args: tuple[Any, ...]) -> None:
    built = Built()
    assert getattr(built.host, method)(*args) == PROFILE
    assert built.app.calls == [(method, args)]
    assert built.host.logged_in()


def test_tick_does_nothing_while_logged_out() -> None:
    built = Built()
    assert built.host.tick() is None
    assert built.app.ticks == 0


def test_tick_returns_the_clients_report_while_logged_in() -> None:
    built = Built()
    built.host.login("password")
    assert built.host.tick() is REPORT


def test_the_round_pings_only_when_it_is_due() -> None:
    built = Built()
    built.host.login("password")
    built.host.tick()
    built.app.ping_due = True
    built.host.tick()
    assert built.app.pings_handed == [None, PINGS]


def test_the_ping_runs_without_the_lock() -> None:
    built = Built()
    built.host.login("password")
    built.app.ping_due = True
    free: list[bool] = []

    def another_thread_takes_the_lock() -> None:
        def take() -> None:
            got = built.locks[0].acquire(timeout=1)
            free.append(got)
            if got:
                built.locks[0].release()

        thread = threading.Thread(target=take)
        thread.start()
        thread.join()

    built.app.on_ping = another_thread_takes_the_lock
    assert built.host.tick() is REPORT
    assert free == [True]  # a send would not have waited


def test_logging_out_during_the_ping_ends_the_round() -> None:
    built = Built()
    built.host.login("password")
    built.app.ping_due = True
    built.app.on_ping = built.host.logout
    assert built.host.tick() is None
    assert built.app.ticks == 0


def test_a_failing_ping_is_logged_and_skips_the_round(
    caplog: pytest.LogCaptureFixture,
) -> None:
    built = Built()
    built.host.login("password")
    built.app.ping_due = True
    built.app.ping_error = RuntimeError("network on fire")
    assert built.host.tick() is None
    assert built.app.ticks == 0
    assert has_event(caplog, "client.tick_failed")


def test_a_failing_tick_is_logged_and_does_not_raise(
    caplog: pytest.LogCaptureFixture,
) -> None:
    built = Built()
    built.host.login("password")
    built.app.tick_error = RuntimeError("disk on fire")
    assert built.host.tick() is None
    assert has_event(caplog, "client.tick_failed")


def test_the_loop_ticks_on_its_own_until_closed() -> None:
    built = Built(tick_interval_ms=1)
    built.host.login("password")
    deadline = time.monotonic() + 5
    while built.app.ticks < 3 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert built.app.ticks >= 3
    built.host.close()
    after_close = built.app.ticks
    time.sleep(0.05)
    assert built.app.ticks == after_close
    assert not built.host.logged_in()


def test_close_without_a_loop_logs_out_and_is_idempotent() -> None:
    built = Built()
    built.host.login("password")
    built.host.close()
    built.host.close()
    assert not built.host.logged_in()


def test_the_lock_serialises_the_calls() -> None:
    built = Built()
    done = threading.Event()

    def call() -> None:
        built.host.profile()
        done.set()

    with built.locks[0]:
        threading.Thread(target=call, daemon=True).start()
        time.sleep(0.05)
        assert not done.is_set()  # waits for the lock
    assert done.wait(5)


def test_the_tick_interval_must_be_positive() -> None:
    with pytest.raises(ValueError):
        Built(tick_interval_ms=0)


# ============ with a real client: the ping of a node that does not answer ============
class HangingPing(InMemoryNodeGateway):
    """A cluster whose ping, once told to, hangs like a node that does not answer."""

    def __init__(self) -> None:
        self.clock = ManualClock()
        super().__init__(NODES, self.clock, FakeCrypto())
        self.hang = False
        self.pings = 0
        self.inside = threading.Event()  # a ping is hanging
        self.release = threading.Event()  # let it end

    def ping(self, nodes: Sequence[NodeId], timeout_ms: int) -> list[NodeReply[None]]:
        self.pings += 1
        if self.hang:
            self.inside.set()
            self.release.wait(10)
        return super().ping(nodes, timeout_ms)

    def user(self, alias: str, network: InMemoryPeerNetwork) -> ClientHost:
        store = MemoryLocalStore()
        host = ClientHost(
            lambda _lock: ClientApp(
                crypto=FakeCrypto(),
                store=store,
                clock=self.clock,
                gateway=self,
                peers_for=network.transport_for,
                rng=random.Random(0),
            ),
            tick_interval_ms=None,
        )
        host.register(alias, PASSWORD)
        return host


@pytest.fixture
def cluster() -> Iterator[HangingPing]:
    gateway = HangingPing()
    yield gateway
    gateway.release.set()  # never leave a thread hanging


def a_round_hangs_in_the_ping(
    cluster: HangingPing, host: ClientHost
) -> threading.Thread:
    """Start a round of ``host`` and return once it is waiting in the ping."""
    cluster.clock.advance(ClientPolicy().membership_refresh_ms)  # the ping is due
    cluster.hang = True
    ticking = threading.Thread(target=host.tick, daemon=True)
    ticking.start()
    assert cluster.inside.wait(5)
    return ticking


def test_a_send_does_not_wait_for_the_ping_of_a_node_that_does_not_answer(
    cluster: HangingPing,
) -> None:
    """The plan's "done when" for task 2.4."""
    network = InMemoryPeerNetwork()
    alice, bob = cluster.user("Alice", network), cluster.user("Bob", network)
    befriend(alice, bob)
    ticking = a_round_hangs_in_the_ping(cluster, alice)

    started = time.monotonic()
    alice.send(bob.profile().user_id, "hola")
    took = time.monotonic() - started
    cluster.release.set()
    ticking.join(5)

    assert took < 1  # the ping would hang for up to 10 s
    assert bob.history(alice.profile().user_id)[-1].body == "hola"


def test_a_send_never_pings_the_nodes_itself(cluster: HangingPing) -> None:
    network = InMemoryPeerNetwork()
    alice, bob = cluster.user("Alice", network), cluster.user("Bob", network)
    befriend(alice, bob)
    cluster.clock.advance(ClientPolicy().membership_refresh_ms)  # a ping is due
    before = cluster.pings
    alice.send(bob.profile().user_id, "hola")
    assert cluster.pings == before  # left to the next round


def test_two_rounds_at_once_ping_only_once(cluster: HangingPing) -> None:
    alice = cluster.user("Alice", InMemoryPeerNetwork())
    ticking = a_round_hangs_in_the_ping(cluster, alice)
    pings = cluster.pings

    report = alice.tick()  # e.g. the interface forcing a round meanwhile

    assert report is not None and not report.membership_refreshed
    assert cluster.pings == pings
    cluster.release.set()
    ticking.join(5)
