"""The control port: a device's client used from another process, over our RPC.

Real clients on in-memory adapters (``World``), each behind a
``ControlServer`` on a free port of 127.0.0.1; the interfaces reach them
through ``TcpRemoteClient``, as the CLI and the web will.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from datetime import timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest

from source.adapters.cli.app import Cli
from source.adapters.cli.client_api import ClientApi, ClientUnavailableError
from source.adapters.system.client_host import ClientHost
from source.adapters.system.net import tcp_remote_client
from source.adapters.system.net.control_server import ControlServer
from source.adapters.system.net.rpc import Refused, RpcClient, RpcServer
from source.adapters.system.net.tcp_remote_client import ControlError, TcpRemoteClient
from source.application.ports.errors import StoreError, WrongPasswordError
from source.application.use_cases.client_app import NotLoggedInError
from source.application.use_cases.contacts import (
    AddOutcome,
    InvalidLinkError,
    NoPendingRequestError,
)
from source.application.use_cases.identity import (
    AlreadyRegisteredError,
    NotRegisteredError,
    WeakPasswordError,
)
from source.application.use_cases.send_message import (
    ContactNotActiveError,
    UnknownContactError,
    UnknownMessageError,
)
from source.domain.canonical import canonical_json
from source.domain.contacts import ContactState
from source.domain.endpoint import Endpoint
from source.domain.identifiers import MessageId, UserId
from source.domain.node_replies import ErrorCode, NodeError
from tests.adapters.cli.support import (
    PASSWORD,
    Arrives,
    ScriptedConsole,
    World,
    befriend,
)
from tests.adapters.system.net.test_control_protocol import sent

TIMEOUT_MS = 10_000

Serve = Callable[[ClientHost], TcpRemoteClient]


@pytest.fixture
def world() -> World:
    return World()


@pytest.fixture
def servers() -> Iterator[list[ControlServer]]:
    made: list[ControlServer] = []
    yield made
    for server in made:
        server.close()


@pytest.fixture
def serve(servers: list[ControlServer]) -> Iterator[Serve]:
    remotes: list[TcpRemoteClient] = []

    def make(host: ClientHost) -> TcpRemoteClient:
        server = ControlServer(host)
        servers.append(server)
        remote = TcpRemoteClient(server.endpoint, timeout_ms=TIMEOUT_MS)
        remotes.append(remote)
        return remote

    yield make
    for remote in remotes:
        remote.close()


def run(client: ClientApi, *answers: Any) -> ScriptedConsole:
    console = ScriptedConsole(*answers)
    Cli(client, console, device="alice", tz=timezone.utc).run()
    assert console.unused == 0, "the script has more answers than questions"
    return console


# ---------------- the stub ----------------
def test_a_remote_client_is_a_client_api_and_answers(
    world: World, serve: Serve
) -> None:
    alice: ClientApi = serve(world.device())
    assert isinstance(alice, ClientApi)
    assert alice.is_registered() is False
    profile = alice.register("Alice", PASSWORD)
    assert alice.logged_in() and alice.profile() == profile


def test_the_control_port_listens_only_on_this_machine(world: World) -> None:
    with ControlServer(world.device()) as server:
        assert server.endpoint.host == "127.0.0.1"
        assert server.endpoint.port > 0


def test_the_remote_sees_exactly_what_the_device_has(
    world: World, serve: Serve
) -> None:
    alice, bob, carol = world.user("Alice"), world.user("Bob"), world.user("Carol")
    remote = serve(alice)
    befriend(alice, bob)
    bob_id = bob.profile().user_id

    sent = remote.send(bob_id, "hola, Bob")
    assert sent.body == "hola, Bob" and sent.envelope.receiver == bob_id
    assert remote.history(bob_id) == alice.history(bob_id)
    assert remote.history(bob_id, 1) == alice.history(bob_id, 1)
    assert remote.retry(sent.message_id) == alice.retry(sent.message_id)

    added = remote.add_contact(carol.profile().link)
    assert added.outcome is AddOutcome.REQUEST_SENT
    assert remote.contacts() == alice.contacts()
    assert remote.contacts(ContactState.ACTIVE) == alice.contacts(ContactState.ACTIVE)

    carol_remote = serve(carol)
    assert carol_remote.pending_requests() == carol.pending_requests()
    view = carol_remote.accept(alice.profile().user_id)
    assert view.contact.state is ContactState.ACTIVE
    assert remote.remove_contact(carol.profile().user_id) is True
    assert remote.remove_contact(carol.profile().user_id) is False


def test_rejecting_a_request_through_the_remote(world: World, serve: Serve) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    alice.add_contact(bob.profile().link)
    serve(bob).reject(alice.profile().user_id)
    assert bob.pending_requests() == []


def test_a_round_runs_on_the_device_and_its_report_stays_there(
    world: World, serve: Serve, monkeypatch: pytest.MonkeyPatch
) -> None:
    alice = world.user("Alice")
    remote = serve(alice)
    reports: list[object] = []
    tick = alice.tick
    monkeypatch.setattr(alice, "tick", lambda: reports.append(tick()))
    remote.tick()
    assert len(reports) == 1 and reports[0] is not None  # a real round ran


# ---------------- errors ----------------
def test_each_error_of_the_client_arrives_as_itself(world: World, serve: Serve) -> None:
    fresh = serve(world.device())
    with pytest.raises(NotRegisteredError):
        fresh.login(PASSWORD)
    with pytest.raises(WeakPasswordError):
        fresh.register("Alice", "corta")
    with pytest.raises(ValueError) as invalid:
        fresh.register("A" * 65, PASSWORD)
    assert type(invalid.value) is ValueError

    alice, bob = world.user("Alice"), world.user("Bob")
    remote = serve(alice)
    bob_id = bob.profile().user_id
    with pytest.raises(AlreadyRegisteredError):
        remote.register("Alice", PASSWORD)
    with pytest.raises(InvalidLinkError, match="own"):
        remote.add_contact(alice.profile().link)
    with pytest.raises(InvalidLinkError):
        remote.add_contact("esto no es un enlace")
    with pytest.raises(UnknownContactError):
        remote.send(bob_id, "hola")
    with pytest.raises(NoPendingRequestError):
        remote.accept(bob_id)
    with pytest.raises(UnknownMessageError):
        remote.retry(MessageId("ab" * 16))
    remote.add_contact(bob.profile().link)
    with pytest.raises(ContactNotActiveError):
        remote.send(bob_id, "hola")
    remote.logout()
    with pytest.raises(NotLoggedInError):
        remote.profile()
    with pytest.raises(WrongPasswordError):
        remote.login("mala contraseña")
    assert remote.login(PASSWORD) == alice.profile()


def test_a_store_failure_arrives_as_a_store_error(
    world: World, serve: Serve, monkeypatch: pytest.MonkeyPatch
) -> None:
    alice = world.user("Alice")
    remote = serve(alice)

    def broken(*_args: object) -> Any:
        raise StoreError("disk")

    monkeypatch.setattr(alice, "pending_requests", broken)
    with pytest.raises(StoreError, match="disk"):
        remote.pending_requests()


def test_an_unexpected_error_is_not_described(
    world: World, serve: Serve, monkeypatch: pytest.MonkeyPatch
) -> None:
    alice = world.user("Alice")
    remote = serve(alice)

    def broken(*_args: object) -> Any:
        raise RuntimeError("a secret detail")

    monkeypatch.setattr(alice, "profile", broken)
    with pytest.raises(ControlError) as raised:
        remote.profile()
    assert "internal" in str(raised.value)
    assert "secret" not in str(raised.value)
    assert remote.logged_in()  # the device goes on


def test_a_stopped_device_is_unavailable(
    world: World, serve: Serve, servers: list[ControlServer]
) -> None:
    remote = serve(world.device())
    assert remote.is_registered() is False
    servers[-1].close()
    with pytest.raises(ClientUnavailableError):
        remote.is_registered()


def test_nobody_at_the_address_is_unavailable() -> None:
    with ControlServer(World().device()) as server:
        address = server.endpoint
    with (
        TcpRemoteClient(address, timeout_ms=2_000) as remote,
        pytest.raises(ClientUnavailableError),
    ):
        remote.logged_in()


def answering(result: bytes | None = None, error: NodeError | None = None) -> RpcServer:
    """A false device whose ``logged_in`` answers ``result`` or ``error``."""

    def logged_in(_args: bytes) -> bytes:
        if error is not None:
            raise Refused(error)
        assert result is not None
        return result

    return RpcServer("127.0.0.1", 0, {"logged_in": logged_in})


def at(server: RpcServer) -> TcpRemoteClient:
    host, port = server.address
    return TcpRemoteClient(Endpoint(host, port), timeout_ms=TIMEOUT_MS)


@pytest.mark.parametrize(
    "result",
    [
        b'{"v":1,"value":"yes"}',
        b'{"v":2,"value":true}',
        b'{"error":{"message":"x","name":"mystery"},"v":1}',
        b"\x00",
    ],
)
def test_an_unreadable_answer_is_unavailable(result: bytes) -> None:
    with (
        answering(result=result) as server,
        at(server) as remote,
        pytest.raises(ClientUnavailableError, match="unreadable"),
    ):
        remote.logged_in()


@pytest.mark.parametrize(
    "error",
    [
        # The message is never read, even if it looks like an error's name.
        NodeError.of(ErrorCode.DENIED, "wrong_password: x"),
        NodeError.of(ErrorCode.INTERNAL),
        NodeError.of(ErrorCode.BUSY),
    ],
)
def test_an_rpc_error_is_a_control_error(error: NodeError) -> None:
    with (
        answering(error=error) as server,
        at(server) as remote,
        pytest.raises(ControlError),
    ):
        remote.logged_in()


# ---------------- what the server reads ----------------
@pytest.mark.parametrize(
    ("method", "args", "code"),
    [
        ("login", canonical_json({"password": 5}), ErrorCode.MALFORMED),
        ("login", b"", ErrorCode.MALFORMED),
        ("profile", b"{}", ErrorCode.MALFORMED),
        (
            "wait_for_change",
            canonical_json({"after": -1, "wait_ms": 10**9}),
            ErrorCode.MALFORMED,
        ),
        ("shutdown", b"", ErrorCode.UNKNOWN_METHOD),
    ],
)
def test_bad_requests_are_refused_before_the_client_sees_them(
    world: World, method: str, args: bytes, code: ErrorCode
) -> None:
    alice = world.user("Alice")
    with ControlServer(alice) as server, RpcClient() as rpc:
        outcome = rpc.call(server.endpoint, method, args, TIMEOUT_MS)
    assert outcome.error is not None and outcome.error.code is code
    assert alice.logged_in()


# ---------------- what fits in a frame ----------------
class LongHistory:
    """A client whose conversation has more long texts than a frame holds."""

    def __init__(self) -> None:
        self.entries = [sent(f"{i}" + "ñ" * 8_000) for i in range(40)]

    def history(self, contact: UserId, limit: int) -> list[Any]:
        return self.entries


def test_a_long_history_brings_the_most_recent_entries_that_fit(
    servers: list[ControlServer],
) -> None:
    client = LongHistory()
    server = ControlServer(cast(ClientApi, client))
    servers.append(server)
    with TcpRemoteClient(server.endpoint, timeout_ms=TIMEOUT_MS) as remote:
        got = remote.history(UserId("a" * 64), 50)
    assert 0 < len(got) < len(client.entries)
    assert got == client.entries[-len(got) :]


def test_an_argument_too_long_to_send_fails_as_with_the_client_itself(
    world: World, serve: Serve
) -> None:
    alice = serve(world.device())
    with pytest.raises(WrongPasswordError):
        alice.login("x" * 2_000_000)
    assert alice.is_registered() is False  # nothing was sent: the stub goes on


# ---------------- waiting for changes ----------------
def test_waiting_for_a_change_wakes_up_when_a_message_arrives(
    world: World, serve: Serve
) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    remote = serve(alice)
    before = remote.wait_for_change(-1, 0)
    assert remote.wait_for_change(before, 0.2) == before  # nothing happened

    got: list[int] = []
    waiter = threading.Thread(
        target=lambda: got.append(remote.wait_for_change(before, 30))
    )
    waiter.start()
    time.sleep(0.2)
    started = time.monotonic()
    bob.send(alice.profile().user_id, "¿me lees?")
    waiter.join(10)

    assert got and got[0] > before
    assert time.monotonic() - started < 2  # woke up for the message


def test_a_wait_longer_than_one_call_lasts_the_whole_time_asked_for(
    world: World, serve: Serve, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tcp_remote_client, "MAX_WAIT_MS", 200)  # 5 calls of 0.2 s
    remote = serve(world.user("Alice"))
    before = remote.wait_for_change(-1, 0)
    started = time.monotonic()
    assert remote.wait_for_change(before, 1.0) == before
    assert 1.0 <= time.monotonic() - started < 2


def test_the_last_call_of_a_wait_covers_what_is_left_rounded_up(
    world: World, serve: Serve, monkeypatch: pytest.MonkeyPatch
) -> None:
    """200.4 ms left is a call of 201 ms: 200 would end the wait too early."""
    remote = serve(world.user("Alice"))
    monkeypatch.setattr(
        tcp_remote_client, "time", SimpleNamespace(monotonic=lambda: 100.0)
    )
    asked: list[int] = []

    def call(method: str, after: int, wait_ms: int, timeout_ms: int) -> int:
        asked.append(wait_ms)
        return after  # no change

    monkeypatch.setattr(remote, "_call", call)
    assert remote.wait_for_change(7, 0.2004) == 7
    assert asked == [201]


def test_a_change_during_a_later_call_of_a_long_wait_wakes_it_up(
    world: World, serve: Serve, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tcp_remote_client, "MAX_WAIT_MS", 200)
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    remote = serve(alice)
    before = remote.wait_for_change(-1, 0)

    got: list[int] = []
    waiter = threading.Thread(
        target=lambda: got.append(remote.wait_for_change(before, 30))
    )
    waiter.start()
    time.sleep(0.7)  # past the first calls of 0.2 s
    started = time.monotonic()
    bob.send(alice.profile().user_id, "¿me lees?")
    waiter.join(10)

    assert got and got[0] > before
    assert time.monotonic() - started < 2


def test_a_wait_of_zero_answers_at_once_with_the_current_count(
    world: World, serve: Serve
) -> None:
    remote = serve(world.user("Alice"))
    started = time.monotonic()
    now = remote.wait_for_change(-1, 0)
    assert remote.wait_for_change(now, 0) == now
    assert time.monotonic() - started < 1


# ---------------- the CLI over the control port ----------------
def test_the_cli_works_over_the_control_port(world: World, serve: Serve) -> None:
    alice, bob = world.device(), world.user("Bob")
    remote = serve(alice)

    def bob_accepts() -> str:
        bob.accept(alice.profile().user_id)
        return "1"  # conversations

    out = run(
        remote,
        "Alice",
        PASSWORD,
        PASSWORD,
        "2",
        bob.profile().link,
        bob_accepts,
        "1",  # Bob
        "hola, Bob",
        Arrives(lambda: bob.send(alice.profile().user_id, "hola, Alice")),
        "x" * 20_000,  # too long: a ValueError of the device
        None,  # Esc
        "2",
        "esto no es un enlace",
        "0",
    )
    assert "Account created. Hi, Alice!" in out.output
    assert "Request sent to Bob" in out.output
    assert any(line.endswith("You  hola, Bob  ✓✓") for line in out.lines)
    assert any(line.endswith("Bob  hola, Alice") for line in out.lines)
    assert "The message is empty or too long." in out.output
    assert "The link is not valid" in out.output
    assert out.redraws == 1


def test_the_cli_closes_when_the_device_stops(
    world: World, serve: Serve, servers: list[ControlServer]
) -> None:
    remote = serve(world.user("Alice"))

    def the_device_stops() -> str:
        servers[-1].close()
        return "4"  # the profile

    out = run(remote, the_device_stops)
    assert "stopped responding" in out.output
    assert out.lines[-1] == "Goodbye."
