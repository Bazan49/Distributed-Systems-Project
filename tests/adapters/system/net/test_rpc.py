"""Our RPC over real TCP: deadlines, nodes down, late answers, classified errors."""

from __future__ import annotations

import contextlib
import logging
import socket
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from source.adapters.system.net import rpc
from source.adapters.system.net.fault_hooks import (
    Action,
    FaultHooks,
    FaultRule,
    Lost,
    destinations,
    write_rules,
)
from source.adapters.system.net.framing import (
    ConnectionClosed,
    FrameTimeout,
    encode_frame,
    read_frame,
    write_frame,
)
from source.adapters.system.net.rpc import (
    Call,
    Outcome,
    Refused,
    Request,
    Response,
    RpcClient,
    RpcServer,
    new_request_id,
)
from source.domain.canonical import FormatError, canonical_json
from source.domain.endpoint import Endpoint
from source.domain.node_replies import (
    MAX_FRAME_BYTES,
    TIMEOUT,
    UNREACHABLE,
    ErrorCode,
    ErrorKind,
    NodeError,
)
from tests.support.logs import has_event


# ============================== helpers ==============================
class Methods:
    """The methods of a test server, counting how often each one ran."""

    def __init__(self) -> None:
        self.runs: dict[str, int] = {}
        self.lock = threading.Lock()

    def _ran(self, name: str) -> None:
        with self.lock:
            self.runs[name] = self.runs.get(name, 0) + 1

    def table(self) -> dict[str, rpc.Method]:
        def echo(args: bytes) -> bytes:
            self._ran("echo")
            return args

        def sleep(args: bytes) -> bytes:
            self._ran("sleep")
            time.sleep(int(args) / 1000)
            return args

        def refuse(args: bytes) -> bytes:
            self._ran("refuse")
            raise Refused(NodeError.of(ErrorCode.DENIED, "replayed"))

        def crash(args: bytes) -> bytes:
            self._ran("crash")
            raise RuntimeError("secret detail")

        def big(args: bytes) -> bytes:
            return b"x" * MAX_FRAME_BYTES

        def not_bytes(args: bytes) -> bytes:
            return "text"  # type: ignore[return-value]

        return {
            "echo": echo,
            "sleep": sleep,
            "refuse": refuse,
            "crash": crash,
            "big": big,
            "not_bytes": not_bytes,
        }


def endpoint_of(server: RpcServer) -> Endpoint:
    return Endpoint("127.0.0.1", server.address[1])


def free_port() -> int:
    """A port where nobody listens (it was free a moment ago)."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port


@pytest.fixture
def methods() -> Methods:
    return Methods()


@pytest.fixture
def server(methods: Methods) -> Iterator[RpcServer]:
    with RpcServer("127.0.0.1", 0, methods.table()) as srv:
        yield srv


@pytest.fixture
def client() -> Iterator[RpcClient]:
    with RpcClient() as cli:
        yield cli


class RawServer:
    """A listener whose connections a test drives by hand (a peer that misbehaves)."""

    def __init__(self, handle: Callable[[socket.socket], None]) -> None:
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.endpoint = Endpoint("127.0.0.1", self.listener.getsockname()[1])
        self.handle = handle
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self) -> None:
        with self.listener:
            sock, _ = self.listener.accept()
            with sock:
                self.handle(sock)

    def join(self) -> None:
        self.thread.join(timeout=5)


def timed(fn: Callable[[], Any]) -> tuple[Any, float]:
    start = time.monotonic()
    value = fn()
    return value, time.monotonic() - start


# ============================ the messages ============================
def test_a_request_goes_there_and_back() -> None:
    request = Request(new_request_id(), "mailbox.fetch", b'{"user":"alice"}', 1500)
    assert Request.from_bytes(request.to_bytes()) == request
    assert len(request.id) == 22


def test_the_request_of_the_spec() -> None:
    """docs/rpc.md, section 3: the example reads as written."""
    data = (
        b'{"args":"","deadline_ms":2000,'
        b'"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","method":"ping","v":1}'
    )
    request = Request.from_bytes(data)
    assert request.method == "ping"
    assert request.args == b""
    assert request.to_bytes() == data


@pytest.mark.parametrize(
    "response",
    [
        Response(new_request_id(), result=b"[]"),
        Response(new_request_id(), error=NodeError.of(ErrorCode.DENIED, "stale")),
        Response(None, error=NodeError.of(ErrorCode.BUSY)),
    ],
)
def test_a_response_goes_there_and_back(response: Response) -> None:
    assert Response.from_bytes(response.to_bytes()) == response


def test_the_responses_of_the_spec() -> None:
    """docs/rpc.md, sections 4 and 4.1."""
    ok = (
        b'{"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","ok":true,'
        b'"result":"eyJub2RlIjoibm9kZS0yIiwidiI6MSwidmFsdWUiOm51bGx9","v":1}'
    )
    error = (
        b'{"error":{"code":"denied","kind":"rejected","message":"rejected_stale"},'
        b'"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","ok":false,"v":1}'
    )
    assert Response.from_bytes(ok).result == b'{"node":"node-2","v":1,"value":null}'
    assert Response.from_bytes(ok).to_bytes() == ok
    assert Response.from_bytes(error).error == NodeError(
        ErrorCode.DENIED, "rejected_stale"
    )
    assert Response.from_bytes(error).to_bytes() == error


def request_json(**overrides: Any) -> bytes:
    obj: dict[str, Any] = {
        "v": 1,
        "id": "q7Hc0mR2u1x9Zk4aP3Lw8A",
        "method": "ping",
        "args": "",
        "deadline_ms": 1000,
    }
    obj.update(overrides)
    return canonical_json({k: v for k, v in obj.items() if v is not ...})


@pytest.mark.parametrize(
    "data",
    [
        b"not json",
        b"[]",
        request_json(v=2),
        request_json(v=True),
        request_json(extra=1),
        request_json(deadline_ms=...),
        request_json(id="short"),
        request_json(id=None),
        request_json(method="Ping"),
        request_json(method="ping."),
        request_json(method="a" * 65),
        request_json(method=7),
        request_json(args="not base64!"),
        request_json(args="QQ=="),  # padding: not the canonical form
        request_json(deadline_ms=0),
        request_json(deadline_ms=60_001),
        request_json(deadline_ms=1.5),
        request_json(deadline_ms=True),
    ],
)
def test_a_request_that_is_not_exact_is_rejected(data: bytes) -> None:
    with pytest.raises(FormatError):
        Request.from_bytes(data)


def test_the_id_of_a_bad_request_is_kept_if_it_can_be_read() -> None:
    assert rpc.request_id_of(request_json(v=2)) == "q7Hc0mR2u1x9Zk4aP3Lw8A"
    assert rpc.request_id_of(request_json(id="short")) is None
    assert rpc.request_id_of(b"not json") is None


@pytest.mark.parametrize(
    "data",
    [
        b'{"id":null,"ok":true,"result":"","v":1}',  # a result answers a request
        b'{"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","ok":1,"result":"","v":1}',
        b'{"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","ok":true,"v":1}',
        b'{"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","ok":true,"result":"","v":2}',
        b'{"id":"q7Hc0mR2u1x9Zk4aP3Lw8A","ok":true,"result":"","error":{},"v":1}',
        b'{"error":{"code":"busy","kind":"rejected","message":""},'
        b'"id":null,"ok":false,"v":1}',  # busy is a node_error
        b'{"error":"busy","id":null,"ok":false,"v":1}',
    ],
)
def test_a_response_that_is_not_exact_is_rejected(data: bytes) -> None:
    with pytest.raises(FormatError):
        Response.from_bytes(data)


def test_messages_cannot_be_built_wrong() -> None:
    with pytest.raises(ValueError):
        Response(new_request_id())  # neither result nor error
    with pytest.raises(ValueError):
        Response(new_request_id(), result=b"", error=NodeError.of(ErrorCode.BUSY))
    with pytest.raises(ValueError):
        Response(new_request_id(), result="text")
    with pytest.raises(ValueError):
        Response(new_request_id(), error="busy")
    with pytest.raises(ValueError):
        Request(new_request_id(), "ping", "text", 10)
    with pytest.raises(ValueError):
        Outcome()
    with pytest.raises(ValueError):
        Outcome(failure="lost")


# ======================== answers of the node ========================
def test_a_call_gets_its_result(server: RpcServer, client: RpcClient) -> None:
    outcome = client.call(endpoint_of(server), "echo", b"hello", 1000)
    assert outcome == Outcome(result=b"hello")
    assert outcome.ok and outcome.answered


def test_many_calls_share_one_connection(server: RpcServer, client: RpcClient) -> None:
    for i in range(20):
        assert client.call(endpoint_of(server), "echo", b"%d" % i, 1000).result == (
            b"%d" % i
        )
    assert len(client._connections) == 1


def test_a_refusal_is_an_answer_not_a_failure(
    server: RpcServer, client: RpcClient
) -> None:
    outcome = client.call(endpoint_of(server), "refuse", b"", 1000)
    assert outcome.error == NodeError(ErrorCode.DENIED, "replayed")
    assert outcome.error.kind is ErrorKind.REJECTED
    assert not outcome.ok and outcome.answered


def test_an_unknown_method_is_rejected(server: RpcServer, client: RpcClient) -> None:
    outcome = client.call(endpoint_of(server), "no.such_method", b"", 1000)
    assert outcome.error is not None
    assert outcome.error.code is ErrorCode.UNKNOWN_METHOD
    assert outcome.answered


@pytest.mark.parametrize("method", ["crash", "big", "not_bytes"])
def test_a_failing_method_is_an_internal_error_without_details(
    server: RpcServer, client: RpcClient, method: str
) -> None:
    outcome = client.call(endpoint_of(server), method, b"", 2000)
    assert outcome.error == NodeError(ErrorCode.INTERNAL, "")
    assert outcome.error.kind is ErrorKind.NODE_ERROR
    assert outcome.answered  # the node is alive: it answered
    # The connection still works after it.
    assert client.call(endpoint_of(server), "echo", b"ok", 1000).result == b"ok"


def test_answers_come_back_in_any_order(server: RpcServer, client: RpcClient) -> None:
    """A slow call does not hold a quick one on the same connection."""
    address = endpoint_of(server)
    slow: list[Outcome] = []
    thread = threading.Thread(
        target=lambda: slow.append(client.call(address, "sleep", b"400", 2000))
    )
    thread.start()
    time.sleep(0.05)
    quick, took = timed(lambda: client.call(address, "echo", b"quick", 2000))
    assert quick.result == b"quick"
    assert took < 0.3
    thread.join()
    assert slow == [Outcome(result=b"400")]
    assert len(client._connections) == 1


# ============================ deadline passed ============================
def test_no_answer_in_time_is_a_timeout(server: RpcServer, client: RpcClient) -> None:
    outcome, took = timed(
        lambda: client.call(endpoint_of(server), "sleep", b"800", 100)
    )
    assert outcome == Outcome(failure=TIMEOUT)
    assert not outcome.answered
    assert 0.09 <= took < 0.4


def test_a_peer_that_never_answers_is_a_timeout(client: RpcClient) -> None:
    peer = RawServer(lambda sock: time.sleep(0.5))
    outcome, took = timed(lambda: client.call(peer.endpoint, "ping", b"", 150))
    assert outcome.failure == TIMEOUT
    assert took < 0.4
    peer.join()


def test_the_server_gets_what_is_left_of_the_deadline_and_no_retry(
    client: RpcClient,
) -> None:
    """deadline_ms is the time left; after the timeout nothing is sent again."""
    received: list[Request] = []
    after: list[object] = []

    def handle(sock: socket.socket) -> None:
        data = read_frame(sock, idle_timeout=2)
        assert data is not None
        received.append(Request.from_bytes(data))
        try:
            after.append(read_frame(sock, idle_timeout=0.8))
        except FrameTimeout:
            after.append("nothing")

    peer = RawServer(handle)
    assert client.call(peer.endpoint, "mailbox.fetch", b"a", 300).failure == TIMEOUT
    peer.join()
    assert len(received) == 1
    assert 200 < received[0].deadline_ms <= 300
    assert received[0].method == "mailbox.fetch"
    assert after == ["nothing"]  # the RPC never repeats a call


def test_a_request_that_expired_in_the_queue_is_not_run(methods: Methods) -> None:
    """One worker, busy: the second request waits past its deadline and is dropped."""
    with (
        RpcServer("127.0.0.1", 0, methods.table(), workers=1) as srv,
        RpcClient() as cli,
    ):
        address = endpoint_of(srv)
        thread = threading.Thread(
            target=cli.call, args=(address, "sleep", b"400", 2000)
        )
        thread.start()
        time.sleep(0.05)
        assert cli.call(address, "echo", b"late", 100).failure == TIMEOUT
        thread.join()
        time.sleep(0.1)
        assert methods.runs.get("echo", 0) == 0  # neither run nor answered
        assert cli.call(address, "echo", b"now", 1000).result == b"now"


# ============================== node down ==============================
def test_nobody_listening_is_unreachable(client: RpcClient) -> None:
    outcome, took = timed(
        lambda: client.call(Endpoint("127.0.0.1", free_port()), "echo", b"", 1000)
    )
    assert outcome == Outcome(failure=UNREACHABLE)
    assert not outcome.answered
    assert took < 0.5  # refused at once: it does not wait for the deadline


def test_a_connection_cut_before_the_answer_is_unreachable(client: RpcClient) -> None:
    peer = RawServer(lambda sock: read_frame(sock, idle_timeout=2))
    outcome, took = timed(lambda: client.call(peer.endpoint, "ping", b"", 2000))
    assert outcome.failure == UNREACHABLE
    assert took < 1
    peer.join()


def test_a_server_that_stops_is_unreachable_and_back_when_it_returns(
    methods: Methods, client: RpcClient
) -> None:
    srv = RpcServer("127.0.0.1", 0, methods.table())
    port = srv.address[1]
    address = Endpoint("127.0.0.1", port)
    assert client.call(address, "echo", b"1", 1000).ok
    srv.close()
    assert client.call(address, "echo", b"2", 1000).failure == UNREACHABLE
    with RpcServer("127.0.0.1", port, methods.table()):
        assert client.call(address, "echo", b"3", 1000).result == b"3"


def test_an_answer_that_is_not_our_rpc_drops_the_connection(client: RpcClient) -> None:
    def handle(sock: socket.socket) -> None:
        read_frame(sock, idle_timeout=2)
        write_frame(sock, b'{"hello":"world"}')
        time.sleep(0.3)

    peer = RawServer(handle)
    assert client.call(peer.endpoint, "ping", b"", 2000).failure == UNREACHABLE
    peer.join()


def test_an_error_without_id_ends_every_call_on_that_connection(
    client: RpcClient,
) -> None:
    """E.g. a server with too many connections answers busy with id null."""

    def handle(sock: socket.socket) -> None:
        read_frame(sock, idle_timeout=2)
        busy = Response(None, error=NodeError.of(ErrorCode.BUSY, "full"))
        write_frame(sock, busy.to_bytes())

    peer = RawServer(handle)
    outcome = client.call(peer.endpoint, "ping", b"", 2000)
    assert outcome.error == NodeError(ErrorCode.BUSY, "full")
    assert outcome.answered  # busy: alive, but not counted for a quorum
    peer.join()


# ============================ late answers ============================
def test_a_late_answer_is_ignored(server: RpcServer, client: RpcClient) -> None:
    """The answer to a call that timed out never reaches another call."""
    address = endpoint_of(server)
    assert client.call(address, "sleep", b"300", 100).failure == TIMEOUT
    assert client.call(address, "echo", b"mine", 1000).result == b"mine"
    time.sleep(0.4)  # the late answer arrives now, and nobody takes it
    assert client.call(address, "echo", b"again", 1000).result == b"again"
    assert len(client._connections) == 1  # the connection survived it


def test_a_late_answer_from_a_raw_peer_is_ignored(client: RpcClient) -> None:
    """Answers for ids nobody waits for, before the right one."""

    def handle(sock: socket.socket) -> None:
        data = read_frame(sock, idle_timeout=2)
        assert data is not None
        request = Request.from_bytes(data)
        stray = Response(new_request_id(), result=b"not yours")
        write_frame(sock, stray.to_bytes())
        write_frame(sock, Response(request.id, result=b"yours").to_bytes())
        time.sleep(0.2)

    peer = RawServer(handle)
    assert client.call(peer.endpoint, "ping", b"", 2000).result == b"yours"
    peer.join()


# ============================ calls in parallel ============================
def as_ok(_key: str, outcome: Outcome) -> Outcome:
    return outcome


def counts_ok(outcome: Outcome) -> bool:
    return outcome.ok


@pytest.fixture
def three(methods: Methods) -> Iterator[list[RpcServer]]:
    servers = [RpcServer("127.0.0.1", 0, methods.table()) for _ in range(3)]
    yield servers
    for each in servers:
        each.close()


def test_parallel_calls_wait_for_the_slowest_not_the_sum(
    three: list[RpcServer], client: RpcClient
) -> None:
    calls = [
        Call(f"n{i}", endpoint_of(srv), "sleep", b"200") for i, srv in enumerate(three)
    ]
    outcomes, took = timed(lambda: client.call_many(calls, 2000, as_ok, counts_ok))
    assert list(outcomes) == ["n0", "n1", "n2"]
    assert all(o.result == b"200" for o in outcomes.values())
    assert took < 0.5  # one round, not three


def test_parallel_calls_return_once_enough_are_valid(
    three: list[RpcServer], client: RpcClient
) -> None:
    calls = [
        Call("fast-1", endpoint_of(three[0]), "echo", b"a"),
        Call("slow", endpoint_of(three[1]), "sleep", b"800"),
        Call("fast-2", endpoint_of(three[2]), "echo", b"b"),
    ]
    outcomes, took = timed(
        lambda: client.call_many(calls, 2000, as_ok, counts_ok, required=2)
    )
    assert took < 0.5
    assert outcomes == {"fast-1": Outcome(result=b"a"), "fast-2": Outcome(result=b"b")}


def test_a_refusal_answers_but_does_not_count(
    three: list[RpcServer], client: RpcClient
) -> None:
    calls = [
        Call("no", endpoint_of(three[0]), "refuse", b""),
        Call("yes", endpoint_of(three[1]), "echo", b""),
        Call("late", endpoint_of(three[2]), "sleep", b"300"),
    ]
    outcomes = client.call_many(calls, 2000, as_ok, counts_ok, required=2)
    assert outcomes["no"].error is not None
    assert outcomes["late"].result == b"300"  # it had to wait for the third


def test_parallel_calls_with_every_kind_of_end(
    three: list[RpcServer], client: RpcClient
) -> None:
    """Not enough valid in time: every call has its outcome, the late ones timeout."""
    calls = [
        Call("ok", endpoint_of(three[0]), "echo", b"x"),
        Call("refused", endpoint_of(three[1]), "refuse", b""),
        Call("slow", endpoint_of(three[2]), "sleep", b"1000"),
        Call("down", Endpoint("127.0.0.1", free_port()), "echo", b""),
    ]
    outcomes, took = timed(
        lambda: client.call_many(calls, 300, as_ok, counts_ok, required=3)
    )
    assert 0.29 <= took < 0.7  # the total deadline, once
    assert outcomes["ok"].ok
    assert outcomes["refused"].error is not None
    assert outcomes["slow"].failure == TIMEOUT
    assert outcomes["down"].failure == UNREACHABLE
    assert list(outcomes) == ["ok", "refused", "slow", "down"]


def test_read_turns_each_outcome_into_the_callers_value(
    three: list[RpcServer], client: RpcClient
) -> None:
    calls = [
        Call(i, endpoint_of(srv), "echo", b"%d" % i) for i, srv in enumerate(three)
    ]
    values = client.call_many(
        calls,
        1000,
        read=lambda key, outcome: (key, outcome.result),
        counts=lambda value: value[1] == b"1",  # only one of them is "valid"
        required=1,
    )
    assert values[1] == (1, b"1")


def test_parallel_call_keys_are_unique(client: RpcClient) -> None:
    address = Endpoint("127.0.0.1", free_port())
    calls = [Call("a", address, "echo", b""), Call("a", address, "echo", b"")]
    with pytest.raises(ValueError, match="own key"):
        client.call_many(calls, 1000, as_ok, counts_ok)


# ============================ bad requests ============================
@pytest.fixture
def raw(server: RpcServer) -> Iterator[socket.socket]:
    sock = socket.create_connection(server.address)
    yield sock
    sock.close()


def answer(sock: socket.socket) -> Response:
    data = read_frame(sock, idle_timeout=2)
    assert data is not None
    return Response.from_bytes(data)


@pytest.mark.parametrize("length", [0, MAX_FRAME_BYTES + 1])
def test_a_bad_frame_is_malformed_and_closes_the_connection(
    raw: socket.socket, length: int
) -> None:
    raw.sendall(length.to_bytes(4, "big"))
    response = answer(raw)
    assert response.id is None
    assert response.error is not None
    assert response.error.code is ErrorCode.MALFORMED
    assert read_frame(raw, idle_timeout=2) is None  # closed


def test_a_bad_request_is_malformed_and_the_connection_goes_on(
    raw: socket.socket,
) -> None:
    raw.sendall(encode_frame(b"not json"))
    first = answer(raw)
    assert first.id is None and first.error is not None
    assert first.error.code is ErrorCode.MALFORMED

    raw.sendall(encode_frame(request_json(method="Bad")))
    second = answer(raw)
    assert second.id == "q7Hc0mR2u1x9Zk4aP3Lw8A"  # its id could be read
    assert second.error is not None and second.error.code is ErrorCode.MALFORMED

    good = Request(new_request_id(), "echo", b"still here", 1000)
    raw.sendall(encode_frame(good.to_bytes()))
    assert answer(raw) == Response(good.id, result=b"still here")


# ============================ the caller's bugs ============================
@pytest.mark.parametrize("timeout_ms", [0, -1, 60_001, 1.5, True])
def test_a_bad_timeout_is_a_bug_of_the_caller(
    client: RpcClient, timeout_ms: Any
) -> None:
    with pytest.raises(ValueError, match="timeout_ms"):
        client.call(Endpoint("127.0.0.1", 1), "echo", b"", timeout_ms)


def test_a_bad_method_name_is_a_bug_of_the_caller(client: RpcClient) -> None:
    with pytest.raises(ValueError, match="method"):
        client.call(Endpoint("127.0.0.1", 1), "Echo", b"", 100)


def test_a_request_too_big_for_a_frame_is_a_bug_of_the_caller(
    server: RpcServer, client: RpcClient, methods: Methods
) -> None:
    """Nothing is sent and nothing stays waiting: the connection is still usable."""
    address = endpoint_of(server)
    assert client.call(address, "echo", b"1", 1000).ok
    too_big = b"x" * MAX_FRAME_BYTES
    with pytest.raises(ValueError, match="frame"):
        client.call(address, "echo", too_big, 1000)
    calls = [Call("a", address, "echo", b"2"), Call("b", address, "echo", too_big)]
    with pytest.raises(ValueError, match="frame"):
        client.call_many(calls, 1000, as_ok, counts_ok)  # then none is made

    assert client._connections[address].waiting == {}
    assert client.call(address, "echo", b"3", 1000).ok
    assert methods.runs == {"echo": 2}


@pytest.mark.parametrize(
    "limits",
    [{"workers": 0}, {"max_connections": 0}, {"max_queued": 0}],
)
def test_a_server_needs_a_worker_and_room_for_one(limits: dict[str, int]) -> None:
    with pytest.raises(ValueError):
        RpcServer("127.0.0.1", 0, {}, **limits)


# ============================ connections ============================
def test_an_idle_connection_is_replaced_before_the_server_closes_it(
    server: RpcServer, client: RpcClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    address = endpoint_of(server)
    assert client.call(address, "echo", b"1", 1000).ok
    first = client._connections[address]
    monkeypatch.setattr(rpc, "CLIENT_IDLE_S", 0.05)
    time.sleep(0.1)
    assert client.call(address, "echo", b"2", 1000).ok
    assert client._connections[address] is not first


def test_the_server_closes_idle_connections(methods: Methods) -> None:
    with RpcServer("127.0.0.1", 0, methods.table(), idle_timeout=0.1) as srv:
        sock = socket.create_connection(srv.address)
        with sock:
            _, took = timed(lambda: read_frame(sock, idle_timeout=2))
            assert took < 1  # closed by the server, not by our own limit


def test_a_call_longer_than_the_idle_time_keeps_its_connection(
    methods: Methods,
) -> None:
    """Idle counts from the last request or answer, never with a call running."""
    with RpcServer("127.0.0.1", 0, methods.table(), idle_timeout=0.2) as srv:
        sock = socket.create_connection(srv.address)
        with sock:
            slow = Request(new_request_id(), "sleep", b"500", 2000)
            sock.sendall(encode_frame(slow.to_bytes()))
            assert answer(sock) == Response(slow.id, result=b"500")  # still open

            time.sleep(0.1)  # 0.6 s since the request, 0.1 s since the answer
            again = Request(new_request_id(), "echo", b"again", 1000)
            sock.sendall(encode_frame(again.to_bytes()))
            assert answer(sock) == Response(again.id, result=b"again")

            closed, took = timed(lambda: read_frame(sock, idle_timeout=2))
            assert closed is None and took < 1  # then idle: closed by the server


def test_closing_the_server_ends_its_connections(
    methods: Methods, client: RpcClient
) -> None:
    srv = RpcServer("127.0.0.1", 0, methods.table())
    address = endpoint_of(srv)
    sock = socket.create_connection(srv.address)
    with sock:
        srv.close()
        srv.close()  # twice is fine
        # A clean end, or a reset if it was not accepted yet: closed either way.
        with contextlib.suppress(ConnectionClosed):
            assert read_frame(sock, idle_timeout=2) is None
        assert client.call(address, "echo", b"", 500).failure == UNREACHABLE


# ====================== failures forced by the test ======================
def test_a_connect_that_does_not_finish_in_time_is_a_timeout(
    client: RpcClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    def never(*_: object, **__: object) -> socket.socket:
        raise TimeoutError("timed out")

    monkeypatch.setattr(socket, "create_connection", never)
    assert client.call(Endpoint("127.0.0.1", 1), "echo", b"", 100).failure == TIMEOUT


def test_no_time_left_to_connect_is_a_timeout(client: RpcClient) -> None:
    address = Endpoint("127.0.0.1", free_port())
    assert client._call(address, "echo", b"", time.monotonic() - 1).failure == TIMEOUT


@pytest.mark.parametrize(
    ("error", "failure"),
    [
        (FrameTimeout("the frame did not go out in time"), TIMEOUT),
        (ConnectionClosed("the peer closed the connection"), UNREACHABLE),
        (OSError("bad file descriptor"), UNREACHABLE),
    ],
)
def test_a_request_that_cannot_be_sent_drops_the_connection(
    server: RpcServer,
    client: RpcClient,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    failure: str,
) -> None:
    address = endpoint_of(server)
    assert client.call(address, "echo", b"", 1000).ok

    def broken(*_: object, **__: object) -> None:
        raise error

    monkeypatch.setattr(rpc, "write_frame", broken)
    assert client.call(address, "echo", b"", 1000).failure == failure
    assert address not in client._connections  # out of step: never reused
    monkeypatch.undo()
    assert client.call(address, "echo", b"again", 1000).result == b"again"


def test_a_response_id_must_be_a_request_id() -> None:
    with pytest.raises(ValueError, match="id"):
        Response("short", result=b"")


# ============================ overload (D16) ============================
BUSY = NodeError.of(ErrorCode.BUSY)


def eventually(check: Callable[[], bool], within: float = 3.0) -> None:
    limit = time.monotonic() + within
    while not check():
        assert time.monotonic() < limit, "it never happened"
        time.sleep(0.02)


def test_a_connection_over_the_limit_is_told_busy_and_the_others_go_on(
    methods: Methods,
) -> None:
    """Acceptance criterion, connections: busy, and it goes on."""
    with (
        RpcServer("127.0.0.1", 0, methods.table(), max_connections=2) as srv,
        RpcClient() as first,
        RpcClient() as second,
        RpcClient() as third,
    ):
        address = endpoint_of(srv)
        assert first.call(address, "echo", b"1", 1000).ok
        assert second.call(address, "echo", b"2", 1000).ok

        outcome, took = timed(lambda: third.call(address, "echo", b"3", 1000))
        assert outcome.error == BUSY
        assert outcome.answered and not outcome.ok  # alive, not counted
        assert took < 0.5  # at once: no queue with no end
        assert methods.runs["echo"] == 2  # never run

        # It goes on serving the connections it has...
        assert first.call(address, "echo", b"1 again", 1000).result == b"1 again"
        assert second.call(address, "echo", b"2 again", 1000).result == b"2 again"
        # ...and once one goes, there is room for another.
        first.close()
        eventually(lambda: third.call(address, "echo", b"3", 1000).ok)


def test_a_connection_turned_away_is_busy_never_unreachable(
    methods: Methods,
) -> None:
    """The server may say busy and close before the request is even sent.

    The call still ends busy: a busy node must never look like a dead one.
    Many rounds, because which comes first depends on the threads.
    """
    with (
        RpcServer("127.0.0.1", 0, methods.table(), max_connections=1) as srv,
        RpcClient() as holder,
    ):
        address = endpoint_of(srv)
        assert holder.call(address, "echo", b"", 1000).ok
        for _ in range(50):
            with RpcClient() as other:
                assert other.call(address, "echo", b"", 1000).error == BUSY


def test_a_request_over_the_queue_limit_is_busy_and_its_connection_goes_on(
    methods: Methods, client: RpcClient
) -> None:
    """Acceptance criterion, queue: busy at once, same connection."""
    with RpcServer("127.0.0.1", 0, methods.table(), workers=1, max_queued=1) as srv:
        address = endpoint_of(srv)
        running = threading.Thread(
            target=client.call, args=(address, "sleep", b"300", 2000)
        )
        running.start()
        time.sleep(0.05)  # the only worker runs it
        waiting = threading.Thread(
            target=client.call, args=(address, "sleep", b"1", 2000)
        )
        waiting.start()
        time.sleep(0.05)  # it waits for the worker: the queue is full
        connection = client._connections[address]

        outcome, took = timed(lambda: client.call(address, "echo", b"x", 2000))
        assert outcome.error == BUSY
        assert took < 0.2  # it did not wait for the worker
        running.join()
        waiting.join()
        assert methods.runs.get("echo", 0) == 0
        assert methods.runs["sleep"] == 2  # the queued one ran after all

        assert client.call(address, "echo", b"now", 1000).result == b"now"
        assert client._connections[address] is connection  # it went on


def test_busy_said_before_a_call_registered_ends_that_call_busy(
    client: RpcClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The connection ended busy before the call could even wait on it."""

    def handle(sock: socket.socket) -> None:
        write_frame(sock, Response(None, error=BUSY).to_bytes())

    peer = RawServer(handle)
    connection = client._connection(peer.endpoint, time.monotonic() + 2)
    eventually(lambda: connection.closed)
    monkeypatch.setattr(client, "_connection", lambda *_: connection)
    assert client.call(peer.endpoint, "ping", b"", 1000).error == BUSY
    peer.join()


def test_a_request_that_cannot_be_sent_gets_the_servers_last_word(
    client: RpcClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The send fails because the server closed after saying busy."""
    said = threading.Event()

    def handle(sock: socket.socket) -> None:
        said.wait(2)
        write_frame(sock, Response(None, error=BUSY).to_bytes())

    def broken(*_: Any, **__: Any) -> None:
        said.set()  # meanwhile the server says busy and closes
        raise BrokenPipeError

    peer = RawServer(handle)
    monkeypatch.setattr(rpc, "write_frame", broken)
    assert client.call(peer.endpoint, "ping", b"", 1000).error == BUSY
    peer.join()


def test_a_request_that_cannot_be_sent_without_a_last_word_is_unreachable(
    client: RpcClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No last word comes: unreachable, after a short wait, not the deadline."""

    def broken(*_: Any, **__: Any) -> None:
        raise BrokenPipeError

    peer = RawServer(lambda sock: read_frame(sock, idle_timeout=2))
    monkeypatch.setattr(rpc, "write_frame", broken)
    outcome, took = timed(lambda: client.call(peer.endpoint, "ping", b"", 3000))
    assert outcome.failure == UNREACHABLE
    assert took < rpc.LAST_WORD_S + 0.5
    client.close()  # the peer then sees the connection end
    peer.join()


def test_a_connection_turned_away_is_logged(
    methods: Methods, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="p08")
    with (
        RpcServer("127.0.0.1", 0, methods.table(), max_connections=1) as srv,
        RpcClient() as holder,
        RpcClient() as other,
    ):
        address = endpoint_of(srv)
        assert holder.call(address, "echo", b"", 1000).ok
        assert other.call(address, "echo", b"", 1000).error == BUSY
    assert has_event(caplog, "rpc.busy", reason="connections")


def test_a_request_over_the_queue_limit_is_logged(
    methods: Methods, client: RpcClient, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="p08")
    with RpcServer("127.0.0.1", 0, methods.table(), workers=1, max_queued=1) as srv:
        address = endpoint_of(srv)
        calls = [
            threading.Thread(target=client.call, args=(address, "sleep", b"200", 2000))
            for _ in range(2)
        ]
        for each in calls:
            each.start()
            time.sleep(0.05)
        assert client.call(address, "echo", b"", 2000).error == BUSY
        for each in calls:
            each.join()
    assert has_event(caplog, "rpc.busy", reason="queue", method="echo")


# =========================== fault injection ===========================
def faulty_client(tmp_path: Path, *rules: FaultRule) -> RpcClient:
    path = tmp_path / "alice.faults"
    write_rules(path, rules)
    return RpcClient(FaultHooks(path))


def to(server: RpcServer) -> tuple[str, ...]:
    return destinations([endpoint_of(server)])


def test_a_blocked_address_is_unreachable_at_once_and_never_called(
    tmp_path: Path, methods: Methods, server: RpcServer
) -> None:
    with faulty_client(tmp_path, FaultRule(to(server), Action.BLOCK)) as cli:
        outcome, took = timed(lambda: cli.call(endpoint_of(server), "echo", b"", 2000))
    assert outcome.failure == UNREACHABLE
    assert took < 0.2
    assert methods.runs.get("echo", 0) == 0


def test_a_rule_for_another_address_changes_nothing(
    tmp_path: Path, server: RpcServer
) -> None:
    rule = FaultRule(("127.0.0.1:1",), Action.BLOCK)
    with faulty_client(tmp_path, rule) as cli:
        assert cli.call(endpoint_of(server), "echo", b"x", 1000).result == b"x"


def test_a_delay_comes_before_the_call(tmp_path: Path, server: RpcServer) -> None:
    rule = FaultRule(to(server), Action.DELAY, ms=300)
    with faulty_client(tmp_path, rule) as cli:
        outcome, took = timed(lambda: cli.call(endpoint_of(server), "echo", b"x", 2000))
    assert outcome.result == b"x"
    assert 0.3 <= took < 0.8


def test_a_delay_longer_than_the_deadline_is_a_timeout_at_the_deadline(
    tmp_path: Path, methods: Methods, server: RpcServer
) -> None:
    rule = FaultRule(to(server), Action.DELAY, ms=2000)
    with faulty_client(tmp_path, rule) as cli:
        outcome, took = timed(lambda: cli.call(endpoint_of(server), "echo", b"", 300))
    assert outcome.failure == TIMEOUT
    assert 0.3 <= took < 0.8
    assert methods.runs.get("echo", 0) == 0


def test_a_lost_request_is_a_timeout_and_the_node_never_sees_it(
    tmp_path: Path, methods: Methods, server: RpcServer
) -> None:
    rule = FaultRule(to(server), Action.DROP, what=Lost.REQUEST)
    with faulty_client(tmp_path, rule) as cli:
        outcome, took = timed(lambda: cli.call(endpoint_of(server), "echo", b"", 300))
    assert outcome.failure == TIMEOUT
    assert 0.3 <= took < 0.8
    assert methods.runs.get("echo", 0) == 0


def test_a_lost_answer_is_a_timeout_but_the_node_did_it(
    tmp_path: Path, methods: Methods, server: RpcServer
) -> None:
    """The method ran; only its answer is lost."""
    rule = FaultRule(to(server), Action.DROP, what=Lost.ANSWER)
    with faulty_client(tmp_path, rule) as cli:
        outcome, took = timed(lambda: cli.call(endpoint_of(server), "echo", b"", 300))
    assert outcome.failure == TIMEOUT
    assert 0.3 <= took < 0.8
    assert methods.runs["echo"] == 1


def test_a_lost_answer_of_a_call_that_got_none_ends_as_it_did(
    tmp_path: Path,
) -> None:
    nobody = Endpoint("127.0.0.1", free_port())
    rule = FaultRule(destinations([nobody]), Action.DROP, what=Lost.ANSWER)
    with faulty_client(tmp_path, rule) as cli:
        outcome, took = timed(lambda: cli.call(nobody, "echo", b"", 2000))
    assert outcome.failure == UNREACHABLE  # refused: no answer to lose
    assert took < 0.5


def test_parallel_calls_obey_the_rule_of_each_address(
    tmp_path: Path, three: list[RpcServer]
) -> None:
    rule = FaultRule(to(three[0]), Action.BLOCK)
    with faulty_client(tmp_path, rule) as cli:
        calls = [
            Call(f"n{i}", endpoint_of(s), "echo", b"") for i, s in enumerate(three)
        ]
        outcomes = cli.call_many(calls, 1000, as_ok, counts_ok)
    assert outcomes["n0"].failure == UNREACHABLE
    assert outcomes["n1"].ok and outcomes["n2"].ok


def test_removing_the_rules_puts_everything_back(
    tmp_path: Path, server: RpcServer
) -> None:
    path = tmp_path / "alice.faults"
    write_rules(path, [FaultRule(to(server), Action.BLOCK)])
    with RpcClient(FaultHooks(path)) as cli:
        assert cli.call(endpoint_of(server), "echo", b"", 1000).failure == UNREACHABLE
        path.unlink()
        assert cli.call(endpoint_of(server), "echo", b"", 1000).ok


def test_each_fault_is_logged(
    tmp_path: Path, server: RpcServer, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="p08")
    with faulty_client(tmp_path, FaultRule(to(server), Action.BLOCK)) as cli:
        cli.call(endpoint_of(server), "echo", b"", 1000)
    assert has_event(
        caplog,
        "fault.applied",
        action="block",
        address=str(endpoint_of(server)),
        method="echo",
    )
