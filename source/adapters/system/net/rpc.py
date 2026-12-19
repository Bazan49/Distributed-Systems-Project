"""Our own RPC over TCP: requests with a deadline, classified answers, no retries.

``docs/phase-2/formato-rpc.md`` (sections 3 to 6) is the contract; this module
carries it out on top of ``framing.py``. It knows nothing of nodes or
devices: a method is a name, its arguments and its result are bytes. What is
inside those bytes is decided by whoever uses it (``node_replies.py`` for the
service nodes).

Server (``RpcServer``)
======================

- One thread accepts connections; one thread per connection reads its frames;
  a fixed pool of worker threads runs the methods. So one connection can
  carry several requests at once, and their answers may come back in another
  order (the client pairs them by ``id``).
- Each request gets a local limit, ``arrival + deadline_ms``. A worker that
  takes a request whose limit has already passed drops it without answering:
  the client stopped waiting.
- A method returns its result bytes, or raises ``Refused`` with the
  ``NodeError`` to send. Any other exception becomes ``node_error``/
  ``internal``, logged here and never described to the client.
- A bad frame (empty or too large) gets ``rejected``/``malformed`` with
  ``id: null`` and the connection is closed. A request that is not valid
  gets ``rejected``/``malformed`` (with its ``id`` if it could be read), and
  the connection goes on: the frames are still in step.
- An idle connection is closed: no call of it in progress, and nothing for
  ``idle_timeout`` (30 s) since its last request or its last answer. A call
  that runs longer than that keeps its connection open until it answers.
- Overload has two limits, and past each the server answers
  ``node_error``/``busy`` at once instead of making the client wait in a
  queue with no end. It goes on serving everyone else:

  * ``max_connections`` open at once: one more gets ``busy`` with
    ``id: null`` and is closed, before any of its requests is read.
  * ``max_queued`` requests waiting for a worker: one more gets ``busy``
    with its own ``id``, and its connection goes on.

  ``busy`` is an answer: the node is alive (membership), but it does not
  count for a quorum. Whether to try again later is decided above.

Client (``RpcClient``)
======================

- One connection per address, reused by every call and shared by threads;
  a reader thread hands each answer to the call with that ``id``. An answer
  nobody waits for (its call already timed out) is ignored.
- A connection with no call waiting is not reused after ``CLIENT_IDLE_S``
  (20 s) since its last request or answer: the server, which counts from
  the same moments, keeps it 10 s longer, so a request never meets that
  close.
- ``call`` waits at most its ``timeout_ms`` in total: connecting, sending
  and the answer. It sends what is LEFT of it as ``deadline_ms``.
- ``call_many`` sends every call at the same time with one total deadline,
  and returns as soon as ``required`` of them are valid. The rest are not
  cancelled (cancelling does not undo); if they answer later, the answer is
  ignored.
- Nothing is ever retried here (D11): a repeated call is a decision of the
  layer above, with a new request.
- With fault injection (``fault_hooks.py``), each call first asks the rules
  for its address: ``block`` ends it as ``unreachable`` at once, ``delay``
  waits before it starts, ``drop`` loses the request or the answer and ends
  it as ``timeout`` at its deadline.
- A connection the server closes with a last word for it (``busy`` with
  ``id: null``) ends every call on it with that word, even a call that had
  not been sent yet: a busy node must never look like a dead one.

What a call can end in (``Outcome``), section 5 of the spec:

=====================  ======================================  =============
``Outcome``            When                                     Node alive?
=====================  ======================================  =============
``result``             the method did it                        yes
``error`` (rejected)   the node said no                         yes
``error`` (node_error) the node could not do it (busy/internal) yes
``unreachable``        refused or cut before the answer         no
``timeout``            the deadline passed with no answer       no
=====================  ======================================  =============
"""

from __future__ import annotations

import contextlib
import queue
import re
import secrets
import socket
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Generic, TypeVar

from source.adapters.system.net.fault_hooks import (
    Action,
    FaultHooks,
    FaultRule,
    Lost,
)
from source.adapters.system.net.framing import (
    BODY_TIMEOUT_S,
    IDLE_TIMEOUT_S,
    FrameError,
    FrameIdle,
    FrameRejected,
    FrameTimeout,
    read_frame,
    write_frame,
)
from source.application.observability import get_logger
from source.domain.canonical import (
    FormatError,
    b64d,
    b64e,
    canonical_json,
    is_int,
    parse_json_object,
    require_keys,
)
from source.domain.endpoint import Endpoint
from source.domain.node_replies import (
    MAX_FRAME_BYTES,
    TIMEOUT,
    UNREACHABLE,
    ErrorCode,
    NodeError,
)

K = TypeVar("K")
R = TypeVar("R")

log = get_logger(__name__)

RPC_VERSION = 1
MAX_DEADLINE_MS = 60_000
MAX_METHOD_LENGTH = 64
METHOD_PATTERN = re.compile(r"[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*")
REQUEST_ID_BYTES = 16  # 22 characters in base64url
# The client stops reusing a connection idle for this long, well before the
# server closes it (IDLE_TIMEOUT_S). Both count from the last request or
# answer, so a new request never races against that close.
CLIENT_IDLE_S = IDLE_TIMEOUT_S * 2 / 3
# Overload limits of a server (D16), past which it answers busy.
MAX_CONNECTIONS = 128  # open at once
MAX_QUEUED = 256  # requests waiting for a worker
# How long the accept thread tries to tell a connection it turns away that
# the server is busy: the answer is tiny and fits in the socket's buffer.
BUSY_WRITE_TIMEOUT_S = 1.0
# A call whose request could not be sent because the server closed waits
# this long for the server's last word (busy) before calling it unreachable.
LAST_WORD_S = 0.5


# ============================ the messages ============================
def new_request_id() -> str:
    return b64e(secrets.token_bytes(REQUEST_ID_BYTES))


def _is_request_id(value: Any) -> bool:
    try:
        return len(b64d(value)) == REQUEST_ID_BYTES
    except FormatError:
        return False


@dataclass(frozen=True)
class Request:
    """A call: ``method(args)``, with ``deadline_ms`` left to answer it."""

    id: str
    method: str
    args: bytes
    deadline_ms: int

    def __post_init__(self) -> None:
        if not _is_request_id(self.id):
            raise ValueError("id must be 16 bytes in base64url")
        if (
            not isinstance(self.method, str)
            or len(self.method) > MAX_METHOD_LENGTH
            or not METHOD_PATTERN.fullmatch(self.method)
        ):
            raise ValueError(f"not a method name: {self.method!r}")
        if not isinstance(self.args, bytes):
            raise ValueError("args must be bytes")
        if not is_int(self.deadline_ms) or not (
            1 <= self.deadline_ms <= MAX_DEADLINE_MS
        ):
            raise ValueError(f"deadline_ms must be from 1 to {MAX_DEADLINE_MS}")

    def to_bytes(self) -> bytes:
        return canonical_json(
            {
                "v": RPC_VERSION,
                "id": self.id,
                "method": self.method,
                "args": b64e(self.args),
                "deadline_ms": self.deadline_ms,
            }
        )

    @classmethod
    def from_bytes(cls, data: bytes) -> Request:
        """Read a request strictly.

        Raises:
            FormatError: not exactly a valid request. ``request_id_of`` still
                tells which ``id`` to answer to, if it can be read.
        """
        obj = parse_json_object(data, MAX_FRAME_BYTES)
        require_keys(obj, {"v", "id", "method", "args", "deadline_ms"})
        if not is_int(obj["v"]) or obj["v"] != RPC_VERSION:
            raise FormatError("unsupported RPC version")
        try:
            return cls(obj["id"], obj["method"], b64d(obj["args"]), obj["deadline_ms"])
        except ValueError as exc:
            if isinstance(exc, FormatError):
                raise
            raise FormatError(str(exc)) from exc


def request_id_of(data: bytes) -> str | None:
    """The ``id`` of a request that is not valid, if it can be read at all."""
    try:
        obj = parse_json_object(data, MAX_FRAME_BYTES)
    except FormatError:
        return None
    value = obj.get("id")
    return value if _is_request_id(value) else None


@dataclass(frozen=True)
class Response:
    """The answer to a request: ``result`` bytes, or a classified ``error``.

    ``id`` is ``None`` only for an error about a request that could not be
    read (or a connection the server will not serve).
    """

    id: str | None
    result: bytes | None = None
    error: NodeError | None = None

    def __post_init__(self) -> None:
        if (self.result is None) == (self.error is None):
            raise ValueError("a response has either a result or an error")
        if self.result is not None and not isinstance(self.result, bytes):
            raise ValueError("result must be bytes")
        if self.error is not None and not isinstance(self.error, NodeError):
            raise ValueError("error must be a NodeError")
        if self.id is None:
            if self.error is None:
                raise ValueError("a result always answers a request id")
        elif not _is_request_id(self.id):
            raise ValueError("id must be 16 bytes in base64url")

    @property
    def ok(self) -> bool:
        return self.result is not None

    def to_bytes(self) -> bytes:
        obj: dict[str, Any] = {"v": RPC_VERSION, "id": self.id, "ok": self.ok}
        if self.result is not None:
            obj["result"] = b64e(self.result)
        elif self.error is not None:
            obj["error"] = self.error.to_json()
        return canonical_json(obj)

    @classmethod
    def from_bytes(cls, data: bytes) -> Response:
        """Read a response strictly.

        Raises:
            FormatError: not exactly a valid response.
        """
        obj = parse_json_object(data, MAX_FRAME_BYTES)
        ok = obj.get("ok")
        if ok is True:
            require_keys(obj, {"v", "id", "ok", "result"})
        elif ok is False:
            require_keys(obj, {"v", "id", "ok", "error"})
        else:
            raise FormatError("ok must be true or false")
        if not is_int(obj["v"]) or obj["v"] != RPC_VERSION:
            raise FormatError("unsupported RPC version")
        try:
            if ok:
                return cls(obj["id"], result=b64d(obj["result"]))
            return cls(obj["id"], error=NodeError.from_json(obj["error"]))
        except ValueError as exc:
            if isinstance(exc, FormatError):
                raise
            raise FormatError(str(exc)) from exc


@dataclass(frozen=True)
class Outcome:
    """How a call ended, as the caller sees it (exactly one field is set)."""

    result: bytes | None = None
    error: NodeError | None = None
    failure: str | None = None  # UNREACHABLE or TIMEOUT: no answer at all

    def __post_init__(self) -> None:
        if sum(x is not None for x in (self.result, self.error, self.failure)) != 1:
            raise ValueError("an outcome is a result, an error or a failure")
        if self.failure not in (None, UNREACHABLE, TIMEOUT):
            raise ValueError("a failure is 'unreachable' or 'timeout'")

    @property
    def ok(self) -> bool:
        return self.result is not None

    @property
    def answered(self) -> bool:
        """The node answered (result or error): it is alive, for membership."""
        return self.failure is None

    @classmethod
    def of(cls, response: Response) -> Outcome:
        return cls(result=response.result, error=response.error)


UNREACHABLE_OUTCOME = Outcome(failure=UNREACHABLE)
TIMEOUT_OUTCOME = Outcome(failure=TIMEOUT)


class Refused(Exception):
    """Raised by a method to answer with this error instead of a result."""

    def __init__(self, error: NodeError) -> None:
        super().__init__(f"{error.kind.value}:{error.code.value}: {error.message}")
        self.error = error


# A method of the server: the request's ``args`` in, the result bytes out.
Method = Callable[[bytes], bytes]


# ============================== the server ==============================
class _ServerConnection:
    """One accepted connection: its socket, its writers' lock, and its calls.

    It counts its calls in progress (queued or running) and remembers its
    last activity (a request read, a call ended), to know when it is idle.
    """

    def __init__(self, sock: socket.socket, peer: Any) -> None:
        # The reader and the writers each use their own socket object: a
        # timeout belongs to the object (see framing.py, "Threads").
        sock.settimeout(IDLE_TIMEOUT_S)
        self.sock = sock
        self.writer = sock.dup()
        self.peer = peer
        self.write_lock = threading.Lock()
        self.closed = False
        self._lock = threading.Lock()
        self._calls = 0
        self._last_activity = time.monotonic()

    def activity(self, calls: int = 0) -> None:
        """Something happened now; ``calls`` started (+1) or ended (-1)."""
        with self._lock:
            self._calls += calls
            self._last_activity = time.monotonic()

    def idle_left(self, idle_timeout: float) -> float:
        """How long it may still wait for a request before it is idle.

        With a call in progress, never idle: a whole ``idle_timeout`` more.
        """
        with self._lock:
            if self._calls > 0:
                return idle_timeout
            return idle_timeout - (time.monotonic() - self._last_activity)

    def send(self, response: Response) -> None:
        """Write one response; on any failure, close the connection."""
        try:
            data = response.to_bytes()
            with self.write_lock:
                if self.closed:
                    return
                write_frame(self.writer, data, timeout=BODY_TIMEOUT_S)
        except (FrameError, OSError, ValueError):
            self.close()

    def close(self) -> None:
        self.closed = True
        with contextlib.suppress(OSError):
            self.sock.shutdown(socket.SHUT_RDWR)  # wakes its reader thread
        self.sock.close()
        self.writer.close()


@dataclass
class _Job:
    connection: _ServerConnection
    request: Request
    limit: float  # time.monotonic() after which nobody waits for the answer


class RpcServer:
    """Serve ``methods`` on ``host:port`` with a pool of worker threads.

    At most ``max_connections`` connections open and ``max_queued`` requests
    waiting for a worker; past either, the server answers ``busy`` (D16).

    ``port=0`` picks a free port; ``address`` gives the one in use. Binding to
    ``0.0.0.0`` is allowed here (to listen on every interface), even though
    nobody can connect to that address.
    """

    def __init__(
        self,
        host: str,
        port: int,
        methods: Mapping[str, Method],
        workers: int = 8,
        idle_timeout: float = IDLE_TIMEOUT_S,
        max_connections: int = MAX_CONNECTIONS,
        max_queued: int = MAX_QUEUED,
    ) -> None:
        if workers < 1:
            raise ValueError("at least one worker")
        if max_connections < 1 or max_queued < 1:
            raise ValueError("the overload limits must be at least 1")
        self._methods = dict(methods)
        self._idle_timeout = idle_timeout
        self._max_connections = max_connections
        self._max_queued = max_queued
        self._queued = 0  # requests in _jobs that no worker has taken yet
        self._listener = socket.create_server((host, port))
        self._listener.settimeout(0.2)  # how often the accept loop looks at _stop
        self._jobs: queue.Queue[_Job | None] = queue.Queue()
        self._stop = threading.Event()
        self._connections: set[_ServerConnection] = set()
        self._lock = threading.Lock()
        self._threads = [
            threading.Thread(target=self._work, name="rpc-worker", daemon=True)
            for _ in range(workers)
        ]
        self._threads.append(
            threading.Thread(target=self._accept, name="rpc-accept", daemon=True)
        )
        for thread in self._threads:
            thread.start()

    @property
    def address(self) -> tuple[str, int]:
        host, port = self._listener.getsockname()[:2]
        return host, port

    def __enter__(self) -> RpcServer:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        """Stop accepting, close every connection and stop the workers."""
        if self._stop.is_set():
            return
        self._stop.set()
        with contextlib.suppress(OSError):
            # Wakes the accept thread at once on Linux; elsewhere it notices
            # within its 0.2 s timeout.
            self._listener.shutdown(socket.SHUT_RDWR)
        self._listener.close()
        with self._lock:
            connections = list(self._connections)
        for connection in connections:
            connection.close()
        for _ in self._threads:
            self._jobs.put(None)
        for thread in self._threads:
            thread.join(timeout=2)

    # ---- connections ----
    def _accept(self) -> None:
        while not self._stop.is_set():
            try:
                sock, peer = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:  # the listener was closed
                return
            with self._lock:
                if self._stop.is_set():
                    _close_socket(sock)
                    return
                full = len(self._connections) >= self._max_connections
                if not full:
                    connection = _ServerConnection(sock, peer)
                    self._connections.add(connection)
            if full:
                # Outside the lock: telling it may take a moment.
                log.warning("rpc.busy", reason="connections", peer=peer)
                _turn_away(sock)
                continue
            threading.Thread(
                target=self._serve, args=(connection,), name="rpc-conn", daemon=True
            ).start()

    def _serve(self, connection: _ServerConnection) -> None:
        """Read the frames of one connection and queue its requests."""
        try:
            while not self._stop.is_set():
                left = connection.idle_left(self._idle_timeout)
                if left <= 0:
                    return  # idle: no call in progress, nothing for a while
                try:
                    data = read_frame(connection.sock, left)
                except FrameIdle:
                    continue  # nothing read: see again if it is idle
                except FrameRejected as exc:
                    log.warning(
                        "rpc.bad_frame", peer=connection.peer, length=exc.length
                    )
                    connection.send(_malformed(None, str(exc)))
                    return
                except (FrameError, OSError):
                    return  # cut, or too slow in the middle of a frame
                if data is None:
                    return  # the client closed: the normal end
                arrival = time.monotonic()
                try:
                    request = Request.from_bytes(data)
                except FormatError as exc:
                    connection.activity()
                    connection.send(_malformed(request_id_of(data), str(exc)))
                    continue
                limit = arrival + request.deadline_ms / 1000
                connection.activity(calls=+1)  # ends in _work, answered or not
                if not self._enqueue(_Job(connection, request, limit)):
                    log.warning(
                        "rpc.busy",
                        reason="queue",
                        peer=connection.peer,
                        method=request.method,
                    )
                    connection.send(
                        Response(request.id, error=NodeError.of(ErrorCode.BUSY))
                    )
                    connection.activity(calls=-1)
        finally:
            connection.close()
            with self._lock:
                self._connections.discard(connection)

    # ---- the work ----
    def _enqueue(self, job: _Job) -> bool:
        """Queue ``job`` for a worker, unless ``max_queued`` already wait."""
        with self._lock:
            if self._queued >= self._max_queued:
                return False
            self._queued += 1
        self._jobs.put(job)
        return True

    def _work(self) -> None:
        while True:
            job = self._jobs.get()
            if job is None:
                return
            with self._lock:
                self._queued -= 1
            try:
                if time.monotonic() > job.limit:
                    log.debug(
                        "rpc.expired",
                        method=job.request.method,
                        peer=job.connection.peer,
                    )
                    continue  # nobody is waiting: neither run it nor answer
                job.connection.send(self._run(job.request))
            finally:
                job.connection.activity(calls=-1)

    def _run(self, request: Request) -> Response:
        method = self._methods.get(request.method)
        if method is None:
            return Response(
                request.id,
                error=NodeError.of(ErrorCode.UNKNOWN_METHOD, request.method),
            )
        try:
            result = method(request.args)
            if not isinstance(result, bytes):
                raise TypeError("a method returns bytes")
            response = Response(request.id, result=result)
            if len(response.to_bytes()) > MAX_FRAME_BYTES:
                raise ValueError("the result does not fit in one frame")
        except Refused as refused:
            return Response(request.id, error=refused.error)
        except Exception:  # anything else: logged, never described to the client
            log.exception("rpc.method_failed", method=request.method)
            return Response(request.id, error=NodeError.of(ErrorCode.INTERNAL))
        return response


def _turn_away(sock: socket.socket) -> None:
    """Tell a connection over the limit that the server is busy, and close it.

    The answer has ``id: null``: it is about the connection, not a request,
    and no request of it is read.
    """
    busy = Response(None, error=NodeError.of(ErrorCode.BUSY))
    with contextlib.suppress(FrameError, OSError):
        write_frame(sock, busy.to_bytes(), timeout=BUSY_WRITE_TIMEOUT_S)
    _close_socket(sock)


def _close_socket(sock: socket.socket) -> None:
    with contextlib.suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)
    sock.close()


def _malformed(request_id: str | None, message: str) -> Response:
    return Response(request_id, error=NodeError.of(ErrorCode.MALFORMED, message))


# ============================== the client ==============================
@dataclass
class _Waiting:
    """A call waiting for its answer on a connection."""

    done: threading.Event = field(default_factory=threading.Event)
    outcome: Outcome | None = None


class _ClientConnection:
    """One connection to an address: its writers, and a reader of answers."""

    def __init__(self, sock: socket.socket, address: Endpoint) -> None:
        # The reader thread and the callers each use their own socket object.
        self.sock = sock
        self.writer = sock.dup()
        self.address = address
        self.write_lock = threading.Lock()
        self.lock = threading.Lock()
        self.waiting: dict[str, _Waiting] = {}
        self.closed = False
        # How it ended: what a call that comes too late for it gets.
        self.ended = UNREACHABLE_OUTCOME
        self.last_used = time.monotonic()
        threading.Thread(target=self._read, name="rpc-client", daemon=True).start()

    def usable(self) -> bool:
        with self.lock:
            idle = (
                not self.waiting and time.monotonic() - self.last_used > CLIENT_IDLE_S
            )
            return not self.closed and not idle

    def expect(self, request_id: str) -> _Waiting:
        """Register a call; raises ``ConnectionError`` if it already ended.

        Then ``ended`` says how: e.g. the server said busy before this call
        could even be sent.
        """
        with self.lock:
            if self.closed:
                raise ConnectionError("the connection is closed")
            waiting = self.waiting[request_id] = _Waiting()
            self.last_used = time.monotonic()
            return waiting

    def forget(self, request_id: str) -> None:
        """The call stopped waiting: an answer for it will be ignored."""
        with self.lock:
            self.waiting.pop(request_id, None)

    def _deliver(self, request_id: str, outcome: Outcome) -> None:
        with self.lock:
            self.last_used = time.monotonic()
            waiting = self.waiting.pop(request_id, None)
        if waiting is None:
            log.debug("rpc.late_answer", address=str(self.address))
            return
        waiting.outcome = outcome
        waiting.done.set()

    def _read(self) -> None:
        """Hand each answer to its call until the connection ends."""
        failure = UNREACHABLE_OUTCOME
        try:
            while True:
                data = read_frame(self.sock, idle_timeout=None)
                if data is None:
                    return
                try:
                    response = Response.from_bytes(data)
                except FormatError as exc:
                    log.warning(
                        "rpc.bad_response", address=str(self.address), error=str(exc)
                    )
                    return  # this peer does not speak our RPC: drop the connection
                if response.id is None:
                    # About the connection, not one request (e.g. busy, or a
                    # request it could not read); the server closes after it.
                    failure = Outcome.of(response)
                    return
                self._deliver(response.id, Outcome.of(response))
        except (FrameError, OSError):
            return
        finally:
            self.close(failure)

    def close(self, outcome: Outcome = UNREACHABLE_OUTCOME) -> None:
        """Close; every call still waiting ends with ``outcome``.

        The first close decides ``ended``; a later one changes nothing.
        """
        with self.lock:
            if not self.closed:
                self.ended = outcome
            else:
                outcome = self.ended
            self.closed = True
            waiting, self.waiting = self.waiting, {}
        with contextlib.suppress(OSError):
            self.sock.shutdown(socket.SHUT_RDWR)
        self.sock.close()
        self.writer.close()
        for each in waiting.values():
            each.outcome = outcome
            each.done.set()


@dataclass(frozen=True)
class Call(Generic[K]):
    """One call of ``RpcClient.call_many``; ``key`` names its outcome."""

    key: K
    address: Endpoint
    method: str
    args: bytes


class RpcClient:
    """Make calls; safe to share between threads. Close it when done.

    ``faults``: the rules of fault injection (``fault_hooks.py``), asked
    before every call; None (the default) is no fault at all.
    """

    def __init__(self, faults: FaultHooks | None = None) -> None:
        self._connections: dict[Endpoint, _ClientConnection] = {}
        self._lock = threading.Lock()
        self._faults = faults

    def __enter__(self) -> RpcClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            connections, self._connections = list(self._connections.values()), {}
        for connection in connections:
            connection.close()

    def call(
        self, address: Endpoint, method: str, args: bytes, timeout_ms: int
    ) -> Outcome:
        """Call ``method(args)`` at ``address``, waiting at most ``timeout_ms``.

        Never raises for what happens on the network: that is the ``Outcome``.

        Raises:
            ValueError: ``timeout_ms`` is not from 1 to 60 000, ``method``
                is not a valid name, or the request does not fit in one
                frame (bugs of the caller: nothing is sent).
        """
        _check_timeout(timeout_ms)
        _check_request(method, args)
        return self._call(address, method, args, time.monotonic() + timeout_ms / 1000)

    def call_many(
        self,
        calls: Sequence[Call[K]],
        timeout_ms: int,
        read: Callable[[K, Outcome], R],
        counts: Callable[[R], bool],
        required: int | None = None,
    ) -> dict[K, R]:
        """Make every call at once, with ``timeout_ms`` for all of them.

        ``read`` turns each outcome into the caller's value (for a node:
        checking the result, into a ``NodeReply``) and ``counts`` says if that
        value is a valid answer. Returns when ``required`` values count, or
        when every call has ended, or when the deadline passes:

        - each call that ended has its value;
        - when the deadline passes first, each call still out has
          ``read(key, timeout)``;
        - when ``required`` was reached first, the calls still out are left
          out. They are not cancelled: their answers, if any, are ignored.

        Raises:
            ValueError: as ``call``, for any of the calls (then none is
                made), or two calls share a key.
        """
        _check_timeout(timeout_ms)
        keys = [c.key for c in calls]
        if len(set(keys)) != len(keys):
            raise ValueError("each call needs its own key")
        for each in calls:
            _check_request(each.method, each.args)
        deadline = time.monotonic() + timeout_ms / 1000
        finished: queue.Queue[tuple[K, Outcome]] = queue.Queue()

        def run(each: Call[K]) -> None:
            outcome = self._call(each.address, each.method, each.args, deadline)
            finished.put((each.key, outcome))

        for each in calls:
            threading.Thread(
                target=run, args=(each,), name="rpc-call", daemon=True
            ).start()

        values: dict[K, R] = {}
        valid = 0
        while len(values) < len(calls) and (required is None or valid < required):
            left = deadline - time.monotonic()
            try:
                key, outcome = finished.get(timeout=max(left, 0))
            except queue.Empty:
                break
            values[key] = read(key, outcome)
            valid += counts(values[key])
        if required is None or valid < required:
            for key in keys:
                if key not in values:
                    values[key] = read(key, TIMEOUT_OUTCOME)
        return {key: values[key] for key in keys if key in values}

    # ---- one call ----
    def _call(
        self, address: Endpoint, method: str, args: bytes, deadline: float
    ) -> Outcome:
        _check_method(method)
        rule = self._faults.rule_for(address) if self._faults is not None else None
        if rule is None:
            return self._send(address, method, args, deadline)
        return self._with_fault(rule, address, method, args, deadline)

    def _with_fault(
        self,
        rule: FaultRule,
        address: Endpoint,
        method: str,
        args: bytes,
        deadline: float,
    ) -> Outcome:
        """The call to ``address`` as ``rule`` breaks it (``fault_hooks.py``)."""
        log.debug(
            "fault.applied",
            action=rule.action.value,
            address=str(address),
            method=method,
        )
        if rule.action is Action.BLOCK:
            return UNREACHABLE_OUTCOME  # as if nothing listened
        if rule.action is Action.DELAY:
            time.sleep(max(min(rule.ms / 1000, deadline - time.monotonic()), 0))
            return self._send(address, method, args, deadline)
        # A drop. A lost request is never sent: the node never sees it. A lost
        # answer is: the node does it, and what it answers never arrives.
        if rule.what is Lost.ANSWER:
            outcome = self._send(address, method, args, deadline)
            if not outcome.answered:
                return outcome  # nothing came back to lose
        time.sleep(max(deadline - time.monotonic(), 0))  # waited for in vain
        return TIMEOUT_OUTCOME

    def _send(
        self, address: Endpoint, method: str, args: bytes, deadline: float
    ) -> Outcome:
        """The call itself, with no fault."""
        try:
            connection = self._connection(address, deadline)
        except TimeoutError:
            return TIMEOUT_OUTCOME
        except OSError:
            return UNREACHABLE_OUTCOME
        left_ms = int((deadline - time.monotonic()) * 1000)
        if left_ms < 1:
            return TIMEOUT_OUTCOME
        request = Request(new_request_id(), method, args, min(left_ms, MAX_DEADLINE_MS))
        data = request.to_bytes()  # fits: checked by call / call_many
        try:
            waiting = connection.expect(request.id)
        except ConnectionError:
            self._drop(connection)
            return connection.ended  # e.g. busy, said before this call was sent
        try:
            try:
                with connection.write_lock:
                    write_frame(connection.writer, data, timeout=left_ms / 1000)
            except (FrameError, OSError) as exc:
                if isinstance(exc, FrameTimeout):
                    # Part of a frame may have left: the stream is out of step.
                    connection.close()
                    self._drop(connection)
                    return TIMEOUT_OUTCOME
                # The server closed. Its reader may still be reading the
                # server's last word (busy), which then ends this call.
                waiting.done.wait(min(max(deadline - time.monotonic(), 0), LAST_WORD_S))
                connection.close()
                self._drop(connection)
                return waiting.outcome or UNREACHABLE_OUTCOME
            waiting.done.wait(max(deadline - time.monotonic(), 0))
        finally:
            # Whatever happened, it stops waiting: an answer for it will be
            # ignored, and the connection can be seen idle again.
            connection.forget(request.id)
        return (
            waiting.outcome
            if waiting.done.is_set() and waiting.outcome
            else (TIMEOUT_OUTCOME)
        )

    def _connection(self, address: Endpoint, deadline: float) -> _ClientConnection:
        """A usable connection to ``address``: the open one, or a new one.

        Raises:
            TimeoutError: it could not connect before the deadline.
            OSError: the connection was refused or failed.
        """
        with self._lock:
            connection = self._connections.get(address)
        if connection is not None and connection.usable():
            return connection
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("no time left to connect")
        sock = socket.create_connection((address.host, address.port), timeout=left)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        new = _ClientConnection(sock, address)
        with self._lock:
            old = self._connections.get(address)
            if old is not None and old is not connection and old.usable():
                keep = old  # another thread connected meanwhile: use that one
            else:
                self._connections[address] = keep = new
        if keep is not new:
            new.close()
        # A replaced connection is not closed here: a call may have just taken
        # it. It ends by itself when the server closes it for being idle.
        return keep

    def _drop(self, connection: _ClientConnection) -> None:
        with self._lock:
            if self._connections.get(connection.address) is connection:
                del self._connections[connection.address]


def _check_timeout(timeout_ms: int) -> None:
    if not is_int(timeout_ms) or not 1 <= timeout_ms <= MAX_DEADLINE_MS:
        raise ValueError(f"timeout_ms must be from 1 to {MAX_DEADLINE_MS}")


def _check_request(method: str, args: bytes) -> None:
    """A valid method name, and a request that fits in one frame.

    Measured with the longest ``deadline_ms``, the size a request of this
    method and ``args`` can reach.
    """
    _check_method(method)
    size = len(Request(new_request_id(), method, args, MAX_DEADLINE_MS).to_bytes())
    if size > MAX_FRAME_BYTES:
        raise ValueError(
            f"the request is {size} bytes, more than one frame ({MAX_FRAME_BYTES})"
        )


def _check_method(method: str) -> None:
    if (
        not isinstance(method, str)
        or len(method) > MAX_METHOD_LENGTH
        or not METHOD_PATTERN.fullmatch(method)
    ):
        raise ValueError(f"not a method name: {method!r}")
