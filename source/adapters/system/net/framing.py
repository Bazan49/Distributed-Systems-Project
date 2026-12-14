"""Frames over a TCP connection: a length, then exactly that many bytes.

``docs/phase-2/formato-rpc.md``, section 1::

    +----------------------+------------------------------+
    | length: 4 bytes      | content: ``length`` bytes    |
    | unsigned, big-endian | (a canonical JSON object)    |
    +----------------------+------------------------------+

This module only moves bytes: what is inside (JSON, the RPC fields) is read
by ``rpc.py``. Its promises:

- A frame is read whole or not at all. A connection cut in the middle of a
  frame is ``ConnectionClosed``, never a shorter frame.
- A length of 0 or above ``MAX_FRAME_BYTES`` is ``FrameRejected`` as soon as
  the header arrives: the content is NOT read (the receiver answers
  ``rejected``/``malformed`` and closes; the stream is out of step anyway).
- Waiting has a limit. Up to ``idle_timeout`` for a frame to start
  (``FrameIdle``: nothing was read, so the reader may wait again); once the
  header is in, the content must arrive within ``body_timeout`` (5 s), so a
  slow sender cannot hold a server thread.
- A peer that closes between two frames is the normal end of a connection:
  ``read_frame`` returns ``None``.

Threads: one thread may read while another writes the same connection, each
through ITS OWN socket object (``sock.dup()``), because the timeout is a
setting of the object. This module never puts a socket in blocking mode
(``settimeout(None)``): that mode is shared by every object of the
connection and would take away the other thread's limit. "No limit" is
waiting in steps of ``WAIT_STEP_S``.
"""

from __future__ import annotations

import socket
import struct
import time

from source.domain.node_replies import MAX_FRAME_BYTES

HEADER = struct.Struct("!I")  # 4 bytes, unsigned, big-endian (network order)
IDLE_TIMEOUT_S = 30.0  # idle this long (and no call running): the server closes
BODY_TIMEOUT_S = 5.0  # once the header is in, the content arrives within this
WAIT_STEP_S = 3600.0  # how "no limit" waits, without blocking mode


class FrameError(Exception):
    """The connection cannot go on: close it."""


class FrameRejected(FrameError):
    """The header announces an empty frame or one above the maximum."""

    def __init__(self, length: int) -> None:
        super().__init__(
            f"frame length {length} is not between 1 and {MAX_FRAME_BYTES}"
        )
        self.length = length


class ConnectionClosed(FrameError):
    """The peer closed (or reset) the connection in the middle of a frame."""


class FrameTimeout(FrameError):
    """A frame did not start, or did not finish, in time."""


class FrameIdle(FrameTimeout):
    """No frame started in time: not one byte of it was read.

    The only timeout after which the connection is still in step, so a
    reader may decide to wait again (``rpc.py`` does while a call of that
    connection is still running).
    """


def encode_frame(payload: bytes) -> bytes:
    """The frame that carries ``payload``: its length, then the bytes.

    Raises:
        ValueError: ``payload`` is empty or above ``MAX_FRAME_BYTES``; the
            receiver would reject it, so it is a bug of the sender.
    """
    if not isinstance(payload, bytes | bytearray | memoryview):
        raise TypeError("a frame carries bytes")
    length = len(payload)
    if not 1 <= length <= MAX_FRAME_BYTES:
        raise ValueError(f"cannot send a frame of {length} bytes")
    return HEADER.pack(length) + bytes(payload)


def write_frame(
    sock: socket.socket, payload: bytes, timeout: float | None = None
) -> None:
    """Send one frame whole, waiting at most ``timeout`` seconds in total.

    ``timeout=None`` waits up to ``WAIT_STEP_S`` (never blocking mode).

    Raises:
        ValueError: see ``encode_frame``.
        ConnectionClosed: the peer is gone.
        FrameTimeout: the frame did not go out in time (the connection is
            then unusable: part of the frame may have left).
    """
    frame = encode_frame(payload)
    previous = sock.gettimeout()
    sock.settimeout(WAIT_STEP_S if timeout is None else timeout)
    try:
        sock.sendall(frame)  # since Python 3.5 the timeout covers the whole send
    except TimeoutError as exc:
        raise FrameTimeout("the frame did not go out in time") from exc
    except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as exc:
        raise ConnectionClosed("the peer closed the connection") from exc
    finally:
        _restore(sock, previous)


def read_frame(
    sock: socket.socket,
    idle_timeout: float | None = IDLE_TIMEOUT_S,
    body_timeout: float = BODY_TIMEOUT_S,
) -> bytes | None:
    """Read the next frame's content, or ``None`` if the peer closed cleanly.

    ``idle_timeout`` limits the wait for the whole header (``None``: no
    limit); ``body_timeout`` the wait for the content, counted from the
    moment the header is in.

    Raises:
        FrameRejected: length 0 or above the maximum (content not read).
        ConnectionClosed: the peer closed or reset in the middle of a frame.
        FrameIdle: no frame started within ``idle_timeout`` (nothing read).
        FrameTimeout: the rest of the header, or the content, did not arrive
            in time (the connection is out of step).
    """
    previous = sock.gettimeout()
    try:
        idle_deadline = _deadline(idle_timeout)
        try:
            first = _receive(sock, HEADER.size, idle_deadline, "header")
        except FrameTimeout as exc:
            raise FrameIdle("no frame header started in time") from exc
        if not first:
            return None  # closed between two frames: the normal end
        header = first + _read_exactly(
            sock, HEADER.size - len(first), idle_deadline, "header"
        )
        (length,) = HEADER.unpack(header)
        if not 1 <= length <= MAX_FRAME_BYTES:
            raise FrameRejected(length)
        return _read_exactly(sock, length, _deadline(body_timeout), "content")
    finally:
        _restore(sock, previous)


def _restore(sock: socket.socket, previous: float | None) -> None:
    """Give the socket back its own timeout; blocking mode is not restored."""
    if previous is not None:
        sock.settimeout(previous)


def _deadline(timeout: float | None) -> float | None:
    return None if timeout is None else time.monotonic() + timeout


def _receive(
    sock: socket.socket, most: int, deadline: float | None, part: str
) -> bytes:
    """Up to ``most`` bytes as soon as some arrive; ``b""`` if the peer closed."""
    while True:
        if deadline is None:
            sock.settimeout(WAIT_STEP_S)
        else:
            left = deadline - time.monotonic()
            if left <= 0:
                raise FrameTimeout(f"the frame {part} did not arrive in time")
            sock.settimeout(left)
        try:
            return sock.recv(most)
        except TimeoutError as exc:
            if deadline is None:
                continue  # no limit: wait another step
            raise FrameTimeout(f"the frame {part} did not arrive in time") from exc
        except (ConnectionResetError, ConnectionAbortedError) as exc:
            raise ConnectionClosed("the peer reset the connection") from exc


def _read_exactly(
    sock: socket.socket, size: int, deadline: float | None, part: str
) -> bytes:
    """Exactly ``size`` bytes: closing before that is ``ConnectionClosed``."""
    chunks: list[bytes] = []
    missing = size
    while missing > 0:
        chunk = _receive(sock, min(missing, 65536), deadline, part)
        if not chunk:
            raise ConnectionClosed(f"the connection closed in the middle of the {part}")
        chunks.append(chunk)
        missing -= len(chunk)
    return b"".join(chunks)
