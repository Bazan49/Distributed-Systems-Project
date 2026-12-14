"""Frames over real TCP connections: whole, split, empty, too large, cut."""

from __future__ import annotations

import socket
import struct
import threading
import time
from collections.abc import Iterator

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from source.adapters.system.net import framing
from source.adapters.system.net.framing import (
    BODY_TIMEOUT_S,
    IDLE_TIMEOUT_S,
    ConnectionClosed,
    FrameError,
    FrameIdle,
    FrameRejected,
    FrameTimeout,
    encode_frame,
    read_frame,
    write_frame,
)
from source.domain.node_replies import MAX_FRAME_BYTES


def tcp_pair() -> tuple[socket.socket, socket.socket]:
    """Two ends of one real TCP connection on the loopback."""
    with socket.create_server(("127.0.0.1", 0)) as server:
        client = socket.create_connection(server.getsockname())
        accepted, _ = server.accept()
    return client, accepted


@pytest.fixture
def pair() -> Iterator[tuple[socket.socket, socket.socket]]:
    sender, receiver = tcp_pair()
    yield sender, receiver
    sender.close()
    receiver.close()


def header(length: int) -> bytes:
    return struct.pack("!I", length)


def send_later(
    sock: socket.socket, *pieces: bytes, pause: float = 0.02
) -> threading.Thread:
    """Send ``pieces`` one by one from another thread, pausing between them."""

    def run() -> None:
        for piece in pieces:
            time.sleep(pause)
            try:
                sock.sendall(piece)
            except OSError:  # the test already ended and closed the socket
                return

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


def reset(sock: socket.socket) -> None:
    """Close with a TCP reset (RST) instead of a clean end (FIN)."""
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    sock.close()


# ============================ the format ============================
def test_the_spec_values() -> None:
    """formato-rpc.md, section 1."""
    assert MAX_FRAME_BYTES == 1024 * 1024
    assert IDLE_TIMEOUT_S == 30.0
    assert BODY_TIMEOUT_S == 5.0
    assert encode_frame(b"{}") == b"\x00\x00\x00\x02{}"


@pytest.mark.parametrize("payload", [b"", b"x" * (MAX_FRAME_BYTES + 1)])
def test_the_sender_refuses_frames_the_receiver_would_reject(payload: bytes) -> None:
    with pytest.raises(ValueError, match="cannot send"):
        encode_frame(payload)


def test_a_frame_carries_bytes_only() -> None:
    with pytest.raises(TypeError):
        encode_frame("{}")


def test_the_frame_errors_are_one_family() -> None:
    """The caller closes the connection on any of them."""
    for error in (FrameRejected, ConnectionClosed, FrameTimeout, FrameIdle):
        assert issubclass(error, FrameError)


# ========================== whole frames ==========================
def test_a_frame_goes_there_and_back(pair: tuple[socket.socket, socket.socket]) -> None:
    sender, receiver = pair
    write_frame(sender, b'{"v":1}')
    assert read_frame(receiver) == b'{"v":1}'


def test_several_frames_follow_one_another_on_one_connection(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    sender, receiver = pair
    for i in range(1, 6):
        write_frame(sender, bytes([i]) * i)
    assert [read_frame(receiver) for _ in range(5)] == [
        bytes([i]) * i for i in range(1, 6)
    ]


def test_the_largest_frame_goes_through(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    sender, receiver = pair
    payload = bytes(range(256)) * (MAX_FRAME_BYTES // 256)
    assert len(payload) == MAX_FRAME_BYTES
    writer = threading.Thread(target=write_frame, args=(sender, payload))
    writer.start()  # it does not fit in the socket buffers: read while it writes
    assert read_frame(receiver) == payload
    writer.join()


def test_both_ends_work_in_both_directions(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    """A request goes one way and its response comes back the other."""
    client, server = pair
    write_frame(client, b"request")
    assert read_frame(server) == b"request"
    write_frame(server, b"response")
    assert read_frame(client) == b"response"


# ========================== split frames ==========================
def test_a_header_that_arrives_byte_by_byte(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    sender, receiver = pair
    frame = encode_frame(b"hello")
    send_later(sender, *(frame[i : i + 1] for i in range(len(frame))))
    assert read_frame(receiver) == b"hello"


def test_content_that_arrives_in_pieces(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    sender, receiver = pair
    payload = b"0123456789" * 1000
    frame = encode_frame(payload)
    send_later(sender, frame[:3], frame[3:6], frame[6:5000], frame[5000:])
    assert read_frame(receiver) == payload


def test_two_frames_in_one_piece_are_read_apart(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    sender, receiver = pair
    sender.sendall(encode_frame(b"first") + encode_frame(b"second")[:5])
    assert read_frame(receiver) == b"first"
    send_later(sender, encode_frame(b"second")[5:])
    assert read_frame(receiver) == b"second"


@settings(max_examples=60, deadline=None)
@given(
    payloads=st.lists(st.binary(min_size=1, max_size=3000), min_size=1, max_size=6),
    cuts=st.lists(st.integers(min_value=1, max_value=4000), max_size=10),
)
def test_any_frames_cut_anywhere_are_read_exactly(
    payloads: list[bytes], cuts: list[int]
) -> None:
    """However TCP splits the stream, the frames come out as they went in."""
    stream = b"".join(encode_frame(p) for p in payloads)
    pieces = []
    rest = stream
    for cut in cuts:
        pieces.append(rest[:cut])
        rest = rest[cut:]
    pieces.append(rest)
    sender, receiver = tcp_pair()
    with sender, receiver:
        writer = send_later(sender, *(p for p in pieces if p), pause=0)
        assert [read_frame(receiver) for _ in payloads] == payloads
        writer.join()
        sender.close()
        assert read_frame(receiver) is None


# ===================== empty and too large frames =====================
@pytest.mark.parametrize("length", [0, MAX_FRAME_BYTES + 1, 2**32 - 1])
def test_a_bad_length_is_rejected_without_reading_the_content(
    pair: tuple[socket.socket, socket.socket], length: int
) -> None:
    sender, receiver = pair
    sender.sendall(header(length) + b"after")
    with pytest.raises(FrameRejected, match=str(length)) as raised:
        read_frame(receiver)
    assert raised.value.length == length
    # What followed the header is still there: it was not read.
    assert receiver.recv(16) == b"after"


def test_a_too_large_frame_is_rejected_at_once(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    """It does not wait for a megabyte that is never coming."""
    sender, receiver = pair
    sender.sendall(header(MAX_FRAME_BYTES + 1))
    start = time.monotonic()
    with pytest.raises(FrameRejected):
        read_frame(receiver, body_timeout=10)
    assert time.monotonic() - start < 1


# ========================= cut connections =========================
def test_a_close_between_frames_is_the_normal_end(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    sender, receiver = pair
    write_frame(sender, b"last")
    sender.close()
    assert read_frame(receiver) == b"last"
    assert read_frame(receiver) is None


@pytest.mark.parametrize(
    "sent",
    [
        header(10)[:1],  # in the middle of the header
        header(10)[:3],
        header(10),  # the header, but no content
        header(10) + b"12345",  # half of the content
        header(10) + b"123456789",  # all but one byte
    ],
)
def test_a_close_in_the_middle_of_a_frame_is_never_a_short_frame(
    pair: tuple[socket.socket, socket.socket], sent: bytes
) -> None:
    sender, receiver = pair
    sender.sendall(sent)
    sender.close()
    with pytest.raises(ConnectionClosed, match="in the middle"):
        read_frame(receiver)


def test_a_reset_in_the_middle_of_a_frame(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    sender, receiver = pair
    sender.sendall(header(10) + b"12345")
    time.sleep(0.05)  # the bytes are in before the reset
    reset(sender)
    with pytest.raises(ConnectionClosed):
        read_frame(receiver)


def test_writing_to_a_peer_that_is_gone(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    sender, receiver = pair
    reset(receiver)
    time.sleep(0.05)
    with pytest.raises(ConnectionClosed):
        for _ in range(100):  # the first send may still be accepted locally
            write_frame(sender, b"x" * 1000)


# ============================ time limits ============================
def test_nothing_arrives_within_the_idle_time(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    _, receiver = pair
    start = time.monotonic()
    with pytest.raises(FrameIdle, match="header"):  # nothing read: still in step
        read_frame(receiver, idle_timeout=0.1)
    assert 0.09 <= time.monotonic() - start < 1


def test_a_header_that_stops_half_way(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    """The idle time covers the whole header, not each byte of it."""
    sender, receiver = pair
    send_later(sender, header(5)[:2], pause=0.05)
    with pytest.raises(FrameTimeout, match="header") as error:
        read_frame(receiver, idle_timeout=0.2)
    assert not isinstance(error.value, FrameIdle)  # half read: out of step


def test_content_that_does_not_arrive_in_time(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    """A slow sender cannot hold the reader: the content has its own limit."""
    sender, receiver = pair
    sender.sendall(header(100) + b"only part")
    start = time.monotonic()
    with pytest.raises(FrameTimeout, match="content"):
        read_frame(receiver, idle_timeout=None, body_timeout=0.2)
    assert 0.19 <= time.monotonic() - start < 1


def test_the_content_limit_counts_from_the_header(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    """Content trickling in still has to finish within the limit in total."""
    sender, receiver = pair
    sender.sendall(header(20))
    send_later(sender, *(b"x" for _ in range(20)), pause=0.03)  # about 0.6 s
    with pytest.raises(FrameTimeout, match="content"):
        read_frame(receiver, body_timeout=0.2)


def test_without_an_idle_limit_it_waits(
    pair: tuple[socket.socket, socket.socket], monkeypatch: pytest.MonkeyPatch
) -> None:
    """It waits in steps (several here), never in blocking mode."""
    monkeypatch.setattr(framing, "WAIT_STEP_S", 0.05)
    sender, receiver = pair
    send_later(sender, encode_frame(b"late"), pause=0.3)
    assert read_frame(receiver, idle_timeout=None) == b"late"
    write_frame(receiver, b"back")  # no limit on writing either
    assert read_frame(sender) == b"back"
    assert receiver.gettimeout() is not None  # blocking mode is never set


def test_a_reader_and_a_writer_in_two_threads(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    """Each with its own socket object: one's limit is not the other's."""
    sender, receiver = pair
    reader_side = receiver
    writer_side = receiver.dup()
    with writer_side:
        got: list[bytes | None] = []
        reader = threading.Thread(
            target=lambda: got.append(read_frame(reader_side, idle_timeout=1))
        )
        reader.start()
        for _ in range(50):  # many short write limits while the reader waits
            write_frame(writer_side, b"ping", timeout=0.001 + 0.01)
        assert [read_frame(sender) for _ in range(50)] == [b"ping"] * 50
        time.sleep(0.1)
        write_frame(sender, b"for the reader")
        reader.join()
        assert got == [b"for the reader"]


def test_a_frame_in_time_is_read(pair: tuple[socket.socket, socket.socket]) -> None:
    sender, receiver = pair
    send_later(sender, encode_frame(b"soon"), pause=0.05)
    assert read_frame(receiver, idle_timeout=2) == b"soon"


def test_a_write_that_cannot_go_out_in_time(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    """The peer never reads: the buffers fill and the write gives up."""
    sender, _ = pair
    with pytest.raises(FrameTimeout):
        for _ in range(64):
            write_frame(sender, b"x" * MAX_FRAME_BYTES, timeout=0.2)


def test_the_socket_keeps_its_own_timeout(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    sender, receiver = pair
    sender.settimeout(7)
    receiver.settimeout(9)
    write_frame(sender, b"x", timeout=1)
    assert read_frame(receiver, idle_timeout=1) == b"x"
    with pytest.raises(FrameTimeout):
        read_frame(receiver, idle_timeout=0.05)
    assert sender.gettimeout() == 7
    assert receiver.gettimeout() == 9


def test_a_limit_already_spent_does_not_read_at_all(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    """Between two pieces the limit may run out: it is checked before each."""
    sender, receiver = pair
    sender.sendall(encode_frame(b"ready"))
    with pytest.raises(FrameTimeout, match="content"):
        read_frame(receiver, body_timeout=0)
