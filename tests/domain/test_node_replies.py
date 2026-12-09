"""The bytes of a node's answers: results, errors and NodeReply."""

from __future__ import annotations

import json
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from source.domain.canonical import FormatError, b64e, canonical_json
from source.domain.cluster import ClusterMap, parse_cluster_map
from source.domain.directory import build_record
from source.domain.endpoint import Endpoint
from source.domain.envelope import MAX_CIPHERTEXT_BYTES, Envelope
from source.domain.identifiers import MessageId
from source.domain.node_id import NodeId
from source.domain.node_replies import (
    ACKNOWLEDGE,
    COLLECT,
    DEPOSIT,
    LIST_NODES,
    MAX_ERROR_MESSAGE,
    MAX_RESULT_BYTES,
    PING,
    PUBLISH_RECORD,
    RESOLVE_RECORD,
    TIMEOUT,
    UNREACHABLE,
    ErrorCode,
    ErrorKind,
    NodeError,
    ValueCodec,
    decode_result,
    encode_result,
    fit_envelopes,
    no_answer,
    reply_from_result,
)
from source.domain.records import DirectoryRecord, NodeReply, PutOutcome
from tests.support.builders import ALICE, BOB, signed_by, signed_record

NODE = NodeId("node-2")
NOW = 1_700_000_000_000

# ---------------------------- strategies ----------------------------
node_ids = st.from_regex(r"[a-z0-9][a-z0-9-]{0,20}", fullmatch=True).map(NodeId)


@st.composite
def envelopes(draw: st.DrawFn, max_ciphertext: int = 300) -> Envelope:
    return Envelope.build(
        message_id=MessageId(draw(st.binary(min_size=16, max_size=16)).hex()),
        sender=ALICE.user_id,
        receiver=BOB.user_id,
        ciphertext=draw(st.binary(min_size=1, max_size=max_ciphertext)),
        sign=lambda data: b"sig-" + data[:8],
    )


@st.composite
def records(draw: st.DrawFn) -> DirectoryRecord:
    endpoint = draw(
        st.none() | st.integers(1, 65_535).map(lambda p: Endpoint("127.0.0.1", p))
    )
    record = signed_record(BOB, NOW, version=draw(st.integers(1, 2**40)))
    if endpoint is None:
        return record
    return build_record(
        public_key=BOB.keys.public_key,
        version=record.version,
        expires_at_ms=record.expires_at_ms,
        sign=signed_by(BOB),
        endpoint=endpoint,
    )


@st.composite
def cluster_maps(draw: st.DrawFn) -> ClusterMap:
    ids = draw(st.lists(node_ids, min_size=1, max_size=6, unique=True))
    ports = draw(
        st.lists(
            st.integers(1, 65_535), min_size=len(ids), max_size=len(ids), unique=True
        )
    )
    seeds = draw(st.lists(st.sampled_from(ids), min_size=1, unique=True))
    return parse_cluster_map(
        {
            "version": draw(st.integers(1, 2**31)),
            "nodes": [
                {"id": n.value, "address": f"127.0.0.1:{p}"}
                for n, p in zip(ids, ports, strict=True)
            ],
            "seeds": [s.value for s in seeds],
        }
    )


# One (codec, value) per method, with every kind of value it can carry.
values = st.one_of(
    st.tuples(st.just(PING), st.none()),
    st.tuples(st.just(DEPOSIT), st.sampled_from(list(PutOutcome))),
    st.tuples(st.just(COLLECT), st.lists(envelopes(), max_size=4)),
    st.tuples(st.just(ACKNOWLEDGE), st.integers(0, 2**31)),
    st.tuples(st.just(PUBLISH_RECORD), st.just(True)),
    st.tuples(st.just(RESOLVE_RECORD), st.none() | records()),
    st.tuples(st.just(LIST_NODES), cluster_maps()),
)


# ----------------------------- round trip -----------------------------
@given(node=node_ids, pair=values)
def test_every_result_goes_there_and_back(node: NodeId, pair: tuple[Any, Any]) -> None:
    codec, value = pair
    data = encode_result(node, codec, value)
    assert decode_result(data, node, codec) == value
    assert reply_from_result(data, node, codec) == NodeReply(
        node=node, ok=True, value=value
    )


@given(pair=values, data=st.data())
def test_an_altered_byte_is_rejected_or_read_exactly_as_it_arrived(
    pair: tuple[Any, Any], data: st.DataObject
) -> None:
    """Never "close enough": a changed result is refused, or is another valid one.

    Replies are not signed (the nodes do not lie, D12); what this guarantees
    is that no altered byte slips through in a form that is not exactly what
    some honest node would send.
    """
    codec, value = pair
    original = encode_result(NODE, codec, value)
    position = data.draw(st.integers(0, len(original) - 1))
    byte = data.draw(st.integers(0, 255).filter(lambda b: b != original[position]))
    altered = original[:position] + bytes([byte]) + original[position + 1 :]
    try:
        read = decode_result(altered, NODE, codec)
    except FormatError:
        return
    assert read != value
    assert encode_result(NODE, codec, read) == altered


@given(garbage=st.binary(max_size=200))
def test_garbage_is_an_invalid_answer_not_an_exception(garbage: bytes) -> None:
    reply = reply_from_result(garbage, NODE, COLLECT)
    assert not reply.ok and not reply.refused
    assert reply.error is not None and reply.error.startswith("invalid answer")


# ------------------------- strict reading -------------------------
def wire(**fields: Any) -> bytes:
    base: dict[str, Any] = {"v": 1, "node": NODE.value, "value": None}
    base.update(fields)
    return canonical_json(base)


def test_an_answer_from_another_node_is_rejected() -> None:
    """Two ids on one address must not count twice in a quorum."""
    data = encode_result(NodeId("node-3"), PING, None)
    with pytest.raises(FormatError, match="node-3"):
        decode_result(data, NODE, PING)


@pytest.mark.parametrize(
    ("data", "codec"),
    [
        (wire(v=2), PING),
        (wire(v=True), PING),
        (canonical_json({"v": 1, "node": "node-2"}), PING),  # no value
        (canonical_json({"v": 1, "node": "node-2", "value": None, "x": 1}), PING),
        (b'{"node": "node-2", "v": 1, "value": null}', PING),  # not canonical
        (b'{"v":1,"node":"node-2","value":null}', PING),  # keys not sorted
        (wire(value=0), PING),
        (wire(value="STORED"), DEPOSIT),
        (wire(value=-1), ACKNOWLEDGE),
        (wire(value=True), ACKNOWLEDGE),  # a bool is not a count
        (wire(value=1.0), ACKNOWLEDGE),
        (wire(value=1), PUBLISH_RECORD),
        (wire(value=False), PUBLISH_RECORD),
        (wire(value="not base64!"), RESOLVE_RECORD),
        (wire(value=b64e(b"{}")), RESOLVE_RECORD),
        (wire(value=None), COLLECT),
        (wire(value=["e30="]), COLLECT),  # padded base64
        (wire(value=[b64e(b"{}")]), COLLECT),
        (wire(value={"version": 1, "nodes": [], "seeds": []}), LIST_NODES),
    ],
)
def test_inexact_results_are_rejected(data: bytes, codec: ValueCodec[Any]) -> None:
    with pytest.raises(FormatError):
        decode_result(data, NODE, codec)


def test_an_envelope_written_in_another_form_is_rejected() -> None:
    """The envelope inside must also be in its single canonical form."""
    envelope = Envelope.build(
        message_id=MessageId.new(),
        sender=ALICE.user_id,
        receiver=BOB.user_id,
        ciphertext=b"hello",
        sign=lambda _data: b"sig",
    )
    spaced = json.dumps(json.loads(envelope.to_bytes()), indent=1).encode()
    with pytest.raises(FormatError):
        decode_result(wire(value=[b64e(spaced)]), NODE, COLLECT)


def test_values_a_method_does_not_return_cannot_be_written() -> None:
    with pytest.raises(ValueError):
        encode_result(NODE, ACKNOWLEDGE, -1)
    with pytest.raises(ValueError):
        encode_result(NODE, PUBLISH_RECORD, False)
    with pytest.raises(ValueError):
        encode_result(NODE, PING, 1)


# --------------------- results that fit in a frame ---------------------
def big_envelope() -> Envelope:
    return Envelope.build(
        message_id=MessageId.new(),
        sender=ALICE.user_id,
        receiver=BOB.user_id,
        ciphertext=b"x" * MAX_CIPHERTEXT_BYTES,
        sign=lambda _data: b"sig",
    )


def test_a_result_larger_than_a_frame_cannot_be_written() -> None:
    with pytest.raises(ValueError, match="frame"):
        encode_result(NODE, COLLECT, [big_envelope() for _ in range(20)])


def test_fit_envelopes_keeps_the_oldest_that_fit() -> None:
    pending = [big_envelope() for _ in range(20)]
    fitted = fit_envelopes(NODE, pending)
    assert 0 < len(fitted) < len(pending)
    assert fitted == pending[: len(fitted)]  # oldest first, none skipped
    assert len(encode_result(NODE, COLLECT, fitted)) <= MAX_RESULT_BYTES
    with pytest.raises(ValueError):
        encode_result(NODE, COLLECT, pending[: len(fitted) + 1])


@given(pending=st.lists(envelopes(), max_size=10))
def test_small_envelopes_all_fit(pending: list[Envelope]) -> None:
    assert fit_envelopes(NODE, pending) == pending


# ------------------------------ errors ------------------------------
@pytest.mark.parametrize(
    ("code", "kind"),
    [
        (ErrorCode.MALFORMED, ErrorKind.REJECTED),
        (ErrorCode.UNKNOWN_METHOD, ErrorKind.REJECTED),
        (ErrorCode.DENIED, ErrorKind.REJECTED),
        (ErrorCode.BUSY, ErrorKind.NODE_ERROR),
        (ErrorCode.INTERNAL, ErrorKind.NODE_ERROR),
    ],
)
def test_each_code_belongs_to_its_kind(code: ErrorCode, kind: ErrorKind) -> None:
    assert NodeError(code).kind is kind


@given(
    code=st.sampled_from(list(ErrorCode)),
    message=st.text(max_size=MAX_ERROR_MESSAGE),
)
def test_an_error_goes_there_and_back(code: ErrorCode, message: str) -> None:
    error = NodeError(code, message)
    sent = json.loads(canonical_json({"error": error.to_json()}))["error"]
    assert NodeError.from_json(sent) == error


@pytest.mark.parametrize(
    "obj",
    [
        None,
        {"kind": "rejected", "code": "denied"},  # no message
        {"kind": "rejected", "code": "denied", "message": "", "x": 1},
        {"kind": "node_error", "code": "denied", "message": ""},  # kind != code's
        {"kind": "rejected", "code": "busy", "message": ""},
        {"kind": "rejected", "code": "nope", "message": ""},
        {"kind": "rejected", "code": "denied", "message": 3},
        {"kind": "rejected", "code": "denied", "message": "x" * 201},
    ],
)
def test_inexact_errors_are_rejected(obj: Any) -> None:
    with pytest.raises(FormatError):
        NodeError.from_json(obj)


def test_of_cuts_a_long_message() -> None:
    assert len(NodeError.of(ErrorCode.INTERNAL, "x" * 999).message) == MAX_ERROR_MESSAGE


@pytest.mark.parametrize("code", list(ErrorCode))
def test_an_error_is_an_answer_that_never_counts_for_the_quorum(
    code: ErrorCode,
) -> None:
    """Membership: the node is alive (refused=True). Quorum: not OK."""
    reply = NodeError(code, "why").to_reply(NODE)
    assert reply.answered and not reply.ok and reply.refused
    assert reply.error == f"{code.kind.value}:{code.value}: why"


def test_a_node_refusal_becomes_denied_and_a_crash_internal() -> None:
    refused = NodeReply[None](node=NODE, ok=False, error="replayed", refused=True)
    assert NodeError.from_reply(refused) == NodeError(ErrorCode.DENIED, "replayed")
    crashed = NodeReply[None](node=NODE, ok=False, error="disk full")
    assert NodeError.from_reply(crashed) == NodeError(ErrorCode.INTERNAL)  # no details
    with pytest.raises(ValueError):
        NodeError.from_reply(NodeReply(node=NODE, ok=True))


@pytest.mark.parametrize("reason", [UNREACHABLE, TIMEOUT])
def test_no_answer_is_a_failure_for_membership(reason: str) -> None:
    reply = no_answer(NODE, reason)
    assert not reply.answered and reply.error == reason


def test_no_answer_only_takes_the_two_client_side_reasons() -> None:
    with pytest.raises(ValueError):
        no_answer(NODE, "busy")
