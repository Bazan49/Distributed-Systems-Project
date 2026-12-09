"""What a service node answers over the network, in bytes.

``docs/phase-2/formato-rpc.md`` defines the RPC response: ``result`` (bytes,
in base64) when the node did it, or a classified ``error``. This module
defines what goes INSIDE: the bytes of each method's ``result``, the
``error`` object, and how both become the ``NodeReply`` the quorum logic
counts. Pure standard library and domain types: the RPC adapter only moves
these bytes.

Result of a call (canonical JSON)::

    {"node": "node-2", "v": 1, "value": <the method's value>}

``node`` is who answered. The client checks it is the node it called, so a
wrong address in the configuration (two ids on one port) cannot make one
node count twice in a quorum.

======================  ===========================================  ==============
Method                  ``value``                                    Python type
======================  ===========================================  ==============
``ping``                ``null``                                     ``None``
``deposit``             ``"stored"`` or ``"already_present"``        ``PutOutcome``
``collect``             list of envelopes, each ``to_bytes`` in b64  ``list[Envelope]``
``acknowledge``         how many of the listed envelopes it had      ``int``
``publish_record``      ``true``                                     ``bool``
``resolve_record``      ``null`` or the record's ``to_bytes`` in b64 ``DirectoryRecord | None``
``list_nodes``          the cluster list (``ClusterMap.to_json``)    ``ClusterMap``
======================  ===========================================  ==============

Error object (inside the RPC response)::

    {"code": "denied", "kind": "rejected", "message": "replayed"}

Every reading function is strict, as for envelopes and records: exact keys,
canonical base64 and nothing that does not re-encode to the same bytes. A
byte changed in transit is rejected, or read back exactly as it arrived; it
is never taken in a "close enough" form. What is signed inside (envelopes,
records) is checked again by whoever trusts it, as always: the nodes are not
trusted to keep it intact.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from typing import Any, Generic, TypeVar

from source.domain import directory
from source.domain.canonical import (
    FormatError,
    b64d,
    b64e,
    canonical_json,
    is_int,
    parse_json_object,
    require_keys,
)
from source.domain.cluster import ClusterMap, parse_cluster_map
from source.domain.envelope import Envelope
from source.domain.node_id import NodeId
from source.domain.records import DirectoryRecord, NodeReply, PutOutcome

T = TypeVar("T")

REPLY_FORMAT = 1
MAX_FRAME_BYTES = 1024 * 1024  # docs/phase-2/formato-rpc.md, section 1
# ``result`` travels in base64 (4 bytes per 3) inside the response frame,
# next to a few short fields: this keeps the whole response under the frame.
MAX_RESULT_BYTES = (MAX_FRAME_BYTES - 1024) // 4 * 3
MAX_ERROR_MESSAGE = 200


# ======================= the value of each method =======================
@dataclass(frozen=True)
class ValueCodec(Generic[T]):
    """How one method's value is written to JSON and strictly read back."""

    method: str
    encode: Callable[[T], Any]
    decode: Callable[[Any], T]


def _none_out(value: None) -> None:
    if value is not None:
        raise ValueError("ping has no value")


def _none_in(value: Any) -> None:
    if value is not None:
        raise FormatError("expected null")


def _outcome_in(value: Any) -> PutOutcome:
    for outcome in PutOutcome:
        if value == outcome.value:
            return outcome
    raise FormatError("expected 'stored' or 'already_present'")


def _envelopes_out(envelopes: list[Envelope]) -> list[str]:
    return [b64e(envelope.to_bytes()) for envelope in envelopes]


def _envelopes_in(value: Any) -> list[Envelope]:
    if not isinstance(value, list):
        raise FormatError("expected a list of envelopes")
    return [Envelope.from_bytes(b64d(item)) for item in value]


def _count_out(count: int) -> int:
    if not is_int(count) or count < 0:
        raise ValueError("a count is an integer from 0")
    return count


def _count_in(value: Any) -> int:
    if not is_int(value) or value < 0:
        raise FormatError("expected a count (an integer from 0)")
    return int(value)


def _true_out(value: bool) -> bool:
    if value is not True:
        raise ValueError("publish_record answers true")
    return True


def _true_in(value: Any) -> bool:
    if value is not True:
        raise FormatError("expected true")
    return True


def _record_out(record: DirectoryRecord | None) -> str | None:
    return None if record is None else b64e(directory.to_bytes(record))


def _record_in(value: Any) -> DirectoryRecord | None:
    return None if value is None else directory.from_bytes(b64d(value))


PING: ValueCodec[None] = ValueCodec("ping", _none_out, _none_in)
DEPOSIT: ValueCodec[PutOutcome] = ValueCodec(
    "deposit", lambda outcome: PutOutcome(outcome).value, _outcome_in
)
COLLECT: ValueCodec[list[Envelope]] = ValueCodec(
    "collect", _envelopes_out, _envelopes_in
)
ACKNOWLEDGE: ValueCodec[int] = ValueCodec("acknowledge", _count_out, _count_in)
PUBLISH_RECORD: ValueCodec[bool] = ValueCodec("publish_record", _true_out, _true_in)
RESOLVE_RECORD: ValueCodec[DirectoryRecord | None] = ValueCodec(
    "resolve_record", _record_out, _record_in
)
LIST_NODES: ValueCodec[ClusterMap] = ValueCodec(
    "list_nodes", lambda cmap: cmap.to_json(), parse_cluster_map
)


# ============================ the result ============================
def encode_result(node: NodeId, codec: ValueCodec[T], value: T) -> bytes:
    """The ``result`` bytes of a call that ``node`` carried out.

    Raises:
        ValueError: the value is not one this method returns, or the result
            would not fit in a frame (see ``fit_envelopes`` for collect).
    """
    data = canonical_json(
        {"v": REPLY_FORMAT, "node": node.value, "value": codec.encode(value)}
    )
    if len(data) > MAX_RESULT_BYTES:
        raise ValueError(f"{codec.method}: the result does not fit in one frame")
    return data


def decode_result(data: bytes, node: NodeId, codec: ValueCodec[T]) -> T:
    """Read the ``result`` of a call to ``node``; reject anything inexact.

    Raises:
        FormatError: not exactly a result of this method, or from another node.
    """
    obj = parse_json_object(data, MAX_RESULT_BYTES)
    require_keys(obj, {"v", "node", "value"})
    if not is_int(obj["v"]) or obj["v"] != REPLY_FORMAT:
        raise FormatError("unsupported reply format")
    if obj["node"] != node.value:
        raise FormatError(f"the answer comes from {obj['node']!r}, not from {node}")
    try:
        value = codec.decode(obj["value"])
    except ValueError as exc:  # e.g. a malformed node id or envelope field
        if isinstance(exc, FormatError):
            raise
        raise FormatError(str(exc)) from exc
    # Reading must be exact: what was read writes back to the same bytes.
    try:
        exact = encode_result(node, codec, value) == data
    except ValueError:
        exact = False
    if not exact:
        raise FormatError("not in canonical form")
    return value


def fit_envelopes(node: NodeId, envelopes: list[Envelope]) -> list[Envelope]:
    """The oldest envelopes whose collect result fits in one frame.

    ``collect`` returns up to its limit, oldest first; when large envelopes
    would not fit, the node sends fewer. Nothing is lost: what stays behind
    comes in the next collect, after the receiver acknowledges these.
    """
    fitted: list[Envelope] = []
    size = len(encode_result(node, COLLECT, []))
    for envelope in envelopes:
        # Each envelope adds its base64, two quotes and a comma.
        size += (len(envelope.to_bytes()) + 2) // 3 * 4 + 3
        if size > MAX_RESULT_BYTES:
            break
        fitted.append(envelope)
    return fitted


# ============================ the errors ============================
class ErrorKind(Enum):
    """Who failed: the node said no, or the node could not do it."""

    REJECTED = "rejected"
    NODE_ERROR = "node_error"


class ErrorCode(Enum):
    MALFORMED = "malformed"  # frame, JSON, fields or args not valid
    UNKNOWN_METHOD = "unknown_method"
    DENIED = "denied"  # the method's rules refuse it (signature, stale, replayed...)
    BUSY = "busy"  # overload (D16)
    INTERNAL = "internal"  # unexpected exception on the node

    @property
    def kind(self) -> ErrorKind:
        if self in (ErrorCode.BUSY, ErrorCode.INTERNAL):
            return ErrorKind.NODE_ERROR
        return ErrorKind.REJECTED


# Failures the CLIENT sees, without any answer (they never travel).
UNREACHABLE = "unreachable"
TIMEOUT = "timeout"


@dataclass(frozen=True)
class NodeError:
    """The ``error`` object of an RPC response: a classified failure."""

    code: ErrorCode
    message: str = ""

    def __post_init__(self) -> None:
        if not isinstance(self.code, ErrorCode):
            raise ValueError("code must be an ErrorCode")
        if not isinstance(self.message, str) or len(self.message) > MAX_ERROR_MESSAGE:
            raise ValueError(f"message must be text of at most {MAX_ERROR_MESSAGE}")

    @property
    def kind(self) -> ErrorKind:
        return self.code.kind

    @classmethod
    def of(cls, code: ErrorCode, message: str = "") -> NodeError:
        """Build one from any text: it is cut to the maximum length."""
        return cls(code, message[:MAX_ERROR_MESSAGE])

    def to_json(self) -> dict[str, str]:
        return {
            "kind": self.kind.value,
            "code": self.code.value,
            "message": self.message,
        }

    @classmethod
    def from_json(cls, obj: Any) -> NodeError:
        """Read an error object; ``kind`` must match ``code``.

        Raises:
            FormatError: not exactly a valid error object.
        """
        if not isinstance(obj, dict):
            raise FormatError("an error is a JSON object")
        require_keys(obj, {"kind", "code", "message"})
        code = next((c for c in ErrorCode if c.value == obj["code"]), None)
        if code is None or obj["kind"] != code.kind.value:
            raise FormatError("unknown error kind or code")
        try:
            return cls(code, obj["message"])
        except ValueError as exc:
            raise FormatError(str(exc)) from exc

    def to_reply(self, node: NodeId) -> NodeReply[Any]:
        """The ``NodeReply`` it means: an answer (the node is alive), but not OK.

        Both kinds count as an answer for membership and never for a quorum
        (``formato-rpc.md``, section 5).
        """
        text = f"{self.kind.value}:{self.code.value}"
        if self.message:
            text += f": {self.message}"
        return NodeReply(node=node, ok=False, error=text, refused=True)

    @classmethod
    def from_reply(cls, reply: NodeReply[object]) -> NodeError:
        """On the node: the error to send for a failed ``NodeReply``.

        A refusal (``refused=True``) is ``rejected``/``denied`` with its
        reason; anything else that failed on the node is ``internal``.
        """
        if reply.ok:
            raise ValueError("an OK reply is a result, not an error")
        if reply.refused:
            return cls.of(ErrorCode.DENIED, reply.error or "")
        return cls.of(ErrorCode.INTERNAL)


def no_answer(node: NodeId, reason: str) -> NodeReply[Any]:
    """The reply for a node that did not answer: ``unreachable`` or ``timeout``."""
    if reason not in (UNREACHABLE, TIMEOUT):
        raise ValueError("reason must be 'unreachable' or 'timeout'")
    return NodeReply(node=node, ok=False, error=reason, refused=False)


def reply_from_result(data: bytes, node: NodeId, codec: ValueCodec[T]) -> NodeReply[T]:
    """The ``NodeReply`` for a result ``node`` sent back. Never raises.

    A result that cannot be read is like no answer (``refused=False``): the
    quorum must not count it, and membership must not take it as a sign of
    a healthy node.
    """
    try:
        value = decode_result(data, node, codec)
    except FormatError as exc:
        return NodeReply(node=node, ok=False, error=f"invalid answer: {exc}")
    return NodeReply(node=node, ok=True, value=value)
