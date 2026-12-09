"""Signed acknowledgement of a direct delivery: "I, the receiver, stored this message".

A direct send connects to the endpoint announced in the receiver's presence.
Whoever answers there could claim the envelope was stored; if the sender
believed a false claim it would mark the message delivered and never deposit
it in the mailboxes, losing it. So the sender counts a direct send as
delivered only with an acknowledgement signed by the receiver's identity key.
Pure rules, standard library only.

Design:

* SELF-CERTIFYING, like a directory record or a mailbox request: it carries
  the receiver's public key, and ``receiver`` must be the hash of that key.
  The sender needs no lookup to check it.
* The signature covers the message id and the receiver, with its own domain
  prefix: it cannot be passed off as an envelope, directory or mailbox
  signature, and an acknowledgement of one message is worthless for another.
* The receiver signs only AFTER storing the message. There is no negative
  acknowledgement: anything other than a valid one means "not delivered", and
  the sender falls back to the mailboxes.

The signature is checked outside the domain, with the crypto port, like every
other signature (``check_direct_ack`` in the application layer).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

from source.domain.canonical import (
    FormatError,
    b64d,
    b64e,
    canonical_json,
    is_int,
    parse_json_object,
    require_keys,
)
from source.domain.envelope import MAX_SIGNATURE_BYTES
from source.domain.identifiers import MessageId, UserId

DIRECT_ACK_VERSION = 1
MAX_PUBLIC_KEY_BYTES = 256
MAX_DIRECT_ACK_BYTES = 2 * 1024

_SIGNING_DOMAIN = b"mensajeria/direct-ack/v1\0"
_KEYS = {"v", "msg", "to", "pk", "sig"}


@dataclass(frozen=True)
class DirectAck:
    """The receiver's signed confirmation that it stored ``message_id``.

    Build it with ``DirectAck.build`` so the signature is correct.
    """

    message_id: MessageId
    receiver: UserId
    public_key: bytes
    signature: bytes
    version: int = DIRECT_ACK_VERSION

    def __post_init__(self) -> None:
        if not is_int(self.version) or self.version != DIRECT_ACK_VERSION:
            raise FormatError("unsupported direct ack version")
        if not isinstance(self.message_id, MessageId):
            raise FormatError("message_id must be a MessageId")
        if not isinstance(self.receiver, UserId):
            raise FormatError("receiver must be a UserId")
        if not isinstance(self.public_key, bytes) or not (
            1 <= len(self.public_key) <= MAX_PUBLIC_KEY_BYTES
        ):
            raise FormatError(f"public_key must be 1 to {MAX_PUBLIC_KEY_BYTES} bytes")
        if not isinstance(self.signature, bytes) or not (
            1 <= len(self.signature) <= MAX_SIGNATURE_BYTES
        ):
            raise FormatError(f"signature must be 1 to {MAX_SIGNATURE_BYTES} bytes")

    # signature

    def _fields(self) -> dict[str, Any]:
        return {
            "v": self.version,
            "msg": self.message_id.value,
            "to": self.receiver.value,
            "pk": b64e(self.public_key),
        }

    def signing_bytes(self) -> bytes:
        """Exact bytes the receiver signs. Every field except the signature."""
        return _SIGNING_DOMAIN + canonical_json(self._fields())

    def identity_matches(self) -> bool:
        """Is ``receiver`` the hash of the carried public key?"""
        return UserId.from_public_key(self.public_key) == self.receiver

    @classmethod
    def build(
        cls,
        *,
        message_id: MessageId,
        public_key: bytes,
        sign: Callable[[bytes], bytes],
    ) -> DirectAck:
        """Create a signed acknowledgement. ``receiver`` is derived from the key."""
        draft = cls(
            message_id=message_id,
            receiver=UserId.from_public_key(public_key),
            public_key=public_key,
            signature=b"\x00",  # placeholder, replaced below
        )
        return replace(draft, signature=sign(draft.signing_bytes()))

    # serialization

    def to_bytes(self) -> bytes:
        return canonical_json({**self._fields(), "sig": b64e(self.signature)})

    @classmethod
    def from_bytes(cls, data: bytes) -> DirectAck:
        """Read an acknowledgement received from the network; reject anything inexact."""
        obj = parse_json_object(data, MAX_DIRECT_ACK_BYTES)
        require_keys(obj, _KEYS)
        try:
            return cls(
                version=obj["v"],
                message_id=MessageId(obj["msg"]),
                receiver=UserId(obj["to"]),
                public_key=b64d(obj["pk"]),
                signature=b64d(obj["sig"]),
            )
        except ValueError as exc:
            if isinstance(exc, FormatError):
                raise
            raise FormatError(str(exc)) from exc
