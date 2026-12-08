"""Directory records: a user's signed announcement.

A record says: "I am ``user_id``, my public key is ``payload``, and I am present
until ``expires_at_ms``".

Design:

* The record is SELF-CERTIFYING. ``user_id`` is the SHA-256 of the public key,
  and the key travels in ``payload``. Anyone can check that the key matches the
  id, and then check the signature with that key. Nobody can publish a record for
  a user without that user's private key.
* The signature covers EVERY field (id, version, expiry and key), so a captured
  record cannot be altered, for example to make a presence last longer.
* ``version`` only goes up: of two valid records, the higher version wins.
* ``expires_at_ms`` is the presence lease: if the user does not
  renew it, the user looks offline.
* The signing context has its own prefix, so a directory signature can never be
  replayed as an envelope signature, or the other way round.

Two formats. The payload is the raw public key in both.

* v1: no endpoint. A direct sender needs another way to reach the device
  (Ray's named inbox, in Phase 1); over TCP it uses the mailboxes.
* v2: adds ``endpoint``, the ``host:port`` where the device takes direct
  deliveries. It is inside the signature: if a node changes it, or removes it
  (the record would then be read as v1), the bytes no longer match what the
  user signed and the record is rejected.

The format version is not stored: it follows from whether there is an endpoint.
``to_bytes``/``from_bytes`` are the wire form, strictly checked on arrival.
"""

from __future__ import annotations

from collections.abc import Callable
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
from source.domain.endpoint import Endpoint
from source.domain.envelope import MAX_SIGNATURE_BYTES
from source.domain.identifiers import UserId
from source.domain.records import DirectoryRecord

FORMAT_WITHOUT_ENDPOINT = 1
FORMAT_WITH_ENDPOINT = 2
MAX_PUBLIC_KEY_BYTES = 256
MAX_RECORD_BYTES = 4 * 1024

_KEYS_V1 = {"v", "user", "ver", "exp", "pk", "sig"}
_KEYS_V2 = _KEYS_V1 | {"ep"}

# Different from the envelope's prefix on purpose (cross-protocol replay protection).
_SIGNING_DOMAIN = b"mensajeria/directory/v1\0"


class DirectoryRecordError(ValueError):
    """The record is not well formed."""


def validate_shape(record: DirectoryRecord) -> None:
    """Check types and sizes of every field.

    Raises:
        DirectoryRecordError: something is out of range or of the wrong type.
    """
    if not isinstance(record.user_id, UserId):
        raise DirectoryRecordError("user_id must be a UserId")
    if not is_int(record.version) or record.version < 1:
        raise DirectoryRecordError("version must be an integer >= 1")
    if not is_int(record.expires_at_ms) or record.expires_at_ms < 0:
        raise DirectoryRecordError(
            "expires_at_ms must be an integer >= 0 (milliseconds)"
        )
    if (
        not isinstance(record.payload, bytes)
        or not 1 <= len(record.payload) <= MAX_PUBLIC_KEY_BYTES
    ):
        raise DirectoryRecordError(f"payload must be 1 to {MAX_PUBLIC_KEY_BYTES} bytes")
    if (
        not isinstance(record.signature, bytes)
        or not 1 <= len(record.signature) <= MAX_SIGNATURE_BYTES
    ):
        raise DirectoryRecordError(
            f"signature must be 1 to {MAX_SIGNATURE_BYTES} bytes"
        )
    if record.endpoint is not None and not isinstance(record.endpoint, Endpoint):
        raise DirectoryRecordError("endpoint must be an Endpoint or None")


def format_version(record: DirectoryRecord) -> int:
    """v2 if the record announces an endpoint, v1 otherwise."""
    return FORMAT_WITHOUT_ENDPOINT if record.endpoint is None else FORMAT_WITH_ENDPOINT


def _fields(record: DirectoryRecord) -> dict[str, Any]:
    """Every signed field. The key goes in hex here, as it always has been signed."""
    body: dict[str, Any] = {
        "v": format_version(record),
        "user": record.user_id.value,
        "ver": record.version,
        "exp": record.expires_at_ms,
        "pk": record.payload.hex(),
    }
    if record.endpoint is not None:
        body["ep"] = str(record.endpoint)
    return body


def public_key_of(record: DirectoryRecord) -> bytes:
    """The public key announced by the record (the payload, in Phase 1)."""
    return record.payload


def identity_matches(record: DirectoryRecord) -> bool:
    """Does ``user_id`` equal the hash of the announced public key?"""
    return UserId.from_public_key(record.payload) == record.user_id


def signing_bytes(record: DirectoryRecord) -> bytes:
    """The exact bytes the user signs. Covers every field except the signature."""
    validate_shape(record)
    return _SIGNING_DOMAIN + canonical_json(_fields(record))


def build_record(
    *,
    public_key: bytes,
    version: int,
    expires_at_ms: int,
    sign: Callable[[bytes], bytes],
    endpoint: Endpoint | None = None,
) -> DirectoryRecord:
    """Create a signed record. ``user_id`` is derived from the key, so it matches by construction.

    ``sign`` receives the bytes to sign and returns the signature; the application
    layer injects it (usually a method of the crypto port).
    """
    draft = DirectoryRecord(
        user_id=UserId.from_public_key(public_key),
        version=version,
        payload=public_key,
        signature=b"\x00",  # placeholder, replaced below
        expires_at_ms=expires_at_ms,
        endpoint=endpoint,
    )
    signature = sign(signing_bytes(draft))
    return DirectoryRecord(
        user_id=draft.user_id,
        version=version,
        payload=public_key,
        signature=signature,
        expires_at_ms=expires_at_ms,
        endpoint=endpoint,
    )


def to_bytes(record: DirectoryRecord) -> bytes:
    """Wire form: canonical JSON with the key and the signature in base64url."""
    validate_shape(record)
    wire = {
        **_fields(record),
        "pk": b64e(record.payload),
        "sig": b64e(record.signature),
    }
    return canonical_json(wire)


def from_bytes(data: bytes) -> DirectoryRecord:
    """Read a record received from the network; reject anything inexact.

    Checks the format only. The signature is checked by whoever trusts the
    record (``check_record_authenticity``).

    Raises:
        FormatError: the bytes are not exactly a well-formed v1 or v2 record.
    """
    obj = parse_json_object(data, MAX_RECORD_BYTES)
    version = obj.get("v")
    if not is_int(version) or version not in (
        FORMAT_WITHOUT_ENDPOINT,
        FORMAT_WITH_ENDPOINT,
    ):
        raise FormatError("unsupported directory record version")
    require_keys(obj, _KEYS_V2 if version == FORMAT_WITH_ENDPOINT else _KEYS_V1)
    try:
        record = DirectoryRecord(
            user_id=UserId(obj["user"]),
            version=obj["ver"],
            payload=b64d(obj["pk"]),
            signature=b64d(obj["sig"]),
            expires_at_ms=obj["exp"],
            endpoint=Endpoint.parse(obj["ep"]) if "ep" in obj else None,
        )
        validate_shape(record)
    except ValueError as exc:
        if isinstance(exc, FormatError):
            raise
        raise FormatError(str(exc)) from exc
    return record
