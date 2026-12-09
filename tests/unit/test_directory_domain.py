"""Tests for source.domain.directory ."""

import json
from dataclasses import replace
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from source.adapters.memory.crypto import FakeCrypto
from source.domain.canonical import FormatError
from source.domain.directory import (
    FORMAT_WITH_ENDPOINT,
    FORMAT_WITHOUT_ENDPOINT,
    MAX_PUBLIC_KEY_BYTES,
    DirectoryRecordError,
    build_record,
    format_version,
    from_bytes,
    identity_matches,
    public_key_of,
    signing_bytes,
    to_bytes,
    validate_shape,
)
from source.domain.endpoint import Endpoint
from source.domain.envelope import MAX_SIGNATURE_BYTES, Envelope
from source.domain.identifiers import MessageId, UserId
from source.domain.records import DirectoryRecord

NOW = 1_700_000_000_000
crypto = FakeCrypto()
KEYS = crypto.generate_key_pair()


def tweak(record: DirectoryRecord, **changes: Any) -> DirectoryRecord:
    """A copy of ``record`` with some fields changed (to build tampered records)."""
    return replace(record, **changes)


ENDPOINT = Endpoint("dev-a", 7100)


def make(endpoint: Endpoint | None = None, **changes: Any) -> DirectoryRecord:
    record = build_record(
        public_key=KEYS.public_key,
        version=5,
        expires_at_ms=NOW + 60_000,
        sign=lambda data: crypto.sign(KEYS.private_key, data),
        endpoint=endpoint,
    )
    return tweak(record, **changes)


def signature_is_valid(record: DirectoryRecord) -> bool:
    return crypto.verify(public_key_of(record), signing_bytes(record), record.signature)


def test_build_record_derives_the_user_id_from_the_key() -> None:
    record = make()
    assert record.user_id == UserId.from_public_key(KEYS.public_key)
    assert identity_matches(record)
    assert public_key_of(record) == KEYS.public_key


def test_a_built_record_has_a_valid_signature() -> None:
    record = make()
    assert crypto.verify(KEYS.public_key, signing_bytes(record), record.signature)


def test_signing_bytes_are_deterministic() -> None:
    assert signing_bytes(make()) == signing_bytes(make())


@pytest.mark.parametrize(
    "field,value",
    [
        ("version", 6),
        ("expires_at_ms", NOW + 120_000),
        ("payload", b"another-key"),
        ("user_id", UserId.from_public_key(b"someone else")),
    ],
)
def test_every_signed_field_changes_the_signing_bytes(
    field: str, value: object
) -> None:
    assert signing_bytes(tweak(make(), **{field: value})) != signing_bytes(make())


def test_the_signature_itself_is_not_part_of_the_signed_bytes() -> None:
    assert signing_bytes(tweak(make(), signature=b"different")) == signing_bytes(make())


def test_directory_and_envelope_signatures_cannot_be_confused() -> None:
    """Domain separation: the two signing contexts start with different prefixes."""
    alice, bob = UserId.from_public_key(b"alice"), UserId.from_public_key(b"bob")
    envelope = Envelope.build(
        message_id=MessageId.new(),
        sender=alice,
        receiver=bob,
        ciphertext=b"x",
        sign=lambda _d: b"sig",
    )
    assert signing_bytes(make()).startswith(b"mensajeria/directory/v1\0")
    assert envelope.signing_bytes().startswith(b"mensajeria/envelope/v1\0")
    assert not signing_bytes(make()).startswith(b"mensajeria/envelope/")


def test_identity_does_not_match_when_the_id_is_someone_elses() -> None:
    assert not identity_matches(make(user_id=UserId.from_public_key(b"someone else")))


# ---------------- shape validation ----------------
def test_a_good_record_is_well_formed() -> None:
    validate_shape(make())


@pytest.mark.parametrize(
    "changes",
    [
        {"version": 0},
        {"version": -1},
        {"version": True},  # bool is not a real integer here
        {"version": 1.5},
        {"expires_at_ms": -1},
        {"expires_at_ms": 1.5},
        {"expires_at_ms": True},
        {"payload": b""},
        {"payload": b"k" * (MAX_PUBLIC_KEY_BYTES + 1)},
        {"payload": "not bytes"},
        {"signature": b""},
        {"signature": b"s" * (MAX_SIGNATURE_BYTES + 1)},
        {"signature": "not bytes"},
        {"user_id": "a-plain-string"},
    ],
)
def test_malformed_records_are_rejected(changes: dict[str, object]) -> None:
    with pytest.raises(DirectoryRecordError):
        validate_shape(make(**changes))


def test_signing_bytes_refuse_a_malformed_record() -> None:
    with pytest.raises(DirectoryRecordError):
        signing_bytes(make(version=0))


def test_the_largest_allowed_values_are_accepted() -> None:
    validate_shape(
        make(payload=b"k" * MAX_PUBLIC_KEY_BYTES, signature=b"s" * MAX_SIGNATURE_BYTES)
    )


def test_an_endpoint_of_the_wrong_type_is_malformed() -> None:
    with pytest.raises(DirectoryRecordError):
        validate_shape(make(endpoint="dev-a:7100"))


# ---------------- v2: the endpoint is signed ----------------
def test_without_endpoint_the_record_keeps_the_v1_signed_bytes() -> None:
    record = make()
    assert format_version(record) == FORMAT_WITHOUT_ENDPOINT
    assert signing_bytes(record) == (
        b"mensajeria/directory/v1\0"
        + b'{"exp":%d,"pk":"%s","user":"%s","v":1,"ver":5}'
        % (NOW + 60_000, KEYS.public_key.hex().encode(), record.user_id.value.encode())
    )


def test_with_endpoint_the_record_is_v2_and_signs_it() -> None:
    record = make(endpoint=ENDPOINT)
    assert format_version(record) == FORMAT_WITH_ENDPOINT
    assert b'"ep":"dev-a:7100"' in signing_bytes(record)
    assert b'"v":2' in signing_bytes(record)
    assert signature_is_valid(record)


def test_a_redirected_endpoint_breaks_the_signature() -> None:
    record = make(endpoint=ENDPOINT)
    assert not signature_is_valid(tweak(record, endpoint=Endpoint("evil", 7100)))
    assert not signature_is_valid(tweak(record, endpoint=Endpoint("dev-a", 7101)))


def test_removing_the_endpoint_breaks_the_signature() -> None:
    """A node cannot turn a v2 record into a v1 one to hide where the user is."""
    assert not signature_is_valid(tweak(make(endpoint=ENDPOINT), endpoint=None))


def test_adding_an_endpoint_breaks_the_signature() -> None:
    assert not signature_is_valid(tweak(make(), endpoint=ENDPOINT))


# ---------------- wire format ----------------
@given(
    version=st.integers(min_value=1, max_value=2**53),
    expires_at_ms=st.integers(min_value=0, max_value=2**53),
    with_endpoint=st.booleans(),
    port=st.integers(min_value=1, max_value=65_535),
)
def test_round_trip(
    version: int, expires_at_ms: int, with_endpoint: bool, port: int
) -> None:
    record = build_record(
        public_key=KEYS.public_key,
        version=version,
        expires_at_ms=expires_at_ms,
        sign=lambda data: crypto.sign(KEYS.private_key, data),
        endpoint=Endpoint("dev-a", port) if with_endpoint else None,
    )
    received = from_bytes(to_bytes(record))
    assert received == record
    assert signature_is_valid(received)


@pytest.mark.parametrize("endpoint", [None, ENDPOINT])
def test_every_altered_byte_is_rejected(endpoint: Endpoint | None) -> None:
    """Changing any byte either breaks the format or breaks the signature."""
    data = to_bytes(make(endpoint=endpoint))
    for i in range(len(data)):
        for replacement in {
            data[i] ^ 0x01,
            ord("0") if data[i] != ord("0") else ord("1"),
        }:
            altered = data[:i] + bytes([replacement]) + data[i + 1 :]
            try:
                record = from_bytes(altered)
            except FormatError:
                continue
            assert not signature_is_valid(record) or record == make(endpoint=endpoint)


@pytest.mark.parametrize(
    "mutate",
    [
        lambda o: o.pop("sig"),
        lambda o: o.update(extra=1),
        lambda o: o.update(v=3),
        lambda o: o.update(v=True),
        lambda o: o.update(v=1),  # v1 must not carry an endpoint
        lambda o: o.pop("ep"),  # v2 must carry one
        lambda o: o.update(ep="DEV-A:7100"),
        lambda o: o.update(ep="dev-a"),
        lambda o: o.update(ep=7100),
        lambda o: o.update(ver=0),
        lambda o: o.update(ver="5"),
        lambda o: o.update(exp=-1),
        lambda o: o.update(user="nope"),
        lambda o: o.update(pk="not base64!"),
        lambda o: o.update(pk=""),
        lambda o: o.update(sig="AA=="),  # padded: not canonical base64url
    ],
)
def test_from_bytes_rejects_anything_inexact(mutate: Any) -> None:
    obj = json.loads(to_bytes(make(endpoint=ENDPOINT)))
    mutate(obj)
    with pytest.raises(FormatError):
        from_bytes(json.dumps(obj).encode())


def test_a_v1_record_with_an_endpoint_key_is_rejected() -> None:
    obj = json.loads(to_bytes(make()))
    obj["ep"] = "dev-a:7100"
    with pytest.raises(FormatError):
        from_bytes(json.dumps(obj).encode())


@pytest.mark.parametrize("data", [b"", b"\xff", b"[]", b"{}", b"x" * 10_000])
def test_from_bytes_rejects_garbage(data: bytes) -> None:
    with pytest.raises(FormatError):
        from_bytes(data)
