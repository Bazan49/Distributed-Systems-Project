"""The directory as the CLIENT uses it: announce my presence and find contacts.

* ``publish``: sign a new record of my own (my public key, a lease and, if
  announced, the endpoint where I take direct deliveries) and store it on my
  nodes with the write quorum.
* ``announce_endpoint``: set the endpoint my next records carry.
* ``renew_if_due``: publish again when the lease is close to its end. The app
  calls it periodically (every few seconds); most calls do nothing. After a
  failed attempt it waits before the next one, longer after each failure in a
  row (exponential backoff with jitter, ``source.domain.backoff``), so that
  nodes that cannot take the record are not asked again every round.
* ``resolve_contact``: the newest valid record of a contact, or None if the
  contact is unknown or offline (lease ended).
* ``direct_endpoint``: where a contact takes direct deliveries now, or None.

The rules (version numbers, when to renew) live in ``source.domain.presence``;
the quorum (which nodes, how to combine answers, checking every record again)
in ``QuorumClient``. This service only adds the user's key and the clock.

The node side of the directory is ``DirectoryService``; this is the client side.

Logs (see ``docs/logging.md``), once per publication:

* ``presence.published`` (DEBUG: it happens every ~10 s) with the ``version``
  and ``expires_in_ms``, how long the new presence lasts;
* ``presence.renew_failed`` (WARNING) with the ``version`` that was not
  accepted, ``expires_in_ms``, how long the PREVIOUS presence still lasts
  (0: the user already looks offline), and ``retry_in_ms``, the wait before
  ``renew_if_due`` tries again.

Depends only on ports, other use cases and the domain: no network, no SQLite.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from source.application.observability import get_logger
from source.application.ports.clock import ClockPort
from source.application.ports.crypto import CryptoPort
from source.application.use_cases.directory import DEFAULT_MAX_LEASE_MS
from source.application.use_cases.identity import UnlockedIdentity
from source.application.use_cases.quorum import QuorumClient, WriteResult
from source.domain.backoff import Backoff
from source.domain.canonical import is_int
from source.domain.directory import build_record
from source.domain.endpoint import Endpoint
from source.domain.identifiers import UserId
from source.domain.presence import next_version, renewal_due
from source.domain.records import DirectoryRecord

log = get_logger(__name__)

DEFAULT_LEASE_MS = 30_000  # a presence lasts 30 s unless renewed
DEFAULT_RENEW_MARGIN_MS = 20_000  # renew when 20 s are left: about every 10 s
# After a failed attempt: about 1, 2, 4, then 8 s at most. With the defaults
# (a 20 s margin, the client's 0.5 s tick, a 2 s quorum deadline), a failed
# renewal is retried several times before the previous presence ends, and
# once the nodes answer again the user looks online within a few seconds.
DEFAULT_RETRY = Backoff(base_ms=1_000, cap_ms=8_000)


@dataclass(frozen=True)
class PresencePolicy:
    """How long a presence lasts, how early it is renewed and how it is retried.

    With the defaults the record is renewed about every 10 s, so if one
    attempt fails (no quorum) there is still time for several retries before
    the user looks offline.

    ``retry`` spaces the attempts after a failure. Its ceiling is at most
    ``renew_margin_ms``, so a failed renewal is always retried before the
    previous presence ends.
    """

    lease_ms: int = DEFAULT_LEASE_MS
    renew_margin_ms: int = DEFAULT_RENEW_MARGIN_MS
    retry: Backoff = field(default=DEFAULT_RETRY)

    def __post_init__(self) -> None:
        if not is_int(self.lease_ms) or not 1 <= self.lease_ms <= DEFAULT_MAX_LEASE_MS:
            # Nodes refuse longer leases (DirectoryPolicy.max_lease_ms).
            raise ValueError(
                f"lease_ms must be an integer from 1 to {DEFAULT_MAX_LEASE_MS}"
            )
        if not is_int(self.renew_margin_ms) or not (
            0 < self.renew_margin_ms < self.lease_ms
        ):
            raise ValueError("renew_margin_ms must be an integer in (0, lease_ms)")
        if not isinstance(self.retry, Backoff) or (
            self.retry.cap_ms > self.renew_margin_ms
        ):
            raise ValueError("retry must be a Backoff whose cap is <= renew_margin_ms")


@dataclass(frozen=True)
class PublishAttempt:
    """One attempt to publish my presence."""

    record: DirectoryRecord  # what was sent (signed, with its version and lease)
    result: WriteResult  # which nodes confirmed it

    @property
    def accepted(self) -> bool:
        return self.result.accepted


class DirectoryClient:
    def __init__(
        self,
        me: UnlockedIdentity,
        quorum: QuorumClient,
        crypto: CryptoPort,
        clock: ClockPort,
        policy: PresencePolicy | None = None,
        rng: random.Random | None = None,
    ) -> None:
        """Args:
        rng: source of the retry jitter. By default ``random.SystemRandom``:
            two clients started at the same moment never share a sequence.
            Tests inject a seeded ``random.Random`` to be deterministic.
        """
        self._me = me
        self._quorum = quorum
        self._crypto = crypto
        self._clock = clock
        self._policy = policy if policy is not None else PresencePolicy()
        self._rng = rng if rng is not None else random.SystemRandom()
        self._last_version = 0  # highest version this session ever signed
        self._online_until_ms: int | None = None  # lease of the last ACCEPTED record
        self._endpoint: Endpoint | None = None  # announced in my records
        self._failures = 0  # failed publications in a row
        # No retry before this (monotonic) time; None: no failure to wait for.
        self._retry_at_ms: int | None = None

    def announce_endpoint(self, endpoint: Endpoint | None) -> None:
        """From the next ``publish`` on, my records announce ``endpoint``.

        None: they announce none, and senders use only the mailboxes.
        """
        self._endpoint = endpoint

    # my presence
    def publish(self) -> PublishAttempt:
        """Sign and publish a new record of mine now, with a full lease.

        Every call uses a new, higher version (even if a previous attempt
        failed: some node may have stored it anyway). If the quorum is not
        reached, my presence is not considered renewed and ``renew_if_due``
        will try again, after a backoff.
        """
        now = self._clock.now_ms()
        version = next_version(self._last_version, now)
        record = build_record(
            public_key=self._me.public_key,
            version=version,
            expires_at_ms=now + self._policy.lease_ms,
            sign=lambda data: self._crypto.sign(self._me.private_key, data),
            endpoint=self._endpoint,
        )
        self._last_version = version
        result = self._quorum.publish_record(record)
        if result.accepted:
            # 1. Accepted: the presence lasts a new lease, and the backoff restarts.
            self._online_until_ms = record.expires_at_ms
            self._failures = 0
            self._retry_at_ms = None
            log.debug(
                "presence.published",
                version=version,
                expires_in_ms=record.expires_at_ms - now,
            )
        else:
            # 2. Not accepted: wait longer after each failure in a row before
            #    ``renew_if_due`` tries again.
            self._failures += 1
            wait = self._policy.retry.wait_ms(self._failures, self._rng)
            self._retry_at_ms = self._clock.monotonic_ms() + wait
            left = 0 if self._online_until_ms is None else self._online_until_ms - now
            log.warning(
                "presence.renew_failed",
                version=version,
                expires_in_ms=max(left, 0),
                retry_in_ms=wait,
            )
        return PublishAttempt(record=record, result=result)

    def renew_if_due(self) -> PublishAttempt | None:
        """Publish if there is no accepted presence or its lease is about to end.

        After a failed attempt, nothing is published until its backoff has
        passed. Returns the attempt, or None if nothing had to be done (or
        not yet). Meant to be called periodically (a timer or the app's main
        loop).
        """
        # 1. Is a publication due at all?
        if not renewal_due(
            self._clock.now_ms(), self._online_until_ms, self._policy.renew_margin_ms
        ):
            return None
        # 2. After a failure, not before its wait has passed.
        if self._retry_at_ms is not None and (
            self._clock.monotonic_ms() < self._retry_at_ms
        ):
            return None
        return self.publish()

    @property
    def online_until_ms(self) -> int | None:
        """End of my current presence lease, or None if I look offline now."""
        if (
            self._online_until_ms is None
            or self._online_until_ms <= self._clock.now_ms()
        ):
            return None
        return self._online_until_ms

    # contacts
    def resolve_contact(self, user_id: UserId) -> DirectoryRecord | None:
        """The newest valid record of ``user_id``, or None if unknown or offline.

        Every record was already checked by ``QuorumClient.resolve`` (identity,
        signature, lease), so a node cannot forge or extend a presence.
        """
        return self._quorum.resolve(user_id)

    def is_online(self, user_id: UserId) -> bool:
        """True if ``user_id`` has a presence whose lease has not ended."""
        return self.resolve_contact(user_id) is not None

    def direct_endpoint(self, user_id: UserId) -> Endpoint | None:
        """Where ``user_id`` takes direct deliveries now, from their signed presence.

        None if they look offline or their presence announces no endpoint.
        """
        record = self.resolve_contact(user_id)
        return None if record is None else record.endpoint
