"""ClientApp: the client's public API. One object that wires every client use case.

Two lifetimes:

* **Always available** (built once): identity, sending, receiving, contacts,
  membership and the quorum client. They need no private key.
* **Per session** (built on login, dropped on logout): the peer transport,
  the directory client and the delivery policy. They all depend on WHO is
  logged in: the transport is opened for this session (a server whose
  endpoint the presence announces), and the directory client signs presence
  records with the private key. So ``ClientApp`` receives a factory,
  ``peers_for(user_id)``, rather than a transport. The transport never gets
  the key: the app signs what it acknowledges, as it signs everything else.

The periodic work of a connected client lives in ``tick()``, in this order:

1. refresh the membership view, so the next calls ask live nodes;
2. renew the presence record if its lease is ending;
3. collect from the mailboxes, receive, queue receipts for the texts that
   arrived (so their senders see them delivered), and acknowledge to the
   nodes what was settled;
4. skip ordering gaps whose deadline passed;
5. deliver whatever is due in the outbox (including the answers that
   receiving may have queued, such as contact acceptances).

``tick()`` is cheap to call often: steps 1 and 3 run at most once per
interval of ``ClientPolicy``; steps 2, 4 and 5 do nothing when nothing is due.
The caller decides the cadence (the device's main loop, a test).

Step 1 waits for every node, up to the deadline, so one node that does not
answer makes it last the whole deadline. ``tick`` is therefore three public
steps: ``membership_due``, ``ping_nodes`` and ``finish_tick``. A caller that
serialises the calls with a lock can call them itself and release the lock
during ``ping_nodes``, so that the other calls do not wait for the ping.

Direct envelopes from peers arrive through ``receive_direct``: the peer
transport is told to call it on login. An envelope is confirmed to its sender
only if it was settled, with an acknowledgement signed by the user
(``DirectAck``); otherwise none goes back and the sender falls back to the
mailboxes.

Change listeners (``add_change_listener``) are called when a conversation
may look different: messages were stored in the history (texts, contact
messages), or a sent message changed state (delivered, accepted by the
mailboxes, expired). Never for a tick that changed nothing, so an
interface can wait for them instead of polling.

Not thread-safe: the caller serialises the calls (for example, with a lock).
The one exception is ``ping_nodes``: it only waits for the network and
changes nothing, so it may run while another call is in progress.
It depends only on ports, the other use cases and the domain: no network, no SQLite.
"""

from __future__ import annotations

import random
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from enum import Enum

from source.application.observability import get_logger
from source.application.ports.clock import ClockPort
from source.application.ports.crypto import CryptoPort
from source.application.ports.local_store import LocalStorePort
from source.application.ports.node_gateway import NodeGatewayPort
from source.application.ports.peer_transport import PeerTransportPort
from source.application.use_cases.client_directory import (
    DirectoryClient,
    PresencePolicy,
)
from source.application.use_cases.contacts import (
    AddResult,
    ContactsService,
    ContactView,
)
from source.application.use_cases.delivery import (
    DeliveryOutcome,
    DeliveryPolicy,
    DeliveryReport,
    DeliveryService,
)
from source.application.use_cases.identity import IdentityService, UnlockedIdentity
from source.application.use_cases.membership import MembershipService
from source.application.use_cases.quorum import QuorumClient, QuorumPolicy
from source.application.use_cases.receipts import ReceiptsService
from source.application.use_cases.receive_messages import (
    BatchResult,
    GapReport,
    ReceiveMessagesService,
    ReceiveResult,
)
from source.application.use_cases.send_message import (
    SendMessageService,
    UnknownMessageError,
)
from source.domain.canonical import is_int
from source.domain.contacts import ContactState
from source.domain.direct_ack import DirectAck
from source.domain.envelope import Envelope, MessageKind
from source.domain.identifiers import Alias, ConversationId, MessageId, UserId
from source.domain.mailbox_access import (
    MAX_ACK_IDS,
    MAX_COLLECT_LIMIT,
    MailboxAction,
    MailboxRequest,
)
from source.domain.messages import OutgoingMessage, ReceivedMessage
from source.domain.ordering import OrderingPolicy
from source.domain.outgoing_status import OutgoingStatus
from source.domain.records import NodeReply

__all__ = [
    "ChangeListener",
    "ClientApp",
    "ClientError",
    "ClientPolicy",
    "EntryKind",
    "HistoryEntry",
    "NotLoggedInError",
    "Profile",
    "TickReport",
]

log = get_logger(__name__)


ChangeListener = Callable[[], None]
"""Called with no arguments when a conversation may look different."""

# A sent message changed state (its status in the history) in these outcomes.
_STATUS_CHANGES = frozenset(
    {
        DeliveryOutcome.DELIVERED_DIRECT,
        DeliveryOutcome.ACCEPTED_BY_MAILBOX,
        DeliveryOutcome.EXPIRED,
    }
)

# The only kind a conversation shows; contact messages and receipts never count.
_TEXTS = (MessageKind.TEXT,)

# errors


class ClientError(Exception):
    """Base class of the errors raised by ``ClientApp`` itself."""


class NotLoggedInError(ClientError):
    """The operation needs a logged-in user."""


class EnvelopeNotAcceptedError(ClientError):
    """A direct envelope was not settled; its sender must use the mailboxes."""


# policy


@dataclass(frozen=True)
class ClientPolicy:
    """How often ``tick()`` does its periodic network work.

    Attributes:
        membership_refresh_ms: ping every node at most this often. Must stay
            well below the membership's dead timeout (15 s by default): a
            node not heard from for that long is considered dead.
        collect_interval_ms: collect from the mailboxes at most this often.
            Must stay well below the receiver's gap timeout (2 min), so that
            a message waiting in a mailbox fills its gap before it is skipped.
        collect_limit: most envelopes asked for per collect.
    """

    membership_refresh_ms: int = 5_000
    collect_interval_ms: int = 10_000
    collect_limit: int = 100

    def __post_init__(self) -> None:
        """Refuse intervals that are not positive and a collect limit out of range."""
        for name in ("membership_refresh_ms", "collect_interval_ms", "collect_limit"):
            value = getattr(self, name)
            if not is_int(value) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if self.collect_limit > MAX_COLLECT_LIMIT:
            raise ValueError(f"collect_limit must be at most {MAX_COLLECT_LIMIT}")


# views


@dataclass(frozen=True)
class Profile:
    """The logged-in user, as the interface shows it."""

    user_id: UserId
    alias: Alias
    fingerprint: str
    link: str


class EntryKind(str, Enum):
    """What one line of a conversation is."""

    RECEIVED = "received"
    """A text the contact wrote."""
    SENT = "sent"
    """A text the local user wrote (it carries its delivery status)."""
    MISSING = "missing"
    """A seq of the contact that never arrived: "waiting for this message"."""


@dataclass(frozen=True)
class HistoryEntry:
    """One line of a conversation.

    ``status`` is set only for SENT entries; ``message_id`` for every entry
    except MISSING ones; ``body`` is empty for MISSING ones.

    ``lamport`` is the message's Lamport timestamp, the history's order. A
    MISSING entry takes the one of the contact's next text, since its own is
    unknown until it arrives; after the contact's last text, it goes at the
    end with the newest one shown.
    """

    kind: EntryKind
    seq: int
    sent_at_ms: int
    lamport: int
    body: str = ""
    status: OutgoingStatus | None = None
    message_id: MessageId | None = None


@dataclass(frozen=True)
class TickReport:
    """What one ``tick()`` did."""

    membership_refreshed: bool
    presence_published: bool | None
    """None if the presence did not need renewing; else whether it was accepted."""
    collected: BatchResult | None
    """None if it was not time to collect."""
    gaps: tuple[GapReport, ...]
    delivery: DeliveryReport

    @property
    def stored(self) -> tuple[ReceivedMessage, ...]:
        """Every message stored in the history by this tick, in storage order."""
        from_mailbox = () if self.collected is None else self.collected.released
        from_gaps = tuple(d for gap in self.gaps for d in gap.released)
        return tuple(d.item for d in (*from_mailbox, *from_gaps))


# the app


@dataclass
class _Session:
    """What exists only while someone is logged in, and depends on who it is.

    The unlocked identity (it signs and decrypts), the peer transport (it
    listens for this session), the directory client (it publishes the
    user's presence) and the delivery service (it sends through both).
    Logging out drops all of it.
    """

    identity: UnlockedIdentity
    peers: PeerTransportPort
    directory: DirectoryClient
    delivery: DeliveryService


class ClientApp:
    """The client: account, contacts, conversations and the periodic network work."""

    def __init__(
        self,
        *,
        crypto: CryptoPort,
        store: LocalStorePort,
        clock: ClockPort,
        gateway: NodeGatewayPort,
        peers_for: Callable[[UserId], PeerTransportPort],
        policy: ClientPolicy | None = None,
        ordering: OrderingPolicy | None = None,
        delivery_policy: DeliveryPolicy | None = None,
        quorum_policy: QuorumPolicy | None = None,
        presence_policy: PresencePolicy | None = None,
        rng: random.Random | None = None,
    ) -> None:
        """Wire every client use case over the given ports.

        Args:
            crypto, store, clock: the device's cryptography, local store and clock.
            gateway: how the client talks to the service nodes.
            peers_for: the direct transport of a user, built on each login
                because it is addressed by the logged-in user's id.
            policy: how often ``tick`` does its periodic network work.
            ordering, delivery_policy, quorum_policy, presence_policy: the
                tunable limits of each use case; ``None`` keeps their defaults.
            rng: source of the retry jitter; ``None`` uses the operating
                system's randomness. Tests pass a seeded one.
        """
        self._crypto = crypto
        self._store = store
        self._clock = clock
        self._peers_for = peers_for
        self._policy = policy if policy is not None else ClientPolicy()
        self._delivery_policy = delivery_policy
        self._presence_policy = presence_policy
        self._rng = rng

        self._identity = IdentityService(crypto, store, clock)
        self._membership = MembershipService(clock)
        self._quorum = QuorumClient(
            gateway, self._membership, crypto, clock, quorum_policy
        )
        self._sender = SendMessageService(crypto, store, clock)
        self._contacts = ContactsService(crypto, store, clock, self._sender)
        self._receipts = ReceiptsService(store, self._sender)
        self._receiver = ReceiveMessagesService(
            crypto,
            store,
            clock,
            ordering,
            contacts=self._contacts,
            receipts=self._receipts,
        )
        self._session: _Session | None = None
        self._last_run_ms: dict[str, int] = {}
        self._listeners: list[ChangeListener] = []

    def add_change_listener(self, listener: ChangeListener) -> None:
        """Call ``listener`` whenever a conversation may look different.

        It runs in the thread that did the work (a tick, a direct envelope, a
        send), while the caller holds its lock: it must be quick and must not
        call the app back. Typically it only wakes someone up.
        """
        self._listeners.append(listener)

    def _changed(self) -> None:
        """Tell every change listener that a conversation may look different."""
        for listener in list(self._listeners):
            listener()

    # account

    def is_registered(self) -> bool:
        """True if this device already holds an identity."""
        return self._identity.is_registered()

    @property
    def logged_in(self) -> bool:
        """True if a user is logged in (the session is open)."""
        return self._session is not None

    def register(self, alias: str, password: str) -> Profile:
        """Create this device's identity and log in.

        Raises:
            ValueError: invalid alias.
            WeakPasswordError: the password does not satisfy the policy.
            AlreadyRegisteredError: this device already holds an identity.
        """
        return self._start(self._identity.register(alias, password))

    def login(self, password: str) -> Profile:
        """Unlock the identity and go online. Logging in again replaces the session.

        Raises:
            NotRegisteredError: no identity on this device.
            WrongPasswordError: wrong password.
        """
        return self._start(self._identity.unlock(password))

    def logout(self) -> None:
        """Go offline and forget the unlocked key.

        Nothing is announced: the presence simply expires with its lease, and
        senders fall back to the mailboxes. Idempotent.
        """
        if self._session is None:
            return
        user = self._session.identity.user_id
        self._session.peers.stop_listening()
        self._session = None
        log.info("session.ended", user=user)

    def profile(self) -> Profile:
        """The logged-in user: id, alias, fingerprint and contact link."""
        return self._profile(self._require_session().identity)

    # contacts

    def add_contact(self, link: str) -> AddResult:
        """Add the owner of ``link`` (see ``ContactsService.add_contact``) and send at once."""
        session = self._require_session()
        result = self._contacts.add_contact(session.identity, link)
        self._deliver(session)
        return result

    def contacts(self, state: ContactState | None = None) -> list[ContactView]:
        """Every contact (or those in ``state``), with fingerprint and look-alikes."""
        self._require_session()
        return self._contacts.contacts(state)

    def pending_requests(self) -> list[ContactView]:
        """The requests inbox, oldest first."""
        self._require_session()
        return self._contacts.pending_requests()

    def accept(self, user_id: UserId) -> ContactView:
        """Accept a pending request and send the acceptance at once."""
        session = self._require_session()
        view = self._contacts.accept(session.identity, user_id)
        self._deliver(session)
        return view

    def reject(self, user_id: UserId) -> None:
        """Reject a pending request (it is deleted; nothing is sent)."""
        self._require_session()
        self._contacts.reject(user_id)

    def remove_contact(self, user_id: UserId) -> bool:
        """Delete a contact in any state; return whether it existed."""
        self._require_session()
        return self._contacts.remove(user_id)

    # conversations

    def send(self, to: UserId, body: str) -> OutgoingMessage:
        """Send a text to an active contact; return it with its delivery state.

        The message is queued durably first, then a delivery round runs at
        once, so with the receiver online it usually comes back DELIVERED, and
        otherwise ACCEPTED (in the mailboxes) or still QUEUED (to be retried).

        Raises:
            UnknownContactError, ContactNotActiveError: see ``send_text``.
            ValueError: invalid body (empty or too large).
        """
        session = self._require_session()
        queued = self._sender.send_text(session.identity, to, body)
        self._deliver(session)
        stored = self._store.get_outgoing(queued.message_id)
        return stored if stored is not None else queued

    def retry(self, message_id: MessageId) -> OutgoingMessage:
        """Send an expired text again; return it with its delivery state.

        The same envelope goes back to the outbox (``SendMessageService.requeue``)
        and a delivery round runs at once, as for ``send``. A text that is not
        expired comes back as it is, and nothing is sent.

        Raises:
            NotLoggedInError: nobody is logged in.
            UnknownMessageError: no text with ``message_id`` was sent.
            UnknownContactError, ContactNotActiveError: see ``requeue``.
        """
        session = self._require_session()
        requeued = self._sender.requeue(message_id)
        if requeued is not None:
            self._changed()  # its line no longer says it could not be delivered
            self._deliver(session)
        stored = self._store.get_outgoing(message_id)
        if stored is None:  # requeue found it: only a store that lost it
            raise UnknownMessageError(f"no text {message_id} was sent")
        return stored

    def history(self, contact: UserId, limit: int = 50) -> list[HistoryEntry]:
        """The conversation with ``contact``: texts from both sides, oldest first.

        * Received texts are in the contact's own order (``seq``), so a message
          that arrived late is shown in its place.
        * A ``seq`` of the contact that the ordering gave up waiting for (the
          stream's skipped seqs) is shown as a MISSING entry ("waiting for
          this message"), right before the contact's next text, or at the end
          if no text of the contact follows it.
        * The two sides are interleaved by Lamport timestamp, so a reply is
          always after what it answers, even if the wall clocks disagree.
          Ties (two messages written at the same time, without seeing each
          other) go by sender id. Both participants therefore see the same
          order.

        ``limit`` bounds how many texts of EACH side are returned; contact
        messages and receipts never count.

        Raises:
            ValueError: ``limit`` is less than 1.
        """
        session = self._require_session()
        if not is_int(limit) or limit < 1:
            raise ValueError("limit must be a positive integer")
        me = session.identity.user_id
        conversation = ConversationId.between(me, contact)
        texts = self._store.list_received(conversation, limit, kinds=_TEXTS)
        stream = self._store.load_inbound_stream(conversation, contact)
        received, trailing = _received_entries(
            [m for m in texts if m.sender == contact],
            frozenset() if stream is None else stream.skipped,
            whole=len(texts) < limit,
        )
        sent = [
            HistoryEntry(
                EntryKind.SENT,
                m.seq,
                m.sent_at_ms,
                m.lamport,
                m.body,
                status=m.status,
                message_id=m.message_id,
            )
            for m in self._store.list_outgoing(
                conversation_id=conversation, kinds=_TEXTS, limit=limit
            )
        ]
        ordered = sorted(
            [(e, contact) for e in received] + [(e, me) for e in sent],
            key=lambda pair: (pair[0].lamport, pair[1].value, pair[0].seq),
        )
        entries = [entry for entry, _ in ordered]
        newest = entries[-1] if entries else None
        entries.extend(
            HistoryEntry(
                EntryKind.MISSING,
                seq,
                0 if newest is None else newest.sent_at_ms,
                0 if newest is None else newest.lamport,
            )
            for seq in trailing
        )
        return entries

    # network

    def tick(self) -> TickReport:
        """Do the periodic work of a connected client (see the module docstring).

        Raises:
            NotLoggedInError: nobody is logged in.
            StoreError: the local store failed; nothing unsafe was confirmed.
        """
        self._require_session()
        pings = self.ping_nodes() if self.membership_due() else None
        return self.finish_tick(pings)

    def membership_due(self) -> bool:
        """Is it time to ping the nodes? If so, it counts as done from now on.

        For a caller that pings outside its lock (see ``ping_nodes``): since
        it is marked done at once, two callers never both get True.
        """
        return self._due("membership", self._policy.membership_refresh_ms)

    def ping_nodes(self) -> list[NodeReply[None]]:
        """Ping every node and return the replies, for ``finish_tick``.

        Thread-safe, unlike the rest of the client: it only waits for the
        network (up to the deadline, for nodes that do not answer) and
        changes nothing, so it may run while another call is in progress.
        """
        return self._quorum.ping_all()

    def finish_tick(self, pings: Sequence[NodeReply[None]] | None) -> TickReport:
        """The rest of a ``tick``, after its ping (or without one).

        ``pings`` are the replies of ``ping_nodes`` if it was due in this
        round (``membership_due`` said so), or None. It notes them, then does
        steps 2 to 5. It never pings by itself, so a caller with a lock can
        ping outside it.

        Raises:
            NotLoggedInError: nobody is logged in.
            StoreError: the local store failed; nothing unsafe was confirmed.
        """
        session = self._require_session()
        if pings is not None:
            self._quorum.observe_pings(pings)
        attempt = session.directory.renew_if_due()
        collected = (
            self._collect(session)
            if self._due("collect", self._policy.collect_interval_ms)
            else None
        )
        gaps = tuple(self._receiver.expire_gaps(session.identity))
        delivery = session.delivery.deliver_due()
        report = TickReport(
            membership_refreshed=pings is not None,
            presence_published=None if attempt is None else attempt.accepted,
            collected=collected,
            gaps=gaps,
            delivery=delivery,
        )
        if report.stored or _changes_status(delivery):
            self._changed()
        _log_tick(report)
        return report

    def receive_direct(self, envelope: Envelope) -> ReceiveResult:
        """Receive an envelope a peer sent straight to us.

        Raises:
            NotLoggedInError: nobody is logged in.
        """
        session = self._require_session()
        result = self._receiver.receive(session.identity, envelope)
        if result.released:
            self._changed()
        return result

    # internals

    def _start(self, identity: UnlockedIdentity) -> Profile:
        """Open a session for ``identity``: listen, resume ordering, announce presence."""
        # 1. Close any previous session: logging in again replaces it.
        self.logout()

        # 2. Get what depends on WHO is logged in. ``peers_for`` gives a new
        #    direct transport for this session, built by the deployment; the
        #    directory client signs presence records with the user's key;
        #    delivery sends through both.
        peers = self._peers_for(identity.user_id)
        directory = DirectoryClient(
            identity,
            self._quorum,
            self._crypto,
            self._clock,
            self._presence_policy,
            self._rng,
        )
        delivery = DeliveryService(
            self._store,
            peers,
            self._quorum,
            directory,
            self._clock,
            self._crypto,
            self._delivery_policy,
            self._rng,
        )
        self._session = _Session(identity, peers, directory, delivery)

        # 3. Forget when the periodic tasks last ran, so the first tick
        #    refreshes the membership and collects the mailboxes at once.
        self._last_run_ms.clear()

        # 4. Start taking direct envelopes, and announce where in the presence:
        #    from now on peers can reach us.
        directory.announce_endpoint(peers.start_listening(self._on_direct))

        # 5. Reload the ordering state of every contact, so the gap timers of
        #    messages waiting since the last session run again.
        self._receiver.resume(identity)

        # 6. Find out which nodes are alive before talking to them.
        if self.membership_due():
            self._quorum.refresh_membership()

        # 7. Announce the presence ("online until..."), so senders try the
        #    direct path instead of the mailboxes.
        directory.renew_if_due()

        log.info("session.started", user=identity.user_id)
        return self._profile(identity)

    def _on_direct(self, envelope: Envelope) -> DirectAck:
        """Listener for the peer transport: the user's signed acknowledgement.

        Signed only after the envelope was settled, so the sender marks it
        delivered only when it really was. Raising means "not delivered":
        no acknowledgement goes back, and the sender uses the mailboxes.
        """
        if not self.receive_direct(envelope).acknowledge:
            raise EnvelopeNotAcceptedError("envelope not settled")
        identity = self._require_session().identity
        return DirectAck.build(
            message_id=envelope.message_id,
            public_key=identity.public_key,
            sign=lambda data: self._crypto.sign(identity.private_key, data),
        )

    def _deliver(self, session: _Session) -> DeliveryReport:
        """Run one delivery round now, right after something was queued.

        ``send``, ``add_contact`` and ``accept`` call it so that what the user
        just did leaves at once instead of waiting for the next ``tick``. It
        tells the listeners if some message changed state.

        It never pings the nodes: it uses the membership the ticks keep up to
        date, so what the user just did never waits for a node that does not
        answer. Every call it makes also tells the membership who answered.
        """
        report = session.delivery.deliver_due()
        if _changes_status(report):
            self._changed()
        return report

    def _collect(self, session: _Session) -> BatchResult:
        """Collect the user's mailboxes, receive what came, and confirm it.

        In this order: ask the nodes for the pending envelopes (one signed
        COLLECT request), receive them all, queue receipts for the texts that
        arrived, and finally acknowledge to the nodes every envelope that was
        settled, in batches of at most ``MAX_ACK_IDS`` ids, so they delete it.
        """
        identity = session.identity
        request = self._mailbox_request(
            identity, MailboxAction.COLLECT, limit=self._policy.collect_limit
        )
        envelopes = self._quorum.collect(request).envelopes
        batch = self._receiver.receive_batch(identity, envelopes)
        # Before acknowledging: if the client stops in between, the envelopes
        # are collected again and only then dropped as duplicates.
        self._receipts.send_receipts(identity, batch.results)
        ids = batch.to_acknowledge
        for start in range(0, len(ids), MAX_ACK_IDS):
            self._quorum.acknowledge(
                self._mailbox_request(
                    identity,
                    MailboxAction.ACKNOWLEDGE,
                    message_ids=ids[start : start + MAX_ACK_IDS],
                )
            )
        return batch

    def _mailbox_request(
        self,
        identity: UnlockedIdentity,
        action: MailboxAction,
        *,
        limit: int = 0,
        message_ids: Sequence[MessageId] = (),
    ) -> MailboxRequest:
        """A request to the user's own mailbox, signed with their key and dated now.

        The nodes accept it only from the owner of the mailbox, only while it
        is fresh, and only once (each request carries its own nonce).
        """
        return MailboxRequest.build(
            action=action,
            public_key=identity.public_key,
            issued_at_ms=self._clock.now_ms(),
            limit=limit,
            message_ids=message_ids,
            sign=lambda data: self._crypto.sign(identity.private_key, data),
        )

    def _due(self, task: str, interval_ms: int) -> bool:
        """True (and mark it as run) if ``task`` has not run in the last ``interval_ms``."""
        now = self._clock.monotonic_ms()
        last = self._last_run_ms.get(task)
        if last is not None and now - last < interval_ms:
            return False
        self._last_run_ms[task] = now
        return True

    def _require_session(self) -> _Session:
        """The current session.

        Raises:
            NotLoggedInError: nobody is logged in.
        """
        if self._session is None:
            raise NotLoggedInError("log in first")
        return self._session

    def _profile(self, identity: UnlockedIdentity) -> Profile:
        """The user as the interface shows it: id, alias, fingerprint and link."""
        return Profile(
            user_id=identity.user_id,
            alias=identity.alias,
            fingerprint=self._contacts.my_fingerprint(identity),
            link=self._contacts.my_link(identity),
        )


def _changes_status(report: DeliveryReport) -> bool:
    """True if some sent message changed state in this delivery round."""
    return any(outcome in _STATUS_CHANGES for _, outcome in report.outcomes)


def _received_entries(
    texts: Sequence[ReceivedMessage], skipped: Collection[int], whole: bool
) -> tuple[list[HistoryEntry], list[int]]:
    """The contact's texts in seq order, each after the MISSING entries before it.

    ``skipped`` are the seqs the ordering gave up waiting for. Only those in
    the part of the conversation that was read are shown: all of them if
    ``whole`` (every text of the contact was read), otherwise those after the
    oldest text read. Each one goes right before the contact's next text and
    takes its timestamps. The ones after the contact's last text have no next
    text: they come back apart, in seq order, for the caller to put at the end.
    """
    ordered = sorted(texts, key=lambda m: m.seq)
    first = 1 if whole or not ordered else ordered[0].seq
    shown = sorted(seq for seq in skipped if seq >= first)
    entries: list[HistoryEntry] = []
    waiting = 0  # index in ``shown`` of the next MISSING entry to place
    for message in ordered:
        while waiting < len(shown) and shown[waiting] < message.seq:
            entries.append(
                HistoryEntry(
                    EntryKind.MISSING,
                    shown[waiting],
                    message.sent_at_ms,
                    message.lamport,
                )
            )
            waiting += 1
        entries.append(
            HistoryEntry(
                EntryKind.RECEIVED,
                message.seq,
                message.sent_at_ms,
                message.lamport,
                message.body,
                message_id=message.message_id,
            )
        )
    return entries, shown[waiting:]


def _log_tick(report: TickReport) -> None:
    """A summary of one tick, only when it did something."""
    collected = 0 if report.collected is None else len(report.collected.results)
    delivery = report.delivery
    delivered = delivery.count(DeliveryOutcome.DELIVERED_DIRECT) + delivery.count(
        DeliveryOutcome.ACCEPTED_BY_MAILBOX
    )
    retried = delivery.count(DeliveryOutcome.RETRY_SCHEDULED)
    stored = len(report.stored)
    if collected or stored or report.gaps or delivered or retried:
        log.debug(
            "client.tick",
            collected=collected,
            stored=stored,
            gaps=len(report.gaps),
            delivered=delivered,
            retried=retried,
        )
