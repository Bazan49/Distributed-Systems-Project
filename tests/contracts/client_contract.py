"""Acceptance tests of the client's external contract.

What a user can do, and what they must observe, whatever runs underneath:
create an identity, log in, add a contact, send, receive, read the history.
The tests only use ``ClientApi``, the operations of the interface, so the
same suite runs against every deployment: in memory, on Ray (Phase 1), and
on the native implementation of Phase 2.

Each implementation provides a ``ClientHarness`` through a ``harness``
fixture: it hands out new devices and lets time pass until something is
true (by advancing a fake clock, or by waiting for real).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Protocol

import pytest

from source.adapters.cli.client_api import ClientApi
from source.application.use_cases.client_app import EntryKind, HistoryEntry, Profile
from source.application.use_cases.contacts import AddOutcome
from source.application.use_cases.identity import (
    AlreadyRegisteredError,
    WeakPasswordError,
    WrongPasswordError,
)
from source.application.use_cases.send_message import UnknownContactError
from source.domain.contacts import ContactState
from source.domain.outgoing_status import OutgoingStatus

PASSWORD = "contraseña larga"


class ClientHarness(Protocol):
    def device(self, name: str) -> ClientApi:
        """A new device, without an account, joined to the deployment."""
        ...

    def wait_until(self, condition: Callable[[], bool], what: str) -> None:
        """Let time pass, with every device working, until ``condition`` holds.

        Raises:
            AssertionError: it did not hold in a reasonable time.
        """
        ...


def received(history: list[HistoryEntry]) -> list[str]:
    return [e.body for e in history if e.kind is EntryKind.RECEIVED]


def bodies(history: list[HistoryEntry]) -> list[str]:
    return [e.body for e in history]


def befriend(
    harness: ClientHarness, alice: ClientApi, bob: ClientApi
) -> tuple[Profile, Profile]:
    """Register both and make them active contacts of each other."""
    a = alice.register("Alice", PASSWORD)
    b = bob.register("Bob", PASSWORD)
    alice.add_contact(b.link)
    harness.wait_until(lambda: bool(bob.pending_requests()), "Bob gets the request")
    bob.accept(a.user_id)
    harness.wait_until(
        lambda: bool(alice.contacts(ContactState.ACTIVE)),
        "Alice learns that Bob accepted",
    )
    return a, b


class ClientContract:
    """Subclass it and override the ``harness`` fixture."""

    # ---- identity ----
    def test_a_new_device_creates_its_identity(self, harness: ClientHarness) -> None:
        device = harness.device("alice")
        assert not device.is_registered() and not device.logged_in()

        profile = device.register("Alice", PASSWORD)

        assert device.is_registered() and device.logged_in()
        assert profile.alias.value == "Alice"
        assert profile.link.startswith("p08:contact:")
        assert profile.fingerprint
        assert device.profile() == profile

    def test_logging_in_needs_the_right_password(self, harness: ClientHarness) -> None:
        device = harness.device("alice")
        profile = device.register("Alice", PASSWORD)
        device.logout()
        assert not device.logged_in()

        with pytest.raises(WrongPasswordError):
            device.login(PASSWORD + "!")
        assert not device.logged_in()
        assert device.login(PASSWORD) == profile

    def test_a_weak_password_is_refused(self, harness: ClientHarness) -> None:
        device = harness.device("alice")
        with pytest.raises(WeakPasswordError):
            device.register("Alice", "corta")
        assert not device.is_registered()

    def test_a_device_holds_one_identity(self, harness: ClientHarness) -> None:
        device = harness.device("alice")
        device.register("Alice", PASSWORD)
        with pytest.raises(AlreadyRegisteredError):
            device.register("Otra", PASSWORD)

    # ---- contacts ----
    def test_a_contact_needs_to_accept_the_request(
        self, harness: ClientHarness
    ) -> None:
        alice, bob = harness.device("alice"), harness.device("bob")
        a = alice.register("Alice", PASSWORD)
        b = bob.register("Bob", PASSWORD)

        result = alice.add_contact(b.link)
        assert result.outcome is AddOutcome.REQUEST_SENT
        assert [v.contact.state for v in alice.contacts()] == [
            ContactState.OUTGOING_REQUEST
        ]
        harness.wait_until(lambda: bool(bob.pending_requests()), "Bob gets it")
        assert [v.contact.user_id for v in bob.pending_requests()] == [a.user_id]

        bob.accept(a.user_id)
        harness.wait_until(
            lambda: bool(alice.contacts(ContactState.ACTIVE)), "Alice sees it"
        )
        assert [v.contact.user_id for v in alice.contacts(ContactState.ACTIVE)] == [
            b.user_id
        ]

    def test_only_contacts_can_be_written_to(self, harness: ClientHarness) -> None:
        alice, carol = harness.device("alice"), harness.device("carol")
        alice.register("Alice", PASSWORD)
        stranger = carol.register("Carol", PASSWORD)
        with pytest.raises(UnknownContactError):
            alice.send(stranger.user_id, "hola")

    # ---- conversations ----
    def test_a_message_arrives_and_is_delivered(self, harness: ClientHarness) -> None:
        alice, bob = harness.device("alice"), harness.device("bob")
        a, b = befriend(harness, alice, bob)

        alice.send(b.user_id, "hola, Bob")

        harness.wait_until(
            lambda: received(bob.history(a.user_id)) == ["hola, Bob"], "Bob gets it"
        )
        harness.wait_until(
            lambda: (
                [e.status for e in alice.history(b.user_id)]
                == [OutgoingStatus.DELIVERED]
            ),
            "Alice sees it delivered",
        )

    def test_an_offline_receiver_gets_everything_in_order_when_back(
        self, harness: ClientHarness
    ) -> None:
        alice, bob = harness.device("alice"), harness.device("bob")
        a, b = befriend(harness, alice, bob)
        bob.logout()

        for text in ("uno", "dos", "tres"):
            alice.send(b.user_id, text)
        bob.login(PASSWORD)

        harness.wait_until(
            lambda: received(bob.history(a.user_id)) == ["uno", "dos", "tres"],
            "Bob gets the three messages, in order",
        )
        harness.wait_until(
            lambda: all(
                e.status is OutgoingStatus.DELIVERED for e in alice.history(b.user_id)
            ),
            "Alice sees them delivered",
        )

    def test_both_sides_see_the_same_conversation(self, harness: ClientHarness) -> None:
        alice, bob = harness.device("alice"), harness.device("bob")
        a, b = befriend(harness, alice, bob)

        alice.send(b.user_id, "¿vienes?")
        harness.wait_until(lambda: bool(received(bob.history(a.user_id))), "Bob")
        bob.send(a.user_id, "sí")
        harness.wait_until(lambda: bool(received(alice.history(b.user_id))), "Alice")
        alice.send(b.user_id, "genial")
        harness.wait_until(lambda: len(bob.history(a.user_id)) == 3, "Bob again")

        assert bodies(alice.history(b.user_id)) == ["¿vienes?", "sí", "genial"]
        assert bodies(bob.history(a.user_id)) == ["¿vienes?", "sí", "genial"]
