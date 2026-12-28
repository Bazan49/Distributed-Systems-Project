"""The screens of the CLI, with a scripted user and real clients.

Alice uses the interface; the other users act through their clients
directly, at the moment the script says (a function in the script).
"""

from __future__ import annotations

import logging
from datetime import timezone
from typing import Any

import pytest

from source.adapters.cli.app import Cli
from source.adapters.cli.client_api import ClientApi, ClientUnavailableError
from source.adapters.cli.render import short_id
from source.adapters.cli.style import greeting, link
from source.adapters.system.client_host import ClientHost
from source.application.ports.errors import StoreError
from source.domain.contacts import ContactState
from tests.adapters.cli.support import (
    NODES,
    PASSWORD,
    Arrives,
    NothingNew,
    ScriptedConsole,
    World,
    befriend,
)
from tests.support.logs import has_event


@pytest.fixture
def world() -> World:
    return World()


def run(client: ClientApi, *answers: Any) -> ScriptedConsole:
    console = ScriptedConsole(*answers)
    Cli(client, console, device="alice", tz=timezone.utc).run()
    assert console.unused == 0, "the script has more answers than questions"
    return console


def test_a_client_host_is_a_client_api(world: World) -> None:
    host: ClientApi = world.device()  # mypy checks the types
    assert isinstance(host, ClientApi)


# ---------------- account ----------------
def test_creating_an_account_shows_the_profile_and_the_link(world: World) -> None:
    alice = world.device()
    out = run(alice, "Alice", PASSWORD, PASSWORD, "0")
    assert "Account created. Hi, Alice!" in out.output
    assert alice.profile().link in out.lines
    assert alice.is_registered() and alice.logged_in()
    assert out.lines[-1] == "Goodbye."


@pytest.mark.parametrize(
    ("alias", "password", "message"),
    [
        ("Alice", "corta", "between 8 and 1024 characters"),
        ("A" * 65, PASSWORD, "The alias is not valid"),
    ],
)
def test_an_invalid_account_is_explained_and_asked_again(
    world: World, alias: str, password: str, message: str
) -> None:
    alice = world.device()
    out = run(alice, alias, password, password, "")  # "" = exit
    assert message in out.output
    assert not alice.is_registered()


def test_the_password_is_hidden_and_typed_twice(world: World) -> None:
    alice = world.device()
    out = run(
        alice, "Alice", PASSWORD, "otra contraseña", "Alice", PASSWORD, PASSWORD, "0"
    )
    assert "The passwords do not match." in out.output
    assert PASSWORD not in out.output
    assert out.secrets == ["  Password: ", "  Repeat the password: "] * 2
    assert alice.is_registered()


def test_logging_in_after_a_wrong_password(world: World) -> None:
    alice = world.user("Alice")
    alice.logout()
    out = run(alice, "mala contraseña", PASSWORD, "0")
    assert "Wrong password." in out.output
    assert "Welcome back, Alice." in out.output
    assert alice.logged_in()


def test_logging_out_goes_back_to_the_log_in(world: World) -> None:
    alice = world.user("Alice")
    out = run(alice, "6", "")  # log out, then exit at the log-in
    assert "Logged out" in out.output
    assert not alice.logged_in()


def test_an_unknown_option_is_said_and_the_menu_comes_back(world: World) -> None:
    out = run(world.user("Alice"), "9", "0")
    assert "Invalid option." in out.output
    assert out.prompts.count("  Choose an option: ") == 2


def test_ctrl_d_exits_cleanly(world: World) -> None:
    out = run(world.user("Alice"))  # no answers: the first question ends the input
    assert out.lines[-1] == "Goodbye."
    assert out.raw[-1] == greeting("Goodbye.")


# ---------------- contacts ----------------
def test_adding_a_contact_then_chatting_both_ways(world: World) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")

    def bob_accepts() -> str:
        bob.accept(alice.profile().user_id)
        return "1"  # conversations

    def bob_answers() -> str:
        bob.send(alice.profile().user_id, "hola, Alice")
        return ""  # refresh

    out = run(
        alice,
        "2",
        bob.profile().link,
        bob_accepts,
        "1",  # Bob
        "hola, Bob",
        bob_answers,
        None,  # Esc
        "0",
    )
    assert "Request sent to Bob" in out.output
    assert "Esc to go back" in out.output
    assert any(line.endswith("You  hola, Bob  ✓✓") for line in out.lines)  # direct
    assert any(line.endswith("Bob  hola, Alice") for line in out.lines)
    bob_history = bob.history(alice.profile().user_id)
    assert [e.body for e in bob_history] == ["hola, Bob", "hola, Alice"]


def test_a_message_to_an_offline_contact_waits_in_the_mailboxes(world: World) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    bob.logout()
    out = run(alice, "1", "1", "¿estás?", None, "0")
    assert any(line.endswith("You  ¿estás?  ✓") for line in out.lines)


def test_an_invalid_link_or_my_own_link_is_explained(world: World) -> None:
    alice = world.user("Alice")
    out = run(alice, "2", "esto no es un enlace", "2", alice.profile().link, "0")
    assert "The link is not valid" in out.output
    assert "That is your own link." in out.output


def test_accepting_and_rejecting_pending_requests(world: World) -> None:
    alice, bob, carol = world.user("Alice"), world.user("Bob"), world.user("Carol")
    bob.add_contact(alice.profile().link)
    world.clock.advance(1_000)
    carol.add_contact(alice.profile().link)

    out = run(alice, "3", "a", "r", "0")  # oldest first: Bob, then Carol

    assert "Contact requests  2 pending" in out.output
    assert "You and Bob are now contacts." in out.output
    assert "Request rejected." in out.output
    [active] = alice.contacts(ContactState.ACTIVE)
    assert active.contact.alias.value == "Bob"
    assert alice.pending_requests() == []


def test_a_request_can_wait_for_later(world: World) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    bob.add_contact(alice.profile().link)
    run(alice, "3", "", "0")
    assert len(alice.pending_requests()) == 1


def test_a_look_alike_is_warned_about(world: World) -> None:
    alice = world.user("Alice")
    first, impostor = world.user("Bob"), world.user("Bob")  # same alias, other keys
    befriend(alice, first)
    impostor.add_contact(alice.profile().link)
    out = run(alice, "3", "", "0")
    assert "You already have a contact called “Bob”" in out.output


def test_contacts_with_the_same_alias_are_told_apart_by_their_id(
    world: World,
) -> None:
    alice = world.user("Alice")
    first, second = world.user("Bob"), world.user("Bob")
    befriend(alice, first)
    world.clock.advance(1_000)
    befriend(alice, second)
    out = run(alice, "1", "1", None, "4", "", "0")  # a chat, then my contacts
    for bob in (first, second):
        named = f"Bob ({short_id(bob.profile().user_id)})"
        assert sum(named in line for line in out.lines) == 2  # list and contacts
    assert any(line.startswith("  Conversation · ") for line in out.lines)
    assert "You already have" not in out.output  # warned when added, not here


def test_removing_a_contact_asks_first(world: World) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    run(alice, "4", "1", "n", "0")  # changed my mind
    assert len(alice.contacts()) == 1
    out = run(alice, "4", "1", "y", "0")
    assert "Bob was removed from your contacts." in out.output
    assert "   1  Bob" in out.lines  # an active contact: no state, no fingerprint
    assert alice.contacts() == []


def test_without_contacts_the_screens_say_so(world: World) -> None:
    out = run(world.user("Alice"), "1", "3", "4", "0")
    assert "You have no active contacts yet" in out.output
    assert "You have no pending requests." in out.output
    assert "You have no contacts yet." in out.output


def test_choosing_a_number_that_does_not_exist(world: World) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    out = run(alice, "1", "7", "0")
    assert "Invalid number." in out.output


def test_the_profile_shows_the_link_to_share(world: World) -> None:
    alice = world.user("Alice")
    out = run(alice, "5", "0")
    profile = alice.profile()
    assert profile.link in out.lines  # alone on its line, to copy it
    assert link(profile.link) in out.raw  # shown like a link
    assert f"  Alias        {profile.alias.value}" in out.lines
    assert not any(
        line.lstrip().startswith(("Id ", "Fingerprint")) for line in out.lines
    )


def test_a_message_too_long_is_explained(world: World) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    out = run(alice, "1", "1", "x" * 20_000, None, "0")
    assert "The message is empty or too long." in out.output


# ---------------- failures ----------------
class Broken:
    """A client whose ``method`` raises ``error``; everything else is ``host``'s."""

    def __init__(self, host: ClientHost, method: str, error: Exception) -> None:
        self._host, self._method, self._error = host, method, error

    def __getattr__(self, name: str) -> Any:
        if name == self._method:

            def fail(*_args: object) -> Any:
                raise self._error

            return fail
        return getattr(self._host, name)


def test_a_store_failure_is_explained_and_logged(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="p08")
    client = Broken(world.user("Alice"), "pending_requests", StoreError("disk"))
    out = run(client, "3", "0")
    assert "Could not read or save data on this device." in out.output
    assert has_event(caplog, "cli.store_failed", screen="requests")


def test_an_unexpected_error_is_not_hidden(world: World) -> None:
    client = Broken(world.user("Alice"), "profile", RuntimeError("bug"))
    with pytest.raises(RuntimeError, match="bug"):
        Cli(client, ScriptedConsole("0")).run()


def test_a_client_that_stops_answering_closes_the_interface(world: World) -> None:
    client = Broken(world.user("Alice"), "tick", ClientUnavailableError("gone"))
    out = run(client)
    assert "stopped responding" in out.output
    assert out.lines[-1] == "Goodbye."


# ---------------- automatic updates (no polling) ----------------
def test_a_message_that_arrives_redraws_the_conversation_by_itself(
    world: World,
) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    alice_id = alice.profile().user_id
    out = run(
        alice,
        "1",
        "1",
        Arrives(lambda: bob.send(alice_id, "¿me lees?")),
        None,
        "0",
    )
    assert out.redraws == 1
    assert any(line.endswith("Bob  ¿me lees?") for line in out.lines)


def test_nothing_is_redrawn_while_nothing_arrives(world: World) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    out = run(
        alice,
        "1",
        "1",
        NothingNew(lambda: (alice.tick(), bob.tick(), alice.tick())),  # idle work
        None,
        "0",
    )
    assert out.redraws == 0


def test_a_message_of_another_conversation_does_not_redraw_this_one(
    world: World,
) -> None:
    alice, bob, carol = world.user("Alice"), world.user("Bob"), world.user("Carol")
    befriend(alice, bob)
    world.clock.advance(1_000)
    befriend(alice, carol)
    alice_id = alice.profile().user_id
    out = run(
        alice,
        "1",
        "1",  # Bob (the oldest contact)
        NothingNew(lambda: carol.send(alice_id, "soy Carol")),
        None,
        "0",
    )
    assert out.redraws == 0
    assert "soy Carol" not in out.output


def test_my_message_is_redrawn_when_its_state_changes(world: World) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    bob.logout()
    for node in NODES:
        world.gateway.set_down(node)

    def the_nodes_come_back() -> None:
        for node in NODES:
            world.gateway.set_up(node)
        world.clock.advance(60_000)  # past the retry backoff
        alice.tick()  # the retry: now the mailboxes accept it

    out = run(
        alice,
        "1",
        "1",
        "¿estás?",  # no node and Bob offline: it stays queued
        Arrives(the_nodes_come_back),
        None,
        "0",
    )
    assert any(line.endswith("You  ¿estás?  ◷") for line in out.lines)  # queued
    assert out.redraws == 1
    assert any(line.endswith("You  ¿estás?  ✓") for line in out.lines)  # accepted


def test_messages_that_could_not_be_delivered_are_sent_again_on_request(
    world: World,
) -> None:
    """What it does: Alice writes to Bob while no node answers and Bob is
    offline, until the message can no longer be delivered. The nodes come
    back, Bob logs in, and Alice types /retry in the conversation.

    What it checks: the conversation shows the failure and how to retry; the
    retry sends that message, which reaches Bob once and shows as delivered.
    """
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    alice_id, bob_id = alice.profile().user_id, bob.profile().user_id
    bob.logout()
    for node in NODES:
        world.gateway.set_down(node)
    alice.send(bob_id, "¿estás?")
    for _ in range(60):  # an hour: every attempt fails
        world.clock.advance(60_000)
        alice.tick()
    for node in NODES:
        world.gateway.set_up(node)
    world.clock.advance(60_000)
    alice.tick()  # the membership sees the nodes again
    bob.login(PASSWORD)

    out = run(alice, "1", "1", "/retry", None, "0")

    hint = "  ✗ Some messages could not be sent. Type /retry to send them again."
    failed = [i for i, line in enumerate(out.lines) if line.endswith("You  ¿estás?  ✗")]
    retrying = out.lines.index("  ↻ Sending 1 message again…")
    assert len(failed) == 1 and failed[0] < retrying
    assert out.lines.count(hint) == 1
    assert any(line.endswith("You  ¿estás?  ✓✓") for line in out.lines[retrying:])
    assert [e.body for e in bob.history(alice_id)] == ["¿estás?"]


def test_retrying_when_nothing_failed_says_so_and_sends_nothing(world: World) -> None:
    alice, bob = world.user("Alice"), world.user("Bob")
    befriend(alice, bob)
    alice.send(bob.profile().user_id, "hola")
    out = run(alice, "1", "1", "/retry", None, "0")
    assert "There are no messages to send again in this conversation." in out.output
    assert "/retry to send them again" not in out.output
    assert [e.body for e in bob.history(alice.profile().user_id)] == ["hola"]


def test_the_requests_count_is_read_again_on_entering_the_menu(
    world: World,
) -> None:
    alice, carol = world.user("Alice"), world.user("Carol")

    def carol_asks() -> str:
        carol.add_contact(alice.profile().link)
        return "5"  # any screen; coming back to the menu reads it again

    out = run(alice, carol_asks, "0")
    assert out.lines.count("   3  Contact requests") == 1
    assert out.lines.count("   3  Contact requests  1 pending") == 1
