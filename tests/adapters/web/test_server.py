"""The web interface's server, over an in-memory device (no network).

Each request goes through a real aiohttp test server, so routing, the JSON
checks and the error answers are exercised exactly as the browser sees them.
"""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import Any

import pytest
from aiohttp.test_utils import TestClient, TestServer

from source.adapters.cli.client_api import ClientApi, ClientUnavailableError
from source.adapters.web.server import STATIC_DIR, create_app
from source.domain.contacts import ContactState
from tests.adapters.system.test_client_acceptance import MemoryHarness
from tests.contracts.client_contract import befriend

PASSWORD = "contraseña larga"
JSON = {"Content-Type": "application/json"}


@pytest.fixture
def device() -> ClientApi:
    return MemoryHarness().device("alice")


def request(
    client: ClientApi, method: str, path: str, **kwargs: Any
) -> tuple[int, dict[str, str], str]:
    """One request to a fresh server over ``client``: status, headers, body."""

    async def go() -> tuple[int, dict[str, str], str]:
        async with TestClient(TestServer(create_app(client))) as http:
            response = await http.request(method, path, allow_redirects=False, **kwargs)
            return response.status, dict(response.headers), await response.text()

    return asyncio.run(go())


def create(client: ClientApi, alias: str, password: str) -> tuple[int, Any]:
    status, _, body = request(
        client,
        "POST",
        "/api/account",
        headers=JSON,
        data=json.dumps({"alias": alias, "password": password}),
    )
    return status, json.loads(body)


# ---- pages ----


def test_a_device_without_an_account_is_sent_to_create_one(device: ClientApi) -> None:
    status, headers, _ = request(device, "GET", "/")
    assert status == 302
    assert headers["Location"] == "/crear-cuenta"


def test_the_account_page_is_served_while_there_is_no_account(
    device: ClientApi,
) -> None:
    status, headers, body = request(device, "GET", "/crear-cuenta")
    assert status == 200
    assert headers["Content-Type"].startswith("text/html")
    assert "Crear cuenta" in body


def test_with_an_account_the_creation_page_sends_back_home(device: ClientApi) -> None:
    device.register("Alice", PASSWORD)
    status, headers, _ = request(device, "GET", "/crear-cuenta")
    assert status == 302
    assert headers["Location"] == "/"
    status, headers, _ = request(device, "GET", "/")
    assert status == 302
    assert headers["Location"] == "/conversaciones"


# ---- creating the account ----


def test_creating_the_account_returns_the_profile_and_opens_the_session(
    device: ClientApi,
) -> None:
    status, body = create(device, "Elena Morales", PASSWORD)
    assert status == 201
    profile = device.profile()
    assert body == {
        "user_id": profile.user_id.value,
        "alias": "Elena Morales",
        "fingerprint": profile.fingerprint,
        "link": profile.link,
    }
    _, _, state = request(device, "GET", "/api/state")
    assert json.loads(state) == {"registered": True, "logged_in": True}


def test_the_state_of_a_new_device(device: ClientApi) -> None:
    _, _, state = request(device, "GET", "/api/state")
    assert json.loads(state) == {"registered": False, "logged_in": False}


def test_a_short_password_is_a_password_error(device: ClientApi) -> None:
    status, body = create(device, "Alice", "corta")
    assert status == 400
    assert body["field"] == "password"
    assert not device.is_registered()


@pytest.mark.parametrize("alias", ["", " Alice", "a" * 65, "tab\there"])
def test_an_invalid_alias_is_an_alias_error(device: ClientApi, alias: str) -> None:
    status, body = create(device, alias, PASSWORD)
    assert status == 400
    assert body["field"] == "alias"
    assert not device.is_registered()


def test_a_second_account_on_the_same_device_is_refused(device: ClientApi) -> None:
    device.register("Alice", PASSWORD)
    status, body = create(device, "Otra", PASSWORD)
    assert status == 409
    assert body["field"] is None


@pytest.mark.parametrize(
    "data", ["no es json", json.dumps(["Alice", PASSWORD]), json.dumps({"alias": 1})]
)
def test_a_malformed_body_is_refused(device: ClientApi, data: str) -> None:
    status, _, body = request(device, "POST", "/api/account", headers=JSON, data=data)
    assert status == 400
    assert json.loads(body)["field"] is None


# ---- protection against other sites ----


def test_a_write_that_is_not_json_is_refused(device: ClientApi) -> None:
    status, _, _ = request(
        device, "POST", "/api/account", data={"alias": "A", "password": PASSWORD}
    )
    assert status == 415
    assert not device.is_registered()


def test_a_write_from_another_site_is_refused(device: ClientApi) -> None:
    status, _, _ = request(
        device,
        "POST",
        "/api/account",
        headers={**JSON, "Origin": "https://otro-sitio.example"},
        data=json.dumps({"alias": "A", "password": PASSWORD}),
    )
    assert status == 403
    assert not device.is_registered()


def test_a_write_from_the_page_itself_is_accepted(device: ClientApi) -> None:
    async def go() -> int:
        async with TestClient(TestServer(create_app(device))) as http:
            origin = str(http.make_url("/")).rstrip("/")
            response = await http.post(
                "/api/account",
                headers={**JSON, "Origin": origin},
                data=json.dumps({"alias": "Alice", "password": PASSWORD}),
            )
            status: int = response.status
            return status

    assert asyncio.run(go()) == 201


# ---- the device does not answer ----


def test_a_device_that_does_not_answer_is_a_503(
    device: ClientApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    def gone() -> bool:
        raise ClientUnavailableError("the device is gone")

    monkeypatch.setattr(device, "is_registered", gone)
    status, _, body = request(device, "GET", "/api/state")
    assert status == 503
    assert json.loads(body)["field"] is None


# ---- logging in ----


def log_in(client: ClientApi, password: str) -> tuple[int, Any]:
    status, _, body = request(
        client,
        "POST",
        "/api/session",
        headers=JSON,
        data=json.dumps({"password": password}),
    )
    return status, json.loads(body)


@pytest.fixture
def logged_out(device: ClientApi) -> ClientApi:
    """A device with an account and no open session."""
    device.register("Alice", PASSWORD)
    device.logout()
    return device


def test_an_account_without_a_session_is_sent_to_log_in(
    logged_out: ClientApi,
) -> None:
    status, headers, _ = request(logged_out, "GET", "/")
    assert status == 302
    assert headers["Location"] == "/iniciar-sesion"


def test_the_login_page_is_served_while_the_session_is_closed(
    logged_out: ClientApi,
) -> None:
    status, _, body = request(logged_out, "GET", "/iniciar-sesion")
    assert status == 200
    assert "Iniciar sesión" in body


def test_without_an_account_the_login_page_sends_home(device: ClientApi) -> None:
    status, headers, _ = request(device, "GET", "/iniciar-sesion")
    assert status == 302
    assert headers["Location"] == "/"


def test_with_the_session_open_the_login_page_sends_home(device: ClientApi) -> None:
    device.register("Alice", PASSWORD)
    status, headers, _ = request(device, "GET", "/iniciar-sesion")
    assert status == 302
    assert headers["Location"] == "/"


def test_the_right_password_opens_the_session(logged_out: ClientApi) -> None:
    status, body = log_in(logged_out, PASSWORD)
    assert status == 200
    assert body["alias"] == "Alice"
    assert body["user_id"] == logged_out.profile().user_id.value
    assert logged_out.logged_in()


def test_a_wrong_password_is_a_password_error(logged_out: ClientApi) -> None:
    status, body = log_in(logged_out, "otra contraseña")
    assert status == 400
    assert body == {"field": "password", "message": "Contraseña incorrecta."}
    assert not logged_out.logged_in()


def test_logging_in_without_an_account_is_a_409(device: ClientApi) -> None:
    status, body = log_in(device, PASSWORD)
    assert status == 409
    assert body["field"] is None


@pytest.mark.parametrize("data", ["{", json.dumps({"password": 123})])
def test_a_login_without_a_password_is_refused(
    logged_out: ClientApi, data: str
) -> None:
    status, _, body = request(
        logged_out, "POST", "/api/session", headers=JSON, data=data
    )
    assert status == 400
    assert json.loads(body)["field"] is None


def test_the_pages_share_their_script(device: ClientApi) -> None:
    status, _, body = request(device, "GET", "/static/letstalk.js")
    assert status == 200
    assert "letstalk-tema" in body  # the saved light/dark choice


# ---- working offline ----

PAGES = sorted(STATIC_DIR.glob("*.html"))


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.name)
def test_no_page_loads_anything_from_the_internet(page: Path) -> None:
    text = page.read_text(encoding="utf-8")
    assert "http://" not in text
    assert "https://" not in text
    assert '<link rel="stylesheet" href="/static/letstalk.css">' in text


def test_the_stylesheet_and_its_fonts_are_in_the_project(device: ClientApi) -> None:
    """Built by ``python -m tools.build_web_assets``: run it if this fails."""
    css = (STATIC_DIR / "letstalk.css").read_text(encoding="utf-8")
    # Nothing is fetched from the internet (the licence comment may name a URL).
    assert not re.search(r"""(url\(\s*["']?|@import\s+["']?)https?:""", css)
    fonts = re.findall(r"/static/fonts/([\w.-]+\.woff2)", css)
    assert fonts
    for font in fonts:
        assert (STATIC_DIR / "fonts" / font).is_file(), font
    status, _, _ = request(device, "GET", "/static/letstalk.css")
    assert status == 200


# ---- conversations ----


class Pair:
    """Alice and Bob, active contacts of each other, on one in-memory network."""

    def __init__(self) -> None:
        self.harness = MemoryHarness()
        self.alice = self.harness.device("alice")
        self.bob = self.harness.device("bob")
        a, b = befriend(self.harness, self.alice, self.bob)
        self.a_id, self.b_id = a.user_id.value, b.user_id.value


@pytest.fixture
def pair() -> Pair:
    return Pair()


def get_json(client: ClientApi, path: str) -> tuple[int, Any]:
    status, _, body = request(client, "GET", path)
    return status, json.loads(body)


def send(client: ClientApi, to: str, text: Any) -> tuple[int, Any]:
    status, _, body = request(
        client,
        "POST",
        f"/api/conversations/{to}/messages",
        headers=JSON,
        data=json.dumps({"body": text}),
    )
    return status, json.loads(body)


def test_the_conversations_page_needs_the_session(device: ClientApi) -> None:
    status, headers, _ = request(device, "GET", "/conversaciones")
    assert (status, headers["Location"]) == (302, "/")
    device.register("Alice", PASSWORD)
    status, _, body = request(device, "GET", "/conversaciones")
    assert status == 200
    assert "conversation-list" in body


def test_the_api_without_a_session_is_a_401(logged_out: ClientApi) -> None:
    status, body = get_json(logged_out, "/api/conversations")
    assert status == 401
    assert body["field"] is None


def test_a_new_account_has_no_conversations(device: ClientApi) -> None:
    device.register("Alice", PASSWORD)
    status, body = get_json(device, "/api/conversations")
    assert status == 200
    assert body == {"conversations": [], "pending_requests": 0, "contacts": 0}


def test_a_contact_appears_with_its_last_line(pair: Pair) -> None:
    pair.alice.send(pair.bob.profile().user_id, "hola, Bob")
    _, body = get_json(pair.alice, "/api/conversations")
    [row] = body["conversations"]
    assert row["user_id"] == pair.b_id
    assert row["alias"] == "Bob"
    assert row["state"] == ContactState.ACTIVE.value
    assert row["fingerprint"]
    assert row["last"]["kind"] == "sent"
    assert row["last"]["body"] == "hola, Bob"
    assert body["contacts"] == 1


def test_the_most_recent_conversation_comes_first(pair: Pair) -> None:
    carol = pair.harness.device("carol")
    c = carol.register("Carol", PASSWORD)
    carol.add_contact(pair.alice.profile().link)
    pair.harness.wait_until(lambda: bool(pair.alice.pending_requests()), "request")
    pair.alice.accept(c.user_id)
    pair.alice.send(pair.bob.profile().user_id, "antes")
    pair.harness.wait_until(lambda: True, "time passes")
    pair.harness.clock.advance(5_000)
    pair.alice.send(c.user_id, "después")
    _, body = get_json(pair.alice, "/api/conversations")
    assert [r["alias"] for r in body["conversations"]] == ["Carol", "Bob"]


def test_pending_requests_are_counted(device: ClientApi) -> None:
    harness = MemoryHarness()
    alice, bob = harness.device("alice"), harness.device("bob")
    alice.register("Alice", PASSWORD)
    b = bob.register("Bob", PASSWORD)
    alice.add_contact(b.link)
    harness.wait_until(lambda: bool(bob.pending_requests()), "Bob gets it")
    _, body = get_json(bob, "/api/conversations")
    assert body["pending_requests"] == 1
    assert body["conversations"] == []


def test_sending_returns_the_line_and_it_arrives(pair: Pair) -> None:
    status, line = send(pair.alice, pair.b_id, "hola,\nBob")
    assert status == 201
    assert line["kind"] == "sent"
    assert line["body"] == "hola,\nBob"
    assert line["status"] in ("queued", "accepted", "delivered")
    pair.harness.wait_until(
        lambda: (
            [e.body for e in pair.bob.history(pair.alice.profile().user_id)]
            == ["hola,\nBob"]
        ),
        "Bob gets it",
    )
    _, body = get_json(pair.bob, f"/api/conversations/{pair.a_id}")
    assert body["contact"]["alias"] == "Alice"
    assert [(e["kind"], e["body"]) for e in body["entries"]] == [
        ("received", "hola,\nBob")
    ]


def test_the_history_limit_is_checked(pair: Pair) -> None:
    for limit in ("0", "nope", "100000"):
        status, body = get_json(
            pair.alice, f"/api/conversations/{pair.b_id}?limit={limit}"
        )
        assert status == 400
        assert body["field"] is None


@pytest.mark.parametrize("user_id", ["no-es-un-id", "a" * 64])
def test_a_conversation_with_a_stranger_is_a_404(pair: Pair, user_id: str) -> None:
    status, _ = get_json(pair.alice, f"/api/conversations/{user_id}")
    assert status == 404
    status, _ = send(pair.alice, user_id, "hola")
    assert status == 404


@pytest.mark.parametrize("text", ["", "   ", 42, "x" * 20_000])
def test_an_empty_or_huge_message_is_a_body_error(pair: Pair, text: Any) -> None:
    status, body = send(pair.alice, pair.b_id, text)
    assert status == 400
    assert body["field"] == "body"


def test_a_contact_removed_meanwhile_cannot_be_written(
    pair: Pair, monkeypatch: pytest.MonkeyPatch
) -> None:
    from source.application.use_cases.send_message import ContactNotActiveError

    def refuse(to: Any, body: str) -> Any:
        raise ContactNotActiveError("not active")

    monkeypatch.setattr(pair.alice, "send", refuse)
    status, _ = send(pair.alice, pair.b_id, "hola")
    assert status == 404


def retry(client: ClientApi, message_id: str) -> tuple[int, Any]:
    status, _, body = request(
        client, "POST", f"/api/messages/{message_id}/retry", headers=JSON, data="{}"
    )
    return status, json.loads(body)


def test_retrying_answers_with_the_line_of_that_same_message(pair: Pair) -> None:
    _, line = send(pair.alice, pair.b_id, "hola")
    _, body = get_json(pair.alice, f"/api/conversations/{pair.b_id}")
    assert body["entries"][-1]["message_id"] == line["message_id"]

    status, again = retry(pair.alice, line["message_id"])

    assert status == 200
    assert (again["kind"], again["body"], again["seq"]) == ("sent", "hola", line["seq"])
    assert again["message_id"] == line["message_id"]


@pytest.mark.parametrize("message_id", ["no-es-un-id", "ab" * 16])
def test_retrying_a_message_that_is_not_there_is_a_404(
    pair: Pair, message_id: str
) -> None:
    status, body = retry(pair.alice, message_id)
    assert status == 404
    assert body["field"] is None


def test_a_message_to_someone_no_longer_a_contact_is_not_retried(
    pair: Pair, monkeypatch: pytest.MonkeyPatch
) -> None:
    from source.application.use_cases.send_message import ContactNotActiveError

    def refuse(message_id: Any) -> Any:
        raise ContactNotActiveError("not active")

    monkeypatch.setattr(pair.alice, "retry", refuse)
    status, body = retry(pair.alice, "ab" * 16)
    assert status == 404
    assert body["message"] == "Ya no es un contacto activo."


def test_changes_report_the_version_and_wait(pair: Pair) -> None:
    status, body = get_json(pair.alice, "/api/changes?after=-1&timeout=0")
    assert status == 200
    now = body["version"]
    _, body = get_json(pair.alice, f"/api/changes?after={now}&timeout=0")
    assert body == {"version": now}  # nothing changed: same number
    pair.alice.send(pair.bob.profile().user_id, "algo cambia")
    _, body = get_json(pair.alice, f"/api/changes?after={now}&timeout=1")
    assert body["version"] > now


def test_a_bad_wait_is_refused(pair: Pair) -> None:
    for query in ("after=x", "after=-2", "timeout=26", "timeout=-1"):
        status, _ = get_json(pair.alice, f"/api/changes?{query}")
        assert status == 400


# ---- adding a contact ----


def add(client: ClientApi, link: Any) -> tuple[int, Any]:
    status, _, body = request(
        client,
        "POST",
        "/api/contacts",
        headers=JSON,
        data=json.dumps({"link": link}),
    )
    return status, json.loads(body)


@pytest.fixture
def strangers() -> tuple[MemoryHarness, ClientApi, ClientApi]:
    """Alice and Bob, registered on one network, not contacts yet."""
    harness = MemoryHarness()
    alice, bob = harness.device("alice"), harness.device("bob")
    alice.register("Alice", PASSWORD)
    bob.register("Bob", PASSWORD)
    return harness, alice, bob


def test_the_add_contact_page_needs_the_session(device: ClientApi) -> None:
    status, headers, _ = request(device, "GET", "/anadir-contacto")
    assert (status, headers["Location"]) == (302, "/")
    device.register("Alice", PASSWORD)
    status, _, body = request(device, "GET", "/anadir-contacto")
    assert status == 200
    assert "Enlace de contacto" in body


def test_adding_a_stranger_sends_a_request(
    strangers: tuple[MemoryHarness, ClientApi, ClientApi],
) -> None:
    _, alice, bob = strangers
    status, body = add(alice, "  " + bob.profile().link + "\n")  # pasted
    assert status == 200
    assert body["outcome"] == "request_sent"
    assert body["contact"]["alias"] == "Bob"
    assert body["contact"]["state"] == ContactState.OUTGOING_REQUEST.value
    assert body["contact"]["fingerprint"] == bob.profile().fingerprint


def test_adding_twice_is_already_requested(
    strangers: tuple[MemoryHarness, ClientApi, ClientApi],
) -> None:
    _, alice, bob = strangers
    add(alice, bob.profile().link)
    status, body = add(alice, bob.profile().link)
    assert (status, body["outcome"]) == (200, "already_requested")


def test_adding_who_asked_us_accepts_them(
    strangers: tuple[MemoryHarness, ClientApi, ClientApi],
) -> None:
    harness, alice, bob = strangers
    bob.add_contact(alice.profile().link)
    harness.wait_until(lambda: bool(alice.pending_requests()), "Alice gets it")
    status, body = add(alice, bob.profile().link)
    assert (status, body["outcome"]) == (200, "accepted")
    assert body["contact"]["state"] == ContactState.ACTIVE.value


def test_adding_an_active_contact_changes_nothing(pair: Pair) -> None:
    status, body = add(pair.alice, pair.bob.profile().link)
    assert (status, body["outcome"]) == (200, "already_contact")


def test_your_own_link_is_a_link_error(device: ClientApi) -> None:
    device.register("Alice", PASSWORD)
    status, body = add(device, device.profile().link)
    assert status == 400
    assert body == {"field": "link", "message": "Ese es tu propio enlace de contacto."}


@pytest.mark.parametrize("link", ["", "   ", 7, "p08:contact:xyz", "hola"])
def test_an_invalid_link_is_a_link_error(device: ClientApi, link: Any) -> None:
    device.register("Alice", PASSWORD)
    status, body = add(device, link)
    assert status == 400
    assert body["field"] == "link"
    assert device.contacts() == []


def test_a_tampered_link_is_refused(
    strangers: tuple[MemoryHarness, ClientApi, ClientApi],
) -> None:
    _, alice, bob = strangers
    link = bob.profile().link
    tampered = link[:-6] + ("A" if link[-6] != "A" else "B") + link[-5:]
    status, body = add(alice, tampered)
    assert status == 400
    assert body["field"] == "link"


# ---- contact requests ----


def act(client: ClientApi, user_id: str, action: str) -> tuple[int, Any]:
    status, _, body = request(
        client, "POST", f"/api/requests/{user_id}/{action}", headers=JSON, data="{}"
    )
    return status, json.loads(body)


@pytest.fixture
def asked(
    strangers: tuple[MemoryHarness, ClientApi, ClientApi],
) -> tuple[MemoryHarness, ClientApi, ClientApi]:
    """Bob has asked Alice to be her contact; she has not answered."""
    harness, alice, bob = strangers
    bob.add_contact(alice.profile().link)
    harness.wait_until(lambda: bool(alice.pending_requests()), "Alice gets it")
    return harness, alice, bob


def test_the_requests_page_needs_the_session(device: ClientApi) -> None:
    status, headers, _ = request(device, "GET", "/solicitudes")
    assert (status, headers["Location"]) == (302, "/")
    device.register("Alice", PASSWORD)
    status, _, body = request(device, "GET", "/solicitudes")
    assert status == 200
    assert "Solicitudes recibidas" in body


def test_requests_received_and_sent_are_listed(
    asked: tuple[MemoryHarness, ClientApi, ClientApi],
) -> None:
    _, alice, bob = asked
    _, mine = get_json(alice, "/api/requests")
    assert [c["alias"] for c in mine["incoming"]] == ["Bob"]
    assert mine["incoming"][0]["state"] == ContactState.INCOMING_REQUEST.value
    assert mine["outgoing"] == []
    _, theirs = get_json(bob, "/api/requests")
    assert theirs["incoming"] == []
    assert [c["alias"] for c in theirs["outgoing"]] == ["Alice"]


def test_accepting_makes_them_a_contact_and_tells_them(
    asked: tuple[MemoryHarness, ClientApi, ClientApi],
) -> None:
    harness, alice, bob = asked
    bob_id = bob.profile().user_id.value
    status, body = act(alice, bob_id, "accept")
    assert status == 200
    assert body["state"] == ContactState.ACTIVE.value
    _, mine = get_json(alice, "/api/requests")
    assert mine["incoming"] == []
    harness.wait_until(lambda: bool(bob.contacts(ContactState.ACTIVE)), "Bob learns it")


def test_rejecting_drops_the_request(
    asked: tuple[MemoryHarness, ClientApi, ClientApi],
) -> None:
    _, alice, bob = asked
    status, body = act(alice, bob.profile().user_id.value, "reject")
    assert (status, body) == (200, {})
    assert alice.pending_requests() == []
    assert alice.contacts() == []


@pytest.mark.parametrize("action", ["accept", "reject"])
def test_answering_a_request_that_is_not_there_is_a_404(
    asked: tuple[MemoryHarness, ClientApi, ClientApi], action: str
) -> None:
    _, alice, bob = asked
    act(alice, bob.profile().user_id.value, "reject")
    status, body = act(alice, bob.profile().user_id.value, action)
    assert status == 404
    assert body["field"] is None
    status, _ = act(alice, "no-es-un-id", action)
    assert status == 404


def test_a_look_alike_request_is_flagged(pair: Pair) -> None:
    impostor = pair.harness.device("impostor")
    impostor.register("Bob", PASSWORD)  # same alias as Alice's real Bob
    impostor.add_contact(pair.alice.profile().link)
    pair.harness.wait_until(
        lambda: bool(pair.alice.pending_requests()), "Alice gets it"
    )
    _, mine = get_json(pair.alice, "/api/requests")
    [request_] = mine["incoming"]
    assert request_["alias"] == "Bob"
    assert request_["look_alikes"] == ["Bob"]


# ---- profile and logging out ----


def log_out(client: ClientApi) -> tuple[int, Any]:
    status, _, body = request(client, "POST", "/api/logout", headers=JSON, data="{}")
    return status, json.loads(body)


def test_the_profile_page_needs_the_session(device: ClientApi) -> None:
    status, headers, _ = request(device, "GET", "/perfil")
    assert (status, headers["Location"]) == (302, "/")
    device.register("Alice", PASSWORD)
    status, _, body = request(device, "GET", "/perfil")
    assert status == 200
    assert "Enlace de contacto" in body


def test_the_profile_is_the_account(device: ClientApi) -> None:
    profile = device.register("Alice", PASSWORD)
    status, body = get_json(device, "/api/profile")
    assert status == 200
    assert body == {
        "user_id": profile.user_id.value,
        "alias": "Alice",
        "fingerprint": profile.fingerprint,
        "link": profile.link,
    }


def test_the_profile_needs_the_session(logged_out: ClientApi) -> None:
    status, _ = get_json(logged_out, "/api/profile")
    assert status == 401


def test_logging_out_closes_the_session_and_sends_to_log_in(
    device: ClientApi,
) -> None:
    device.register("Alice", PASSWORD)
    assert log_out(device) == (200, {})
    assert not device.logged_in()
    status, headers, _ = request(device, "GET", "/")
    assert (status, headers["Location"]) == (302, "/iniciar-sesion")
    assert log_out(device) == (200, {})  # again: nothing to do


# ---- every contact ----


def remove(client: ClientApi, user_id: str) -> tuple[int, Any]:
    status, _, body = request(
        client, "POST", f"/api/contacts/{user_id}/remove", headers=JSON, data="{}"
    )
    return status, json.loads(body)


def test_the_contacts_page_needs_the_session(device: ClientApi) -> None:
    status, headers, _ = request(device, "GET", "/contactos")
    assert (status, headers["Location"]) == (302, "/")
    device.register("Alice", PASSWORD)
    status, _, body = request(device, "GET", "/contactos")
    assert status == 200
    assert "Filtrar por estado" in body


def test_every_contact_is_listed_and_can_be_filtered(
    asked: tuple[MemoryHarness, ClientApi, ClientApi],
) -> None:
    harness, alice, _ = asked  # Bob asked Alice
    carol = harness.device("carol")
    carol.register("Carol", PASSWORD)
    alice.add_contact(carol.profile().link)  # Alice asked Carol
    _, every = get_json(alice, "/api/contacts")
    assert [(c["alias"], c["state"]) for c in every["contacts"]] == [
        ("Bob", "incoming_request"),
        ("Carol", "outgoing_request"),
    ]
    _, sent = get_json(alice, "/api/contacts?state=outgoing_request")
    assert [c["alias"] for c in sent["contacts"]] == ["Carol"]
    _, active = get_json(alice, "/api/contacts?state=active")
    assert active["contacts"] == []


def test_an_unknown_state_is_refused(device: ClientApi) -> None:
    device.register("Alice", PASSWORD)
    status, body = get_json(device, "/api/contacts?state=amigos")
    assert status == 400
    assert body["field"] is None


def test_removing_an_active_contact_keeps_the_messages(pair: Pair) -> None:
    bob_id = pair.bob.profile().user_id
    pair.alice.send(bob_id, "antes de eliminarlo")
    status, body = remove(pair.alice, pair.b_id)
    assert (status, body) == (200, {"existed": True})
    assert pair.alice.contacts() == []
    assert [e.body for e in pair.alice.history(bob_id)] == ["antes de eliminarlo"]
    assert remove(pair.alice, pair.b_id) == (200, {"existed": False})


def test_removing_cancels_a_request_we_sent(
    strangers: tuple[MemoryHarness, ClientApi, ClientApi],
) -> None:
    _, alice, bob = strangers
    alice.add_contact(bob.profile().link)
    status, body = remove(alice, bob.profile().user_id.value)
    assert (status, body) == (200, {"existed": True})
    assert alice.contacts() == []


def test_removing_with_a_bad_id_is_a_404(device: ClientApi) -> None:
    device.register("Alice", PASSWORD)
    status, _ = remove(device, "no-es-un-id")
    assert status == 404


# ---- one contact ----


def test_the_contact_page_needs_the_session(device: ClientApi) -> None:
    some_id = "a" * 64
    status, headers, _ = request(device, "GET", f"/contactos/{some_id}")
    assert (status, headers["Location"]) == (302, "/")
    device.register("Alice", PASSWORD)
    status, _, body = request(device, "GET", f"/contactos/{some_id}")
    assert status == 200
    assert "Huella para comparar en persona" in body


def test_one_contact_is_returned_in_any_state(
    asked: tuple[MemoryHarness, ClientApi, ClientApi],
) -> None:
    _, alice, bob = asked
    status, body = get_json(alice, f"/api/contacts/{bob.profile().user_id.value}")
    assert status == 200
    assert body["alias"] == "Bob"
    assert body["state"] == ContactState.INCOMING_REQUEST.value
    assert body["fingerprint"] == bob.profile().fingerprint


@pytest.mark.parametrize("user_id", ["a" * 64, "no-es-un-id"])
def test_someone_who_is_not_a_contact_is_a_404(pair: Pair, user_id: str) -> None:
    status, body = get_json(pair.alice, f"/api/contacts/{user_id}")
    assert status == 404
    assert body["field"] is None


def test_a_hidden_icon_stays_hidden() -> None:
    """``.hidden`` must come after the icons' rule, or it loses to it.

    Otherwise the loading spinner of the forms shows before anything is sent.
    """
    css = (STATIC_DIR / "letstalk.css").read_text(encoding="utf-8")
    icons = css.find(".material-symbols-outlined{")
    hidden = css.find(".hidden{display:none}")
    assert 0 <= icons < hidden
