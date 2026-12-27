"""The web interface of one device: a small local HTTP server over ``ClientApi``.

It does in a browser what ``source/adapters/cli`` does in a terminal, and like
it, it only calls the operations of ``ClientApi`` (the contract). So it works
the same over a device in this process and over one reached through its
control port.

* It is meant to listen on 127.0.0.1 only: it is the user's own device, not a
  service for others (``source/composition/web.py`` binds it there).
* The pages are static files in ``static/``. They talk to this server in JSON.
* A ``ClientApi`` call blocks (it is a remote call to the device's control
  port), so each one runs in a worker thread and never stalls the event loop.
* Every request that changes something (``POST`` under ``/api/``) must be JSON
  and, when the browser says where it comes from (``Origin``), come from this
  same server. A page from another site cannot send JSON here without the
  browser asking this server first, and this server never says yes: so no
  other site can create an account behind the user's back.

Routes. Every page sends the user where the device's state allows, so going
to a page out of order (or using the back button) cannot break anything:

* ``GET /``               no account: account creation; account but no
                          session: log in; session open: the conversations.
* ``GET /crear-cuenta``   account creation (only while there is no account).
* ``GET /iniciar-sesion`` log in (only with an account and no open session).
* ``GET /conversaciones`` the main screen (only with the session open).
* ``GET /anadir-contacto`` add a contact by link (only with the session open).
* ``GET /solicitudes``    contact requests (only with the session open).
* ``GET /perfil``         the user's profile (only with the session open).
* ``GET /contactos``      every contact, in any state (only with the session
                          open).
* ``GET /contactos/{user_id}`` one contact and its fingerprint, to compare it
                          in person (only with the session open).
* ``GET /static/...``     what the pages share (``letstalk.js``).
* ``GET /api/state``      ``{"registered": bool, "logged_in": bool}``.
* ``POST /api/account``   ``{"alias", "password"}``: creates the identity and
  opens the session. ``201`` with the profile.
* ``POST /api/session``   ``{"password"}``: unlocks the identity and opens the
  session. ``200`` with the profile.

With the session open:

* ``GET /api/profile``  alias, identifier, fingerprint and contact link.
* ``POST /api/logout``  closes the session (the device goes offline). Doing it
  again does nothing.
* ``GET /api/conversations`` the active contacts, each with its last line,
  most recent first, plus how many requests wait for an answer and how many
  contacts there are in total.
* ``GET /api/conversations/{user_id}?limit=50`` one contact and the lines of
  its conversation, in order.
* ``POST /api/conversations/{user_id}/messages`` ``{"body"}``: sends a text;
  ``201`` with its line (and its delivery status).
* ``POST /api/messages/{message_id}/retry`` sends again a text that could not
  be delivered (the same message, so it fills its place on the other side);
  ``200`` with its line. A text that did not expire comes back as it is;
  ``404`` if no text of ours has that id, or its contact is no longer active.
* ``GET /api/contacts?state=active`` every contact (or those in one state:
  ``active``, ``incoming_request``, ``outgoing_request``), by alias.
* ``GET /api/contacts/{user_id}`` one contact, in any state; ``404`` if it
  is not a contact.
* ``POST /api/contacts/{user_id}/remove`` deletes a contact in any state
  (ends it, cancels a request we sent, or drops one we got). Nothing is sent
  to them and their messages stay in the history. ``200`` with
  ``{"existed": bool}``.
* ``POST /api/contacts`` ``{"link"}``: adds the owner of a contact link.
  ``200`` with ``{"outcome": "request_sent" | "already_requested" |
  "accepted" | "already_contact", "contact": {...}}``; ``400`` with field
  ``link`` if it is not a valid link, or it is the user's own.
* ``GET /api/requests`` ``{"incoming": [...], "outgoing": [...]}``: the
  requests received (oldest first) and the ones sent that wait for an answer.
* ``POST /api/requests/{user_id}/accept`` the requester becomes an active
  contact (and is told); ``200`` with the contact.
* ``POST /api/requests/{user_id}/reject`` the request is dropped, without
  telling them (they may ask again); ``200``.
* ``GET /api/changes?after=N&timeout=S`` waits up to ``S`` seconds (at most
  25) until something may have changed after change number ``N``; answers
  ``{"version": M}``. ``after=-1&timeout=0`` gives the current number. The
  page waits here in a loop, so it updates by itself.

An error is ``{"field": "alias" | "password" | "body" | "link" | null, "message":
"..."}`` with ``400`` (bad data or wrong password), ``401`` (no open session),
``404`` (not an active contact, or no such message), ``409`` (the device's state does not allow
it: an account that already exists, or none to log in to), ``415`` (not
JSON), ``403`` (another origin) or ``503`` (the device does not answer).
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from aiohttp import web

from source.adapters.cli.client_api import ClientApi, ClientUnavailableError
from source.application.observability import get_logger
from source.application.ports.errors import WrongPasswordError
from source.application.use_cases.client_app import (
    HistoryEntry,
    NotLoggedInError,
    Profile,
)
from source.application.use_cases.contacts import (
    AddResult,
    ContactView,
    InvalidLinkError,
    NoPendingRequestError,
)
from source.application.use_cases.identity import (
    MAX_PASSWORD_LENGTH,
    MIN_PASSWORD_LENGTH,
    AlreadyRegisteredError,
    NotRegisteredError,
    WeakPasswordError,
)
from source.application.use_cases.send_message import (
    ContactNotActiveError,
    UnknownContactError,
    UnknownMessageError,
)
from source.domain.contacts import ContactState
from source.domain.envelope import MAX_BODY_BYTES
from source.domain.identifiers import MAX_ALIAS_LENGTH, MessageId, UserId
from source.domain.messages import OutgoingMessage

log = get_logger(__name__)

STATIC_DIR = Path(__file__).parent / "static"
CLIENT = web.AppKey("client", ClientApi)
MAX_WAIT_S = 25.0  # longest wait of /api/changes: below common proxy limits
DEFAULT_HISTORY = 50
MAX_HISTORY = 500

Handler = Callable[[web.Request], Awaitable[web.StreamResponse]]


def create_app(client: ClientApi) -> web.Application:
    """The web application of one device, over its ``client``."""
    app = web.Application(middlewares=[_same_origin_json])
    app[CLIENT] = client
    app.router.add_get("/", _index)
    app.router.add_get("/crear-cuenta", _register_page)
    app.router.add_get("/iniciar-sesion", _login_page)
    app.router.add_get("/conversaciones", _conversations_page)
    app.router.add_get("/anadir-contacto", _add_contact_page)
    app.router.add_get("/solicitudes", _requests_page)
    app.router.add_get("/perfil", _profile_page)
    app.router.add_get("/contactos", _contacts_page)
    app.router.add_get("/contactos/{user_id}", _contact_page)
    app.router.add_static("/static", STATIC_DIR, append_version=True)
    app.router.add_get("/api/state", _state)
    app.router.add_post("/api/account", _create_account)
    app.router.add_post("/api/session", _log_in)
    app.router.add_get("/api/conversations", _conversations)
    app.router.add_get("/api/conversations/{user_id}", _conversation)
    app.router.add_post("/api/conversations/{user_id}/messages", _send)
    app.router.add_post("/api/messages/{message_id}/retry", _retry)
    app.router.add_get("/api/contacts", _list_contacts)
    app.router.add_post("/api/contacts", _add_contact)
    app.router.add_get("/api/contacts/{user_id}", _get_contact)
    app.router.add_post("/api/contacts/{user_id}/remove", _remove_contact)
    app.router.add_get("/api/profile", _get_profile)
    app.router.add_post("/api/logout", _log_out)
    app.router.add_get("/api/requests", _requests)
    app.router.add_post("/api/requests/{user_id}/accept", _accept)
    app.router.add_post("/api/requests/{user_id}/reject", _reject)
    app.router.add_get("/api/changes", _changes)
    return app


# ---- pages ----


async def _index(request: web.Request) -> web.StreamResponse:
    if not await _run(request, "is_registered"):
        raise web.HTTPFound("/crear-cuenta")
    if not await _run(request, "logged_in"):
        raise web.HTTPFound("/iniciar-sesion")
    raise web.HTTPFound("/conversaciones")


async def _register_page(request: web.Request) -> web.StreamResponse:
    if await _run(request, "is_registered"):
        raise web.HTTPFound("/")  # one account per device: nothing to create
    return web.FileResponse(STATIC_DIR / "crear-cuenta.html")


async def _login_page(request: web.Request) -> web.StreamResponse:
    if not await _run(request, "is_registered") or await _run(request, "logged_in"):
        raise web.HTTPFound("/")  # nothing to unlock, or already unlocked
    return web.FileResponse(STATIC_DIR / "iniciar-sesion.html")


async def _conversations_page(request: web.Request) -> web.StreamResponse:
    return await _session_page(request, "conversaciones.html")


async def _add_contact_page(request: web.Request) -> web.StreamResponse:
    return await _session_page(request, "anadir-contacto.html")


async def _requests_page(request: web.Request) -> web.StreamResponse:
    return await _session_page(request, "solicitudes.html")


async def _profile_page(request: web.Request) -> web.StreamResponse:
    return await _session_page(request, "perfil.html")


async def _contacts_page(request: web.Request) -> web.StreamResponse:
    return await _session_page(request, "contactos.html")


async def _contact_page(request: web.Request) -> web.StreamResponse:
    return await _session_page(request, "contacto.html")


async def _session_page(request: web.Request, page: str) -> web.StreamResponse:
    """A page that needs the session open; otherwise, back to the start."""
    if not await _run(request, "logged_in"):
        raise web.HTTPFound("/")
    return web.FileResponse(STATIC_DIR / page)


# ---- API ----


async def _state(request: web.Request) -> web.StreamResponse:
    return web.json_response(
        {
            "registered": await _run(request, "is_registered"),
            "logged_in": await _run(request, "logged_in"),
        }
    )


async def _create_account(request: web.Request) -> web.StreamResponse:
    body = await _json_body(request)
    alias = body.get("alias") if isinstance(body, dict) else None
    password = body.get("password") if isinstance(body, dict) else None
    if not isinstance(alias, str) or not isinstance(password, str):
        return _error(400, None, "Faltan el alias o la contraseña.")
    try:
        profile: Profile = await _run(request, "register", alias, password)
    except WeakPasswordError:  # before ValueError: it is one too
        return _error(
            400,
            "password",
            f"La contraseña debe tener entre {MIN_PASSWORD_LENGTH} y "
            f"{MAX_PASSWORD_LENGTH} caracteres.",
        )
    except AlreadyRegisteredError:
        return _error(409, None, "Este dispositivo ya tiene una cuenta.")
    except ValueError:
        return _error(
            400,
            "alias",
            f"El alias debe tener entre 1 y {MAX_ALIAS_LENGTH} caracteres "
            "visibles, sin espacios al principio ni al final.",
        )
    log.info("web.account_created", user=profile.user_id)
    return web.json_response(_profile(profile), status=201)


async def _log_in(request: web.Request) -> web.StreamResponse:
    body = await _json_body(request)
    password = body.get("password") if isinstance(body, dict) else None
    if not isinstance(password, str):
        return _error(400, None, "Falta la contraseña.")
    try:
        profile: Profile = await _run(request, "login", password)
    except WrongPasswordError:
        return _error(400, "password", "Contraseña incorrecta.")
    except NotRegisteredError:
        return _error(409, None, "Este dispositivo no tiene una cuenta.")
    log.info("web.logged_in", user=profile.user_id)
    return web.json_response(_profile(profile))


# ---- conversations (session open) ----


async def _conversations(request: web.Request) -> web.StreamResponse:
    active: list[ContactView] = await _run(request, "contacts", ContactState.ACTIVE)
    rows = []
    for view in active:
        lines: list[HistoryEntry] = await _run(
            request, "history", view.contact.user_id, 1
        )
        rows.append({**_contact(view), "last": _entry(lines[-1]) if lines else None})
    # Most recent conversation first; contacts without messages last, by alias.
    rows.sort(key=lambda r: r["alias"].casefold())
    rows.sort(key=lambda r: -r["last"]["sent_at_ms"] if r["last"] else 0)
    pending = await _run(request, "pending_requests")
    every = await _run(request, "contacts")
    return web.json_response(
        {
            "conversations": rows,
            "pending_requests": len(pending),
            "contacts": len(every),
        }
    )


async def _conversation(request: web.Request) -> web.StreamResponse:
    view = await _active_contact(request)
    limit = _int_query(request, "limit", DEFAULT_HISTORY, 1, MAX_HISTORY)
    lines: list[HistoryEntry] = await _run(
        request, "history", view.contact.user_id, limit
    )
    return web.json_response(
        {"contact": _contact(view), "entries": [_entry(line) for line in lines]}
    )


async def _send(request: web.Request) -> web.StreamResponse:
    view = await _active_contact(request)
    body = await _json_body(request)
    text = body.get("body") if isinstance(body, dict) else None
    if not isinstance(text, str) or not text.strip():
        return _error(400, "body", "El mensaje está vacío.")
    try:
        sent: OutgoingMessage = await _run(request, "send", view.contact.user_id, text)
    except (UnknownContactError, ContactNotActiveError):
        return _error(404, None, "Ya no es un contacto activo.")
    except ValueError:
        return _error(
            400, "body", f"El mensaje no puede pasar de {MAX_BODY_BYTES} bytes."
        )
    return web.json_response(_sent(sent), status=201)


async def _retry(request: web.Request) -> web.StreamResponse:
    try:
        message_id = MessageId(request.match_info["message_id"])
    except ValueError:
        return _error(404, None, "Ese mensaje no existe.")
    try:
        sent: OutgoingMessage = await _run(request, "retry", message_id)
    except UnknownMessageError:
        return _error(404, None, "Ese mensaje no existe.")
    except (UnknownContactError, ContactNotActiveError):
        return _error(404, None, "Ya no es un contacto activo.")
    return web.json_response(_sent(sent))


def _sent(sent: OutgoingMessage) -> dict[str, Any]:
    """The line of a text we sent, as the conversation shows it."""
    return {
        "kind": "sent",
        "seq": sent.seq,
        "sent_at_ms": sent.sent_at_ms,
        "body": sent.body,
        "status": sent.status.value,
        "message_id": sent.envelope.message_id.value,
    }


async def _list_contacts(request: web.Request) -> web.StreamResponse:
    raw = request.query.get("state")
    try:
        state = None if raw is None else ContactState(raw)
    except ValueError:
        raise _http_error(web.HTTPBadRequest, "«state» no es válido.") from None
    views: list[ContactView] = await _run(request, "contacts", state)
    return web.json_response({"contacts": [_contact(v) for v in views]})


async def _get_contact(request: web.Request) -> web.StreamResponse:
    user_id = _user_id(request)
    for view in await _run(request, "contacts"):
        if view.contact.user_id == user_id:
            return web.json_response(_contact(view))
    return _error(404, None, "No es uno de tus contactos.")


async def _remove_contact(request: web.Request) -> web.StreamResponse:
    existed: bool = await _run(request, "remove_contact", _user_id(request))
    return web.json_response({"existed": existed})


async def _add_contact(request: web.Request) -> web.StreamResponse:
    body = await _json_body(request)
    link = body.get("link") if isinstance(body, dict) else None
    if not isinstance(link, str) or not link.strip():
        return _error(400, "link", "Pega un enlace de contacto.")
    link = link.strip()
    try:
        result: AddResult = await _run(request, "add_contact", link)
    except InvalidLinkError:
        own: Profile = await _run(request, "profile")
        if link == own.link:
            return _error(400, "link", "Ese es tu propio enlace de contacto.")
        return _error(
            400,
            "link",
            "El enlace no es válido: puede estar incompleto o alterado.",
        )
    return web.json_response(
        {"outcome": result.outcome.value, "contact": _contact(result.view)}
    )


async def _get_profile(request: web.Request) -> web.StreamResponse:
    profile: Profile = await _run(request, "profile")
    return web.json_response(_profile(profile))


async def _log_out(request: web.Request) -> web.StreamResponse:
    await _run(request, "logout")
    log.info("web.logged_out")
    return web.json_response({})


async def _requests(request: web.Request) -> web.StreamResponse:
    incoming: list[ContactView] = await _run(request, "pending_requests")
    outgoing: list[ContactView] = await _run(
        request, "contacts", ContactState.OUTGOING_REQUEST
    )
    return web.json_response(
        {
            "incoming": [_contact(v) for v in incoming],
            "outgoing": [_contact(v) for v in outgoing],
        }
    )


async def _accept(request: web.Request) -> web.StreamResponse:
    user_id = _user_id(request)
    try:
        view: ContactView = await _run(request, "accept", user_id)
    except NoPendingRequestError:
        return _error(404, None, "Esa solicitud ya no está pendiente.")
    return web.json_response(_contact(view))


async def _reject(request: web.Request) -> web.StreamResponse:
    user_id = _user_id(request)
    try:
        await _run(request, "reject", user_id)
    except NoPendingRequestError:
        return _error(404, None, "Esa solicitud ya no está pendiente.")
    return web.json_response({})


async def _changes(request: web.Request) -> web.StreamResponse:
    after = _int_query(request, "after", -1, -1, 2**62)
    timeout = _int_query(request, "timeout", int(MAX_WAIT_S), 0, int(MAX_WAIT_S))
    version = await _run(request, "wait_for_change", after, float(timeout))
    return web.json_response({"version": version})


async def _active_contact(request: web.Request) -> ContactView:
    """The active contact named in the URL, or a ``404``."""
    user_id = _user_id(request)
    for view in await _run(request, "contacts", ContactState.ACTIVE):
        if view.contact.user_id == user_id:
            return view  # type: ignore[no-any-return]
    raise _http_error(web.HTTPNotFound, "No es un contacto activo.")


# ---- helpers ----


def _user_id(request: web.Request) -> UserId:
    """The user id in the URL, or a ``404`` if it is not one."""
    try:
        return UserId(request.match_info["user_id"])
    except ValueError:
        raise _http_error(web.HTTPNotFound, "No existe ese contacto.") from None


@web.middleware
async def _same_origin_json(
    request: web.Request, handler: Handler
) -> web.StreamResponse:
    """Refuse writes that are not JSON or that come from another site."""
    if request.method == "POST" and request.path.startswith("/api/"):
        if request.content_type != "application/json":
            return _error(415, None, "La petición debe ser JSON.")
        origin = request.headers.get("Origin")
        if origin is not None and origin != f"{request.scheme}://{request.host}":
            return _error(403, None, "Origen no permitido.")
    try:
        return await handler(request)
    except NotLoggedInError:
        return _error(401, None, "La sesión está cerrada.")
    except ClientUnavailableError:
        return _error(503, None, "Tu dispositivo no responde. ¿Sigue en marcha?")


async def _json_body(request: web.Request) -> Any:
    """The request's JSON body; a ``400`` if it is not valid JSON."""
    try:
        return await request.json()
    except ValueError:
        raise _http_error(
            web.HTTPBadRequest, "El cuerpo de la petición no es JSON válido."
        ) from None


def _int_query(
    request: web.Request, name: str, default: int, low: int, high: int
) -> int:
    """An integer query parameter within ``[low, high]``, or a ``400``."""
    raw = request.query.get(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        value = low - 1
    if not low <= value <= high:
        raise _http_error(web.HTTPBadRequest, f"«{name}» no es válido.")
    return value


def _http_error(kind: type[web.HTTPError], message: str) -> web.HTTPError:
    """An HTTP error to raise, with the usual JSON error body."""
    return kind(
        text=json.dumps({"field": None, "message": message}),
        content_type="application/json",
    )


async def _run(request: web.Request, method: str, *args: Any) -> Any:
    """Call ``method`` of the client in a worker thread: it blocks."""
    client = request.app[CLIENT]
    return await asyncio.to_thread(getattr(client, method), *args)


def _error(status: int, field: str | None, message: str) -> web.Response:
    return web.json_response({"field": field, "message": message}, status=status)


def _contact(view: ContactView) -> dict[str, Any]:
    return {
        "user_id": view.contact.user_id.value,
        "alias": view.contact.alias.value,
        "state": view.contact.state.value,
        "fingerprint": view.fingerprint,
        "look_alikes": [c.alias.value for c in view.look_alikes],
    }


def _entry(entry: HistoryEntry) -> dict[str, Any]:
    return {
        "kind": entry.kind.value,
        "seq": entry.seq,
        "sent_at_ms": entry.sent_at_ms,
        "body": entry.body,
        "status": None if entry.status is None else entry.status.value,
        "message_id": None if entry.message_id is None else entry.message_id.value,
    }


def _profile(profile: Profile) -> dict[str, str]:
    return {
        "user_id": profile.user_id.value,
        "alias": profile.alias.value,
        "fingerprint": profile.fingerprint,
        "link": profile.link,
    }
