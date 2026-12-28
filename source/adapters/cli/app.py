"""The screens of the command-line interface.

Flow::

    start ──► no account on this device ──► create account ──┐
         └──► account, logged out ────────► log in ──────────┤
                                                              ▼
                                                         main menu
        1 conversations   (the chats, newest first, with their last message;
                           choose one to chat; /retry sends again what
                           could not be delivered)
        2 add a contact   (paste their contact link)
        3 contact requests (accept or reject each one)
        4 my contacts     (every contact and its state; remove one)
        5 my profile      (alias and my contact link to share)
        6 log out         (back to the log-in screen)
        0 exit

Each message of mine ends with a mark instead of words: a clock (queued),
one tick (in the mailboxes), two ticks (delivered) or a cross (could not be
delivered). The colours come from ``style``.

Nothing is refreshed on a timer:

* a conversation is redrawn when something in it changes (a message arrives,
  or one of mine changes state). A background thread waits in the client
  (``wait_for_change``, it blocks until the client stores something) and
  wakes the console only if the conversation on screen is different;
* the main menu (and its count of pending requests) and the requests screen
  read the latest state each time they are entered.

Every call to the client goes through ``_attempt``: the errors a user can
cause (wrong password, invalid link...) become a message and the screen goes
on; a failure of the local store is also logged (``cli.store_failed``);
anything else is a bug and is not hidden.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Sequence
from datetime import tzinfo
from typing import TypeVar

from source.adapters.cli.client_api import ClientApi, ClientUnavailableError
from source.adapters.cli.console import Console, Wakeup
from source.adapters.cli.render import (
    ADD_OUTCOME,
    ME,
    STATE_LABEL,
    STATUS_MARK,
    contact_line,
    contact_name,
    conversation_line,
    describe_error,
    done,
    failed,
    format_time,
    header,
    history_lines,
    look_alike_warning,
    menu_line,
    message_line,
    name_width,
    profile_lines,
    short_id,
)
from source.adapters.cli.style import greeting, key, muted, notice, plain, tick
from source.application.observability import get_logger
from source.application.ports.errors import StoreError
from source.application.use_cases.client_app import EntryKind, HistoryEntry
from source.application.use_cases.contacts import ContactView
from source.domain.contacts import ContactState
from source.domain.identifiers import MessageId, UserId
from source.domain.outgoing_status import OutgoingStatus

__all__ = ["Cli"]

log = get_logger(__name__)
T = TypeVar("T")

INVALID_ALIAS = (
    "The alias is not valid: 1 to 64 characters, with no spaces at the start or end."
)
INVALID_BODY = "The message is empty or too long."

# Typed in a conversation, it is not sent: it sends again my texts there that
# could not be delivered (the same messages, so each fills its place).
RETRY_COMMAND = "/retry"
RETRY_HINT = (
    f"Some messages could not be sent. Type {RETRY_COMMAND} to send them again."
)

MENU_PROMPT = "  Choose an option: "
CHAT_PROMPT = f"  {key('>')} "
CHAT_HELP = "  Type a message and press Enter to send it · Esc to go back"
RULE = "  " + "─" * 44


class _Failed:
    """What ``_attempt`` returns when the call failed (the user was told why)."""


_FAILED = _Failed()

# How long one wait in the client lasts before it is renewed. Only a bound
# for the blocked call: nothing is redrawn when it ends without a change.
CHANGE_WAIT_S = 20.0


class _ChangeWatcher:
    """One background thread that waits for the client's changes.

    While a screen is watched (``watch``), each change runs its ``check``
    (in this thread); if it says the screen is out of date, the console is
    woken up to redraw it. One thread for the whole session, so at most one
    call waits in the client at any time.
    """

    def __init__(self, client: ClientApi, wakeup: Wakeup) -> None:
        self._client = client
        self._wakeup = wakeup
        self._check: Callable[[], bool] | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def watch(self, check: Callable[[], bool]) -> None:
        """Watch a screen. Call it BEFORE drawing the screen: no change is missed."""
        self._check = check
        if self._thread is None:
            start = self._client.wait_for_change(-1, 0)  # the count right now
            self._thread = threading.Thread(
                target=self._run, args=(start,), daemon=True
            )
            self._thread.start()

    def unwatch(self) -> None:
        self._check = None

    def stop(self) -> None:
        self._check = None
        self._stop.set()

    def _run(self, version: int) -> None:
        try:
            while not self._stop.is_set():
                latest = self._client.wait_for_change(version, CHANGE_WAIT_S)
                if latest == version:
                    continue  # the wait ended without changes: nothing to do
                version = latest
                check = self._check
                if check is None:
                    continue
                try:
                    changed = check()
                except ClientUnavailableError:
                    raise
                except Exception:  # let the screen redraw and show the error
                    changed = True
                if changed:
                    self._wakeup.set()
        except Exception:
            # The client stopped answering (or the program is ending): the
            # screen will find out on its next call to the client.
            return


class Cli:
    """The interface of one device.

    Args:
        client: the device's client.
        console: where to read and write.
        device: the device's name, shown in the titles.
        tz: time zone of the times shown (None = the computer's).
        history_limit: messages of each side shown in a conversation.
    """

    def __init__(
        self,
        client: ClientApi,
        console: Console,
        *,
        device: str = "",
        tz: tzinfo | None = None,
        history_limit: int = 50,
    ) -> None:
        self._client = client
        self._io = console
        self._device = device
        self._tz = tz
        self._history_limit = history_limit
        self._wakeup = Wakeup()
        self._watcher = _ChangeWatcher(client, self._wakeup)
        self._shown: list[HistoryEntry] | None = None  # the conversation on screen

    def run(self) -> None:
        """Run until the user exits (option 0, Enter at the log-in, Ctrl+D or Ctrl+C)."""
        try:
            while True:
                if not self._client.logged_in() and not self._enter():
                    break
                if not self._main_menu():
                    break
        except (EOFError, KeyboardInterrupt):
            self._io.show()
        except ClientUnavailableError:
            self._io.show(
                failed(
                    "The service on this device stopped responding. "
                    "Check that it is still running and open the app again."
                )
            )
        finally:
            self._watcher.stop()
        self._io.show(greeting("Goodbye."))

    # ---- calls to the client ----
    def _attempt(
        self,
        screen: str,
        action: Callable[..., T],
        *args: object,
        invalid_value: str | None = None,
    ) -> T | _Failed:
        """Run ``action(*args)``; on an error the user can understand, say it and go on."""
        try:
            return action(*args)
        except ClientUnavailableError:
            raise
        except Exception as exc:
            message = describe_error(exc, invalid_value)
            if message is None:
                raise  # a bug: do not hide it
            if isinstance(exc, StoreError):
                log.exception("cli.store_failed", screen=screen)
            self._io.show(failed(message))
            return _FAILED

    def _subtitle(self) -> str:
        where = f" · device {self._device}" if self._device else ""
        return f"Secure messaging{where}"

    # ---- account ----
    def _enter(self) -> bool:
        """Create the account or log in; False if the user wants to exit."""
        if self._client.is_registered():
            self._io.show(header("Log in", self._subtitle()))
            return self._login()
        self._io.show(header("Create an account", self._subtitle()))
        return self._register()

    def _register(self) -> bool:
        self._io.show(f"  {greeting('Welcome.')} Create your account to get started.")
        self._io.show(muted("  To exit, leave the alias empty and press Enter."))
        while True:
            alias = self._io.ask("  Alias: ").strip()
            if not alias:
                return False
            # Hidden, like at the log-in; so it is typed twice, since a typo
            # here would leave the account locked (there is no reset).
            password = self._io.secret("  Password: ")
            if self._io.secret("  Repeat the password: ") != password:
                self._io.show(failed("The passwords do not match. Try again."))
                continue

            profile = self._attempt(
                "register",
                self._client.register,
                alias,
                password,
                invalid_value=INVALID_ALIAS,
            )
            if isinstance(profile, _Failed):
                continue
            self._io.show()
            self._io.show(
                done(f"Account created. {greeting(f'Hi, {profile.alias.value}!')}")
            )
            self._io.show()
            for line in profile_lines(profile):
                self._io.show(line)
            return True

    def _login(self) -> bool:
        self._io.show(muted("  To exit, leave the password empty and press Enter."))
        while True:
            password = self._io.secret("  Password: ")
            if not password:
                return False
            profile = self._attempt("login", self._client.login, password)
            if not isinstance(profile, _Failed):
                self._io.show(f"  {greeting(f'Welcome back, {profile.alias.value}.')}")
                return True

    # ---- main menu ----
    def _main_menu(self) -> bool:
        """Until the user logs out (True) or exits (False)."""
        actions: dict[str, Callable[[], None]] = {
            "1": self._conversations,
            "2": self._add_contact,
            "3": self._requests,
            "4": self._contacts,
            "5": self._profile,
        }
        while True:
            if not self._render_main_menu():
                return False
            choice = self._io.ask(MENU_PROMPT).strip()
            if choice == "0":
                return False
            if choice == "6":
                self._client.logout()
                self._io.show(
                    done(
                        "Logged out. Messages sent to you will wait for you "
                        "until you log in again."
                    )
                )
                return True
            action = actions.get(choice)
            if action is None:
                self._io.show(failed("Invalid option. Type one of the numbers."))
            else:
                action()

    def _render_main_menu(self) -> bool:
        self._client.tick()
        profile = self._attempt("menu", self._client.profile)
        contacts = self._attempt("menu", self._client.contacts)
        if isinstance(profile, _Failed) or isinstance(contacts, _Failed):
            return False
        pending = sum(
            v.contact.state is ContactState.INCOMING_REQUEST for v in contacts
        )
        badge = notice(f"{pending} pending") if pending else ""
        self._io.show(header(profile.alias.value, self._subtitle()))
        self._io.show(menu_line("1", "Conversations"))
        self._io.show(menu_line("2", "Add a contact"))
        self._io.show(menu_line("3", "Contact requests", badge))
        self._io.show(menu_line("4", "My contacts"))
        self._io.show(menu_line("5", "My profile and link"))
        self._io.show(menu_line("6", "Log out"))
        self._io.show(menu_line("0", "Exit"))
        self._io.show()
        return True

    def _choose(
        self,
        views: Sequence[ContactView],
        prompt: str,
        *,
        line: Callable[[int, ContactView], str],
    ) -> ContactView | None:
        for number, view in enumerate(views, 1):
            self._io.show(line(number, view))
        self._io.show()
        answer = self._io.ask(prompt).strip()
        if not answer:
            return None
        if answer.isdigit() and 1 <= int(answer) <= len(views):
            return views[int(answer) - 1]
        self._io.show(failed("Invalid number."))
        return None

    # ---- 1. conversations ----
    def _conversations(self) -> None:
        self._io.show(header("Conversations"))
        active = self._attempt(
            "conversations", self._client.contacts, ContactState.ACTIVE
        )
        if isinstance(active, _Failed):
            return
        if not active:
            self._io.show(
                muted(
                    "  You have no active contacts yet. "
                    "Add one with option 2 of the menu."
                )
            )
            return
        last: dict[UserId, HistoryEntry | None] = {}
        for view in active:
            lines = self._attempt(
                "conversations", self._client.history, view.contact.user_id, 1
            )
            if isinstance(lines, _Failed):
                return
            last[view.contact.user_id] = lines[-1] if lines else None
        # Most recent first; conversations without messages last, by alias.
        ordered = sorted(active, key=lambda v: v.contact.alias.value.casefold())
        ordered.sort(key=lambda v: _recency(last[v.contact.user_id]))
        names = {v.contact.user_id: contact_name(v) for v in ordered}
        width = max(len(plain(name)) for name in names.values())
        chosen = self._choose(
            ordered,
            "  Conversation number (Enter to go back): ",
            line=lambda number, view: conversation_line(
                number,
                names[view.contact.user_id],
                last[view.contact.user_id],
                width=width,
                tz=self._tz,
            ),
        )
        if chosen is not None:
            self._chat(chosen)

    def _chat(self, view: ContactView) -> None:
        contact = view.contact
        self._watcher.watch(lambda: self._chat_changed(view))
        self._wakeup.clear()  # a wakeup left by another screen is not news here
        self._render_chat(view)
        try:
            while True:
                text = self._io.ask_or_escape(
                    CHAT_PROMPT,
                    wakeup=self._wakeup,
                    on_wakeup=lambda: self._render_chat(view),
                )
                if text is None:
                    return
                if not text.strip():
                    self._client.tick()
                    self._show_history(view)
                    continue
                if text.strip() == RETRY_COMMAND:
                    self._retry_expired(view)
                    continue
                sent = self._attempt(
                    "chat",
                    self._client.send,
                    contact.user_id,
                    text,
                    invalid_value=INVALID_BODY,
                )
                if not isinstance(sent, _Failed):
                    self._io.show(
                        message_line(
                            format_time(sent.sent_at_ms, self._tz),
                            ME,
                            text,
                            mine=True,
                            width=name_width(contact.alias.value),
                            mark=STATUS_MARK[sent.status],
                        )
                    )
        finally:
            self._watcher.unwatch()
            self._shown = None

    def _chat_changed(self, view: ContactView) -> bool:
        """True if the conversation is no longer the one on screen (watcher thread)."""
        latest = self._client.history(view.contact.user_id, self._history_limit)
        return latest != self._shown

    def _render_chat(self, view: ContactView) -> None:
        contact = view.contact
        # Another contact with the same alias: its short id tells them apart.
        which = f" · {short_id(contact.user_id)}" if view.look_alikes else ""
        self._io.show(header(contact.alias.value, f"Conversation{which}"))
        self._show_history(view)

    def _show_history(self, view: ContactView) -> None:
        entries = self._attempt(
            "chat", self._client.history, view.contact.user_id, self._history_limit
        )
        if isinstance(entries, _Failed):
            return
        self._shown = entries
        for line in history_lines(entries, view.contact.alias.value, self._tz):
            self._io.show(line)
        self._io.show(muted(RULE))
        if _expired(entries):
            self._io.show(failed(RETRY_HINT))
        self._io.show(muted(CHAT_HELP))

    def _retry_expired(self, view: ContactView) -> None:
        """Send again every text of mine in this conversation that expired."""
        entries = self._attempt(
            "chat", self._client.history, view.contact.user_id, self._history_limit
        )
        if isinstance(entries, _Failed):
            return
        expired = _expired(entries)
        if not expired:
            self._io.show(
                muted("  There are no messages to send again in this conversation.")
            )
            return
        for message_id in expired:
            self._attempt("chat", self._client.retry, message_id)
        self._io.show(
            f"  {tick('↻')} Sending "
            f"{_count(len(expired), 'message', 'messages')} again…"
        )
        self._show_history(view)

    # ---- 2. add a contact ----
    def _add_contact(self) -> None:
        self._io.show(header("Add a contact"))
        self._io.show("  Paste the contact link the other person shared with you.")
        link = self._io.ask("  Link (Enter to go back): ").strip()
        if not link:
            return
        result = self._attempt("add_contact", self._client.add_contact, link)
        if isinstance(result, _Failed):
            return
        alias = result.view.contact.alias.value
        self._io.show(done(ADD_OUTCOME[result.outcome].format(alias=alias)))
        self._io.show(
            f"  {muted(f'Fingerprint of {alias}:')} {result.view.fingerprint}"
        )
        self._io.show(
            muted(
                "  Check it with that person through another channel before trusting it."
            )
        )
        for line in look_alike_warning(result.view):
            self._io.show(line)

    # ---- 3. pending requests ----
    def _requests(self) -> None:
        self._client.tick()
        pending = self._attempt("requests", self._client.pending_requests)
        if isinstance(pending, _Failed):
            return
        if not pending:
            self._io.show(header("Contact requests"))
            self._io.show(muted("  You have no pending requests."))
            return

        handled: set[UserId] = set()
        shown = {view.contact.user_id for view in pending}
        self._render_pending_requests(pending)

        while True:
            view = next(
                (view for view in pending if view.contact.user_id not in handled),
                None,
            )
            if view is None:
                return
            alias = view.contact.alias.value
            answer = (
                self._io.ask(
                    f"  {alias}: {key('a')} accept · {key('r')} reject · "
                    f"{key('Enter')} decide later: "
                )
                .strip()
                .lower()
            )
            user = view.contact.user_id
            handled.add(user)
            if answer == "a":
                accepted = self._attempt("requests", self._client.accept, user)
                if not isinstance(accepted, _Failed):
                    self._io.show(done(f"You and {alias} are now contacts."))
            elif answer == "r":
                rejected = self._attempt("requests", self._client.reject, user)
                if not isinstance(rejected, _Failed):
                    self._io.show(done("Request rejected."))
            self._client.tick()
            latest = self._attempt("requests", self._client.pending_requests)
            if isinstance(latest, _Failed):
                return
            new_requests = [
                candidate
                for candidate in latest
                if candidate.contact.user_id not in shown
            ]
            if new_requests:
                self._io.show(notice("  You have just received more requests:"))
                for number, new_view in enumerate(new_requests, 1):
                    self._io.show(contact_line(number, new_view))
                    for line in look_alike_warning(new_view):
                        self._io.show(line)
                shown.update(view.contact.user_id for view in new_requests)
            pending = latest

    def _render_pending_requests(self, pending: Sequence[ContactView]) -> None:
        self._io.show(header("Contact requests"))
        self._io.show(
            muted(
                "  Compare the fingerprint with that person through another "
                "channel before accepting."
            )
        )
        for number, view in enumerate(pending, 1):
            self._io.show(contact_line(number, view))
            for line in look_alike_warning(view):
                self._io.show(line)
        self._io.show()

    # ---- 4. my contacts ----
    def _contacts(self) -> None:
        self._io.show(header("My contacts"))
        views = self._attempt("contacts", self._client.contacts)
        if isinstance(views, _Failed):
            return
        if not views:
            self._io.show(
                muted("  You have no contacts yet. Add one with option 2 of the menu.")
            )
            return
        chosen = self._choose(
            views,
            "  To remove a contact, type its number (Enter to go back): ",
            line=_contact_entry,
        )
        if chosen is None:
            return
        alias = chosen.contact.alias.value
        self._io.show(
            muted(
                f"  You will no longer see the conversation or receive their "
                f"messages until you add {alias} again."
            )
        )
        sure = self._io.ask(f"  Remove {alias} from your contacts? (y/n): ")
        if sure.strip().lower() != "y":
            return
        user = chosen.contact.user_id
        removed = self._attempt("contacts", self._client.remove_contact, user)
        if not isinstance(removed, _Failed):
            self._io.show(done(f"{alias} was removed from your contacts."))

    # ---- 5. my profile ----
    def _profile(self) -> None:
        self._io.show(header("My profile"))
        profile = self._attempt("profile", self._client.profile)
        if isinstance(profile, _Failed):
            return
        for line in profile_lines(profile, include_identity=False):
            self._io.show(line)


def _contact_entry(number: int, view: ContactView) -> str:
    """A contact in "my contacts": its name, and its state unless it is active."""
    contact = view.contact
    line = f"  {key(f'{number:>2}')}  {contact_name(view)}"
    if contact.state is ContactState.ACTIVE:
        return line
    return f"{line}  {muted(STATE_LABEL[contact.state])}"


def _recency(last: HistoryEntry | None) -> int:
    """Sort key: the newest conversation first, those without messages last."""
    return -last.sent_at_ms if last is not None else 0


def _count(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


def _expired(entries: Sequence[HistoryEntry]) -> list[MessageId]:
    """The ids of my texts in ``entries`` that could not be delivered, oldest first."""
    return [
        entry.message_id
        for entry in entries
        if entry.kind is EntryKind.SENT
        and entry.status is OutgoingStatus.EXPIRED
        and entry.message_id is not None
    ]
