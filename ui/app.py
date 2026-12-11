from queue import Empty, SimpleQueue
from threading import Thread
import tkinter as tk

from client.main import Client
from database.message_store import SqliteMessageStore
from protocol.request import MessageRecord
from protocol.response import MessageEvent
import ui as theme
from ui.chat_view import ChatView
from ui.login_view import LoginView
from ui.sidebar_view import SidebarView


class ChatUI:
    def __init__(
        self,
        root: tk.Misc,
        username: str | None = None,
        chat_id: str = "general",
        client: Client | None = None,
        auto_connect: bool = True,
    ):
        self.root = root
        self.username = (username or "").strip()
        self.chat_id = chat_id or "general"
        self.client: Client | None = client
        self._callback_registered = False

        self._messages: list[MessageRecord] = []
        self._seen_ids: set[str] = set()
        self._rooms: list[str] = ["general"]
        self._unread_rooms: set[str] = set()
        if self.chat_id not in self._rooms:
            self._rooms.append(self.chat_id)

        self._connected = False
        self._closed = False
        self._ui_queue: SimpleQueue[tuple] = SimpleQueue()
        self._poll_after_id: str | None = None

        root.title(self._window_title())
        root.geometry("860x600")
        root.minsize(680, 480)
        root.configure(bg=theme.BG_DARK)

        self.login_view = LoginView(root, on_login=self._login)
        self.main_container = tk.Frame(root, bg=theme.BG_DARK)

        self.sidebar_view = SidebarView(
            self.main_container,
            on_select_room=self._switch_room,
            on_create_room=self._create_room,
            on_refresh_rooms=self._refresh_rooms_from_server,
            on_logout=self._logout,
        )
        self.sidebar_view.pack(side="left", fill="y")

        tk.Frame(self.main_container, bg=theme.DIVIDER, width=1).pack(side="left", fill="y")

        self.chat_view = ChatView(
            self.main_container,
            on_send_message=self._send_text,
            on_edit_message=self._edit_message,
            on_delete_message=self._delete_message,
            auto_connect=auto_connect and bool(self.username),
        )
        self.chat_view.pack(side="right", fill="both", expand=True)

        if self.client is not None:
            self._register_client_callback()

        if isinstance(root, tk.Tk):
            root.protocol("WM_DELETE_WINDOW", self.close)

        self._poll_ui_queue()

        if self.username:
            self._show_main_view()
            if auto_connect:
                self._start_connection(self.username)
        else:
            self._show_login_view()

    @property
    def chat(self):
        return self.chat_view.chat

    @property
    def entry(self):
        return self.chat_view.entry

    @property
    def send_button(self):
        return self.chat_view.send_button

    @property
    def status_label(self):
        return self.chat_view.status_label

    def _window_title(self) -> str:
        if not self.username:
            return "Funkloch - Sign In"
        return f"Funkloch - {self.username} (#{self.chat_id})"

    def _show_login_view(self):
        self.main_container.pack_forget()
        self.login_view.pack(fill="both", expand=True)
        self.root.title("Funkloch - Sign In")
        self.login_view.focus_input()

    def _show_main_view(self):
        self.login_view.pack_forget()
        self.main_container.pack(fill="both", expand=True)
        self.sidebar_view.set_username(self.username)
        self.chat_view.set_username(self.username)
        self.chat_view.set_room(self.chat_id)
        self.root.title(self._window_title())
        self._sync_sidebar()
        self.chat_view.focus_input()

    def _login(self, nickname: str):
        self.username = nickname
        self.login_view.set_loading(True)

        if self.client is None:
            store = SqliteMessageStore(self.username, is_server=False)
            self.client = Client(store, self.username)
            self._callback_registered = False

        self._register_client_callback()
        self.chat_view.set_status("Connecting...", theme.TEXT_SECONDARY)
        self._show_main_view()
        self._start_connection(self.username)

    def _logout(self):
        if self.client is not None:
            old_client = self.client
            self.client = None
            self._callback_registered = False
            Thread(target=self._safe_stop_client, args=(old_client,), daemon=True).start()

        self._connected = False
        self._messages = []
        self._seen_ids = set()
        self._unread_rooms.clear()
        self.chat_view.render_messages([])
        self.chat_view.set_send_enabled(False)
        self.login_view.set_loading(False)
        self.login_view.set_nickname(self.username)
        self._show_login_view()

    def _safe_stop_client(self, client_obj: Client):
        try:
            client_obj.stop()
        except Exception as exc:
            self._schedule_ui(self.add_system_message, f"Failed to disconnect: {exc}")

    def _register_client_callback(self):
        if self.client is not None and not self._callback_registered:
            self.client.add_message_event_callback(self._on_client_event)
            self._callback_registered = True

    def _sync_sidebar(self):
        self.sidebar_view.update_rooms(self._rooms, self.chat_id, self._unread_rooms)

    def _register_room(self, room_name: str, unread: bool = False):
        clean_name = room_name.strip()
        if not clean_name:
            return
        changed = False
        if clean_name not in self._rooms:
            self._rooms.append(clean_name)
            changed = True
        if unread and clean_name != self.chat_id and clean_name not in self._unread_rooms:
            self._unread_rooms.add(clean_name)
            changed = True
        if changed:
            self._sync_sidebar()

    def _extract_rooms_from_client(self, history: list[MessageRecord]) -> list[str]:
        discovered: list[str] = []
        if self.client is not None:
            for attr in ("get_rooms", "list_rooms", "get_chats", "list_chats"):
                fn = getattr(self.client, attr, None)
                if callable(fn):
                    rooms = fn()
                    for room in rooms or []:
                        room_id = getattr(room, "chat_id", None) or getattr(room, "id", None) or str(room)
                        if room_id and room_id not in discovered:
                            discovered.append(room_id)

        for msg in history:
            if msg.chat_id and msg.chat_id not in discovered:
                discovered.append(msg.chat_id)
        return discovered

    def _refresh_rooms_from_server(self):
        client = self.client
        if not self._connected or client is None:
            return
        chat_id = self.chat_id

        def worker():
            try:
                history = client.get_messages(chat_id)
                discovered = self._extract_rooms_from_client(history)
            except Exception as exc:
                self._schedule_ui(self.add_system_message, f"Failed to refresh rooms: {exc}")
                return
            self._schedule_ui(self._on_rooms_refreshed, discovered)

        Thread(target=worker, daemon=True).start()

    def _on_rooms_refreshed(self, discovered: list[str]):
        for room in discovered:
            self._register_room(room)
        self._sync_sidebar()

    def _create_room(self, room_name: str):
        self._register_room(room_name)
        self._switch_room(room_name)

    def _switch_room(self, new_chat_id: str):
        self.chat_id = new_chat_id
        self._unread_rooms.discard(new_chat_id)
        self._register_room(new_chat_id)
        self._sync_sidebar()

        self.chat_view.set_room(self.chat_id)
        self.root.title(self._window_title())

        self._messages = []
        self._seen_ids = set()
        self.chat_view.render_messages([])
        self.chat_view.focus_input()

        client = self.client
        if not self._connected or client is None:
            return
        target_chat_id = self.chat_id

        def worker():
            try:
                history = client.get_messages(target_chat_id)
            except Exception as exc:
                self._schedule_ui(
                    self.add_system_message,
                    f"Failed to load room #{target_chat_id}: {exc}",
                )
                return
            self._schedule_ui(self._on_room_history_loaded, target_chat_id, history)

        Thread(target=worker, daemon=True).start()

    def _on_room_history_loaded(self, target_chat_id: str, history: list[MessageRecord]):
        if target_chat_id != self.chat_id:
            return
        for room in self._extract_rooms_from_client(history):
            self._register_room(room)
        self._messages = [message for message in history if message.chat_id == self.chat_id and message.deleted_at is None]
        self._seen_ids = {message.message_id for message in self._messages}
        self.chat_view.render_messages(self._messages)

    def _schedule_ui(self, func, *args):
        if not self._closed:
            self._ui_queue.put((func, args))

    def drain_ui_queue(self):
        while not self._closed:
            try:
                func, args = self._ui_queue.get_nowait()
            except Empty:
                break
            func(*args)

    def _poll_ui_queue(self):
        if self._closed:
            return
        self.drain_ui_queue()
        try:
            self._poll_after_id = self.root.after(25, self._poll_ui_queue)
        except tk.TclError:
            pass

    def _start_connection(self, username: str):
        if self.client is None:
            store = SqliteMessageStore(username, is_server=False)
            self.client = Client(store, username)
            self._register_client_callback()
        client = self.client
        chat_id = self.chat_id

        def worker():
            try:
                client.start()
                history = client.get_messages(chat_id)
                discovered = self._extract_rooms_from_client(history)
            except Exception as exc:
                self._schedule_ui(self._on_connect_failed, str(exc))
                return
            self._schedule_ui(self._on_connected, history, discovered)

        Thread(target=worker, daemon=True).start()

    def _on_connected(self, history: list[MessageRecord], discovered: list[str] | None = None):
        self._connected = True
        self.login_view.set_loading(False)
        self.chat_view.set_status(f"Connected ({self.username})", theme.STATUS_OK)
        self.chat_view.set_send_enabled(True)

        for room in discovered or []:
            self._register_room(room)
        self._sync_sidebar()

        self._messages = [message for message in history if message.chat_id == self.chat_id and message.deleted_at is None]
        self._seen_ids = {message.message_id for message in self._messages}
        self.chat_view.render_messages(self._messages)

    def _on_connect_failed(self, error: str):
        self._connected = False
        self.login_view.set_loading(False)
        failed_client = self.client
        self.client = None
        self._callback_registered = False
        if failed_client is not None:
            Thread(
                target=self._safe_stop_client, args=(failed_client,), daemon=True
            ).start()
        self.login_view.set_error(error)
        self._show_login_view()

    def _on_client_event(self, event: MessageEvent):
        self._schedule_ui(self.handle_message_event, event)

    def handle_message_event(self, event: MessageEvent):
        record = event.message
        if record.chat_id:
            is_other_room = record.chat_id != self.chat_id and event.kind == "created"
            self._register_room(record.chat_id, unread=is_other_room)

        if record.chat_id != self.chat_id:
            return

        if event.kind == "created":
            if record.message_id not in self._seen_ids:
                self._messages.append(record)
                self._seen_ids.add(record.message_id)
                self.chat_view.append_record(record)
        elif event.kind == "updated":
            for idx, existing in enumerate(self._messages):
                if existing.message_id == record.message_id:
                    self._messages[idx] = record
                    break
            self.chat_view.render_messages(self._messages)
        elif event.kind == "deleted":
            self._messages = [message for message in self._messages if message.message_id != record.message_id]
            self._seen_ids.discard(record.message_id)
            self.chat_view.render_messages(self._messages)

    def send_message(self, event=None):
        text = self.chat_view.entry.get().strip()
        if text:
            self.chat_view.entry.delete(0, tk.END)
            self._send_text(text)

    def _send_text(self, message: str):
        client = self.client
        if not message or not self._connected or client is None:
            return
        chat_id = self.chat_id

        def worker():
            try:
                record = client.create_message(chat_id, message)
            except Exception as exc:
                self._schedule_ui(self.add_system_message, f"Failed to send message: {exc}")
                return
            self._schedule_ui(self._on_message_sent, record)

        Thread(target=worker, daemon=True).start()

    def _on_message_sent(self, record: MessageRecord):
        if record.message_id not in self._seen_ids:
            self._messages.append(record)
            self._seen_ids.add(record.message_id)
            self.chat_view.append_record(record)

    def _edit_message(self, message_id: str, new_msg: str):
        client = self.client
        if client is None:
            return

        def worker():
            try:
                updated = client.update_message(message_id, new_msg)
            except Exception as exc:
                self._schedule_ui(self.add_system_message, f"Failed to edit message: {exc}")
                return
            self._schedule_ui(self.handle_message_event, MessageEvent("updated", updated))

        Thread(target=worker, daemon=True).start()

    def _delete_message(self, message_id: str):
        client = self.client
        if client is None:
            return

        def worker():
            try:
                deleted = client.delete_message(message_id)
            except Exception as exc:
                self._schedule_ui(self.add_system_message, f"Failed to delete message: {exc}")
                return
            self._schedule_ui(self.handle_message_event, MessageEvent("deleted", deleted))

        Thread(target=worker, daemon=True).start()

    def add_message(
        self,
        user_name: str,
        message: str,
        own: bool = False,
        timestamp: str | None = None,
        message_id: str | None = None,
    ):
        self.chat_view.add_message(user_name, message, own=own, timestamp=timestamp, message_id=message_id)

    def add_system_message(self, message: str):
        self.chat_view.add_system_message(message)

    def close(self):
        self._closed = True
        if self._poll_after_id is not None:
            try:
                self.root.after_cancel(self._poll_after_id)
            except tk.TclError:
                pass
        try:
            if self.client is not None:
                self.client.stop()
        finally:
            if isinstance(self.root, tk.Tk):
                self.root.destroy()
