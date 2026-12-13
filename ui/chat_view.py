from collections.abc import Callable
from datetime import datetime
import tkinter as tk
from tkinter import messagebox, simpledialog
from tkinter.scrolledtext import ScrolledText

from protocol.request import MessageRecord
import ui as theme


class EditMessageDialog(simpledialog.Dialog):
    def __init__(self, parent, initialvalue: str):
        self.initialvalue = initialvalue
        super().__init__(parent, "Edit message")

    def body(self, master):
        self.text = ScrolledText(master, width=60, height=8, wrap="word")
        self.text.pack(fill="both", expand=True)
        self.text.insert("1.0", self.initialvalue)
        return self.text

    def apply(self):
        self.result = self.text.get("1.0", "end-1c").strip()


class ChatView(tk.Frame):
    def __init__(
        self,
        parent: tk.Misc,
        on_send_message: Callable[[str], None],
        on_edit_message: Callable[[str, str], None],
        on_delete_message: Callable[[str], None],
        auto_connect: bool = True,
    ):
        super().__init__(parent, bg=theme.BG_CHAT)

        self._on_send_message = on_send_message
        self._on_edit_message = on_edit_message
        self._on_delete_message = on_delete_message

        self._messages: list[MessageRecord] = []
        self._current_username: str = ""
        self._menu_message_id: str | None = None

        header = tk.Frame(self, bg=theme.BG_PANEL, height=56)
        header.pack(fill="x")
        header.pack_propagate(False)

        self.room_title_label = tk.Label(
            header,
            text="#general",
            font=theme.FONT_HEADER,
            bg=theme.BG_PANEL,
            fg="white",
        )
        self.room_title_label.pack(side="left", padx=16)

        self.status_label = tk.Label(
            header,
            text="Connecting..." if auto_connect else "Offline",
            font=theme.FONT_SMALL,
            bg=theme.BG_PANEL,
            fg=theme.TEXT_SECONDARY,
        )
        self.status_label.pack(side="right", padx=16)

        self.chat = ScrolledText(
            self,
            bg=theme.BG_CHAT,
            fg="white",
            font=theme.FONT_BODY,
            wrap="word",
            state="disabled",
            borderwidth=0,
            highlightthickness=0,
            padx=12,
            pady=10,
        )
        self.chat.pack(fill="both", expand=True)

        self.chat.tag_config("own", foreground=theme.OWN_MSG, justify="right")
        self.chat.tag_config("other", foreground="white", justify="left")
        self.chat.tag_config("system", foreground=theme.TEXT_SECONDARY, justify="center")
        self.chat.bind("<Button-2>", self._show_message_menu)
        self.chat.bind("<Button-3>", self._show_message_menu)

        self.message_menu = tk.Menu(self, tearoff=0)
        self.message_menu.add_command(label="Edit message", command=self._edit_selected)
        self.message_menu.add_command(label="Delete message", command=self._delete_selected)

        input_bar = tk.Frame(self, bg=theme.BG_PANEL, pady=8)
        input_bar.pack(fill="x")

        self.entry = tk.Entry(
            input_bar,
            font=theme.FONT_BODY,
            bg=theme.BG_INPUT,
            fg="white",
            insertbackground="white",
            relief="flat",
        )
        self.entry.pack(side="left", fill="x", expand=True, ipady=6, padx=(12, 8))
        self.entry.bind("<Return>", self._handle_send)

        self.send_button = tk.Button(
            input_bar,
            text="Send",
            command=self._handle_send,
            font=(theme.FONT_FAMILY, 10, "bold"),
            bg=theme.ACCENT,
            fg=theme.BG_DARK,
            activebackground=theme.ACCENT_HOVER,
            activeforeground=theme.BG_DARK,
            relief="flat",
            cursor="hand2",
            padx=16,
            pady=6,
            state="disabled" if auto_connect else "normal",
        )
        self.send_button.pack(side="right", padx=(0, 12))

    def set_username(self, username: str):
        self._current_username = username

    def set_room(self, chat_id: str):
        self.room_title_label.configure(text=f"#{chat_id}")

    def set_status(self, text: str, color: str = theme.TEXT_SECONDARY):
        self.status_label.configure(text=text, fg=color)

    def set_send_enabled(self, enabled: bool):
        self.send_button.configure(state="normal" if enabled else "disabled")

    def focus_input(self):
        self.entry.focus_set()

    def render_messages(self, messages: list[MessageRecord]):
        self._messages = list(messages)
        self.chat.configure(state="normal")
        self.chat.delete("1.0", tk.END)
        self.chat.configure(state="disabled")
        for record in self._messages:
            self._insert_record(record)

    def append_record(self, record: MessageRecord):
        self._messages.append(record)
        self._insert_record(record)

    def add_message(
        self,
        user_name: str,
        message: str,
        own: bool = False,
        timestamp: str | None = None,
        message_id: str | None = None,
    ):
        time_str = timestamp or datetime.now().strftime("%H:%M")
        tag = "own" if own else "other"
        tags = (tag, f"msg_{message_id}") if message_id else tag

        self.chat.configure(state="normal")
        self.chat.insert(tk.END, f"{user_name} ({time_str})\n{message}\n\n", tags)
        self.chat.configure(state="disabled")
        self.chat.see(tk.END)

    def add_system_message(self, message: str):
        self.chat.configure(state="normal")
        self.chat.insert(tk.END, f"{message}\n\n", "system")
        self.chat.configure(state="disabled")
        self.chat.see(tk.END)

    def _handle_send(self, event=None):
        text = self.entry.get().strip()
        if not text:
            return
        self.entry.delete(0, tk.END)
        self._on_send_message(text)

    def _format_timestamp(self, timestamp_ms: int | None) -> str:
        if timestamp_ms is None:
            return datetime.now().strftime("%H:%M")
        return datetime.fromtimestamp(timestamp_ms / 1000).strftime("%H:%M")

    def _insert_record(self, record: MessageRecord):
        own = record.origin_id == self._current_username
        self.add_message(
            record.origin_id,
            record.msg,
            own=own,
            timestamp=self._format_timestamp(record.created_at),
            message_id=record.message_id,
        )

    def _message_id_at(self, x: int, y: int) -> str | None:
        index = self.chat.index(f"@{x},{y}")
        for tag in self.chat.tag_names(index):
            if tag.startswith("msg_"):
                return tag.removeprefix("msg_")
        return None

    def _selected_record(self) -> MessageRecord | None:
        return next(
            (
                record
                for record in self._messages
                if record.message_id == self._menu_message_id
                and record.origin_id == self._current_username
            ),
            None,
        )

    def _show_message_menu(self, event):
        self._menu_message_id = self._message_id_at(event.x, event.y)
        if self._selected_record() is None:
            return "break"
        try:
            self.message_menu.tk_popup(event.x_root, event.y_root)
        finally:
            self.message_menu.grab_release()
        return "break"

    def _edit_selected(self):
        record = self._selected_record()
        if record is None:
            return
        new_msg = EditMessageDialog(self, record.msg).result
        if new_msg and new_msg != record.msg:
            self._on_edit_message(record.message_id, new_msg)

    def _delete_selected(self):
        record = self._selected_record()
        if record is None:
            return
        confirmed = messagebox.askyesno(
            "Delete message",
            "Are you sure you want to delete this message?",
            parent=self,
        )
        if confirmed:
            self._on_delete_message(record.message_id)
