import argparse
from tkinter import messagebox
import tkinter as tk

from ui import ChatUI as _ChatUI
from ui.chat_view import EditMessageDialog


class ChatUI(_ChatUI):
    """Keep the original main-module editing hooks available to existing callers."""

    @property
    def _menu_message_id(self):
        return self.chat_view._menu_message_id

    @_menu_message_id.setter
    def _menu_message_id(self, message_id):
        self.chat_view._menu_message_id = message_id

    def _edit_selected_message(self):
        record = self.chat_view._selected_record()
        if record is None:
            return
        new_msg = EditMessageDialog(self.root, record.msg).result
        if new_msg and new_msg != record.msg:
            self._edit_message(record.message_id, new_msg)

    def _delete_selected_message(self):
        record = self.chat_view._selected_record()
        if record is None:
            return
        if messagebox.askyesno(
            "Delete message",
            "Are you sure you want to delete this message?",
            parent=self.root,
        ):
            self._delete_message(record.message_id)


def main():
    parser = argparse.ArgumentParser(description="Funkloch Tkinter chat client")
    parser.add_argument("--username", "-u", default=None, help="Display name / origin_id")
    parser.add_argument("--chat", "-c", default="general", help="Chat room ID")
    args = parser.parse_args()

    root = tk.Tk()
    ChatUI(root, username=args.username, chat_id=args.chat)
    root.mainloop()


if __name__ == "__main__":
    main()
