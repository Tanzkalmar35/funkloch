from collections.abc import Callable
import tkinter as tk

import ui as theme


class LoginView(tk.Frame):
    def __init__(self, parent: tk.Misc, on_login: Callable[[str], None]):
        super().__init__(parent, bg=theme.BG_DARK)
        self._on_login = on_login

        card = tk.Frame(self, bg=theme.BG_PANEL, padx=36, pady=32)
        card.place(relx=0.5, rely=0.46, anchor="center", width=400)

        tk.Label(
            card,
            text="Funkloch",
            font=theme.FONT_TITLE,
            bg=theme.BG_PANEL,
            fg="white",
        ).pack(pady=(0, 6))

        tk.Label(
            card,
            text="Enter a nickname to join the chat",
            font=(theme.FONT_FAMILY, 11),
            bg=theme.BG_PANEL,
            fg=theme.TEXT_SECONDARY,
        ).pack(pady=(0, 22))

        tk.Label(
            card,
            text="Nickname",
            font=(theme.FONT_FAMILY, 10, "bold"),
            bg=theme.BG_PANEL,
            fg=theme.TEXT_MUTED,
            anchor="w",
        ).pack(fill="x", pady=(0, 5))

        self.nickname_entry = tk.Entry(
            card,
            font=theme.FONT_INPUT,
            bg=theme.BG_INPUT,
            fg="white",
            insertbackground="white",
            relief="flat",
        )
        self.nickname_entry.pack(fill="x", ipady=7, pady=(0, 16))
        self.nickname_entry.bind("<Return>", self._submit)

        self.login_button = tk.Button(
            card,
            text="Continue",
            command=self._submit,
            font=theme.FONT_BUTTON,
            bg=theme.ACCENT,
            fg=theme.BG_DARK,
            activebackground=theme.ACCENT_HOVER,
            activeforeground=theme.BG_DARK,
            relief="flat",
            cursor="hand2",
        )
        self.login_button.pack(fill="x", ipady=7)

        self.error_label = tk.Label(
            card,
            text="",
            font=theme.FONT_SMALL,
            bg=theme.BG_PANEL,
            fg=theme.STATUS_ERR,
            wraplength=330,
        )
        self.error_label.pack(pady=(12, 0))

    def _submit(self, event=None):
        nickname = self.nickname_entry.get().strip()
        if not nickname:
            self.set_error("Please enter a valid nickname.")
            self.focus_input()
            return
        self.set_error("")
        self._on_login(nickname)

    def set_nickname(self, nickname: str):
        self.nickname_entry.delete(0, tk.END)
        self.nickname_entry.insert(0, nickname)

    def set_error(self, message: str):
        self.error_label.configure(text=message)

    def set_loading(self, loading: bool):
        self.login_button.configure(state="disabled" if loading else "normal")

    def focus_input(self):
        self.nickname_entry.focus_set()
