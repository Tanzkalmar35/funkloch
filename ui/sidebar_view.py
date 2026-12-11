from collections.abc import Callable
import tkinter as tk

import ui as theme


class SidebarView(tk.Frame):
    def __init__(
        self,
        parent: tk.Misc,
        on_select_room: Callable[[str], None],
        on_create_room: Callable[[str], None],
        on_refresh_rooms: Callable[[], None],
        on_logout: Callable[[], None],
    ):
        super().__init__(parent, bg=theme.BG_DARK, width=270)
        self.pack_propagate(False)

        self._on_select_room = on_select_room
        self._on_create_room = on_create_room
        self._rooms: list[str] = []
        self._active_room: str = "general"

        user_header = tk.Frame(self, bg=theme.BG_PANEL, height=56)
        user_header.pack(fill="x")
        user_header.pack_propagate(False)

        self.user_label = tk.Label(
            user_header,
            text="User",
            font=theme.FONT_SUBHEADER,
            bg=theme.BG_PANEL,
            fg="white",
            anchor="w",
        )
        self.user_label.pack(side="left", padx=14, fill="x", expand=True)

        tk.Button(
            user_header,
            text="Log Out",
            command=on_logout,
            font=(theme.FONT_FAMILY, 9),
            bg=theme.BG_INPUT,
            fg=theme.TEXT_MUTED,
            activebackground=theme.BG_HOVER,
            activeforeground="white",
            relief="flat",
            cursor="hand2",
            padx=8,
            pady=3,
        ).pack(side="right", padx=10)

        create_box = tk.Frame(self, bg=theme.BG_DARK, padx=10, pady=10)
        create_box.pack(fill="x")

        tk.Label(
            create_box,
            text="NEW ROOM",
            font=theme.FONT_SMALL_BOLD,
            bg=theme.BG_DARK,
            fg=theme.TEXT_SECONDARY,
            anchor="w",
        ).pack(fill="x", pady=(0, 4))

        create_row = tk.Frame(create_box, bg=theme.BG_DARK)
        create_row.pack(fill="x")

        self.new_room_entry = tk.Entry(
            create_row,
            font=(theme.FONT_FAMILY, 11),
            bg=theme.BG_PANEL,
            fg="white",
            insertbackground="white",
            relief="flat",
        )
        self.new_room_entry.pack(side="left", fill="x", expand=True, ipady=5, padx=(0, 6))
        self.new_room_entry.bind("<Return>", self._handle_create)

        tk.Button(
            create_row,
            text="+ Create",
            command=self._handle_create,
            font=theme.FONT_SMALL_BOLD,
            bg=theme.ACCENT,
            fg=theme.BG_DARK,
            activebackground=theme.ACCENT_HOVER,
            activeforeground=theme.BG_DARK,
            relief="flat",
            cursor="hand2",
            padx=10,
            pady=5,
        ).pack(side="right")

        list_header = tk.Frame(self, bg=theme.BG_DARK, padx=12, pady=4)
        list_header.pack(fill="x")

        tk.Label(
            list_header,
            text="ACTIVE CHATS",
            font=theme.FONT_SMALL_BOLD,
            bg=theme.BG_DARK,
            fg=theme.ACCENT,
        ).pack(side="left")

        tk.Button(
            list_header,
            text="↻",
            command=on_refresh_rooms,
            font=(theme.FONT_FAMILY, 11, "bold"),
            bg=theme.BG_DARK,
            fg=theme.TEXT_SECONDARY,
            activebackground=theme.BG_PANEL,
            activeforeground="white",
            relief="flat",
            cursor="hand2",
            bd=0,
        ).pack(side="right")

        list_container = tk.Frame(self, bg=theme.BG_DARK)
        list_container.pack(fill="both", expand=True, pady=(4, 0))

        scrollbar = tk.Scrollbar(list_container)
        scrollbar.pack(side="right", fill="y")

        self.rooms_listbox = tk.Listbox(
            list_container,
            font=theme.FONT_BODY,
            bg=theme.BG_DARK,
            fg=theme.TEXT_PRIMARY,
            selectbackground=theme.BG_INPUT,
            selectforeground="white",
            highlightthickness=0,
            borderwidth=0,
            activestyle="none",
            yscrollcommand=scrollbar.set,
        )
        self.rooms_listbox.pack(side="left", fill="both", expand=True)
        self.rooms_listbox.bind("<<ListboxSelect>>", self._handle_select)
        scrollbar.config(command=self.rooms_listbox.yview)

    def _handle_create(self, event=None):
        room_name = self.new_room_entry.get().strip().lstrip("#")
        if not room_name:
            self.new_room_entry.focus_set()
            return
        self.new_room_entry.delete(0, tk.END)
        self._on_create_room(room_name)

    def _handle_select(self, event=None):
        selection = self.rooms_listbox.curselection()
        if not selection:
            return
        selected_room = self._rooms[selection[0]]
        if selected_room != self._active_room:
            self._on_select_room(selected_room)

    def set_username(self, username: str):
        self.user_label.configure(text=username)

    def update_rooms(self, rooms: list[str], active_room: str, unread_rooms: set[str]):
        self._rooms = list(rooms)
        self._active_room = active_room

        self.rooms_listbox.delete(0, tk.END)
        active_idx = 0
        for idx, room in enumerate(self._rooms):
            prefix = " ● " if room in unread_rooms else "   "
            self.rooms_listbox.insert(tk.END, f"{prefix}#{room}")
            if room == active_room:
                active_idx = idx

        if self._rooms:
            self.rooms_listbox.selection_clear(0, tk.END)
            self.rooms_listbox.selection_set(active_idx)
            self.rooms_listbox.activate(active_idx)
