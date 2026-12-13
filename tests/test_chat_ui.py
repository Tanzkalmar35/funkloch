from types import SimpleNamespace
import gc

import pytest


tk = pytest.importorskip("tkinter")

from main import ChatUI


@pytest.fixture
def root():
    try:
        window = tk.Tk()
    except tk.TclError as exc:
        pytest.skip(f"Tk display unavailable: {exc}")

    try:
        window.withdraw()
        yield window
    finally:
        # ChatUI.close() may already have destroyed the root window.
        try:
            window.destroy()
        except tk.TclError:
            pass
        # Tk objects must be collected on the main thread; a client receive
        # thread collecting them would abort the interpreter.
        # Don't delete the collect, the test just will crash !!!!!!
        gc.collect()


@pytest.fixture
def ui(root, alice, bob):
    chat_ui = ChatUI(
        root,
        username="alice",
        chat_id="general",
        client=alice,
        auto_connect=False,
    )
    try:
        yield chat_ui
    finally:
        chat_ui.close()


@pytest.fixture
def chat_text(ui):
    def read():
        return ui.chat.get("1.0", tk.END)

    return read


@pytest.fixture
def pump_until(ui, root, wait_until):
    def pump():
        ui.drain_ui_queue()
        root.update()

    def wait(predicate):
        wait_until(predicate, interval=0.02, pump=pump)

    return wait


def test_send_receive_update_and_delete_events(ui, alice, bob, chat_text, pump_until):
    # Seed history before the UI loads it.
    bob.create_message("general", "history message")
    ui._on_connected(alice.get_messages("general"))
    assert "history message" in chat_text()

    ui.entry.insert(0, "hello from alice")
    ui.send_message()
    pump_until(lambda: "hello from alice" in chat_text())

    bob_msg = bob.create_message("general", "hi alice")
    bob.create_message("random", "wrong room")
    pump_until(lambda: "hi alice" in chat_text())
    assert "wrong room" not in chat_text()

    bob.update_message(bob_msg.message_id, "hi alice (edited)")
    pump_until(lambda: "hi alice (edited)" in chat_text())

    bob.delete_message(bob_msg.message_id)
    pump_until(lambda: "hi alice (edited)" not in chat_text())


def test_edit_and_delete_own_message(ui, alice, root, chat_text, pump_until, monkeypatch):
    record = alice.create_message("general", "before edit")
    ui._on_connected(alice.get_messages("general"))
    assert "before edit" in chat_text()

    dialog_calls = []

    def edit_dialog(parent, initialvalue):
        dialog_calls.append((parent, initialvalue))
        return SimpleNamespace(result="after edit")

    ui._menu_message_id = record.message_id
    monkeypatch.setattr("main.EditMessageDialog", edit_dialog)
    ui._edit_selected_message()
    assert dialog_calls == [(root, "before edit")]
    pump_until(lambda: "after edit" in chat_text())
    assert "before edit" not in chat_text()

    ui._menu_message_id = record.message_id
    monkeypatch.setattr("main.messagebox.askyesno", lambda *args, **kwargs: True)
    ui._delete_selected_message()
    pump_until(lambda: "after edit" not in chat_text())


def test_server_rooms_appear_in_sidebar(ui, alice, bob):
    bob.create_message("random", "hello")

    discovered = ui._extract_rooms_from_client([])
    ui._on_connected(alice.get_messages("general"), discovered)

    assert any("#random" in room for room in ui.sidebar_view.rooms_listbox.get(0, tk.END))


def test_empty_room_hidden_until_first_message(ui, alice, pump_until):
    ui._on_connected(alice.get_messages("general"))
    ui._create_room("draft")

    def rooms():
        return ui.sidebar_view.rooms_listbox.get(0, tk.END)

    assert all("#draft" not in room for room in rooms())

    ui.entry.insert(0, "first message")
    ui.send_message()

    pump_until(lambda: any("#draft" in room for room in rooms()))
