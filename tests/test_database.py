import sqlite3
from contextlib import closing

import pytest
from database import database


@pytest.fixture
def database_dir(tmp_path, monkeypatch):
    # Use a temporary folder instead of the real data folder.
    folder = tmp_path / "data"
    monkeypatch.setattr(database, "DATA_DIR", folder)
    return folder


def test_database_created(database_dir):
    database.init_db(1)

    assert (database_dir / "server_1.db").is_file()


def test_tables_exist(database_dir):
    database.init_db(1)

    with closing(database.get_connection(1)) as conn:
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall()

        tables = [row["name"] for row in rows]

    assert "chats" in tables
    assert "messages" in tables


def test_save_and_read_message(database_dir):
    database.init_db(1)

    with closing(database.get_connection(1)) as conn:
        conn.execute("INSERT INTO chats VALUES (?, ?, ?)", ("chat1", "Test Chat", "1"))

        conn.execute(
            "INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?)",
            ("msg1", "chat1", "Alice", "Hello!", "2026-12-05", 1),
        )

        conn.commit()

    with closing(database.get_connection(1)) as conn:
        message = conn.execute(
            "SELECT * FROM messages WHERE message_id = ?", ("msg1",)
        ).fetchone()

    assert message is not None
    assert message["content"] == "Hello!"
    assert message["sender"] == "Alice"


def test_message_requires_existing_chat(database_dir):
    database.init_db(1)

    with closing(database.get_connection(1)) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            conn.execute(
                "INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?)",
                ("msg1", "missing_chat", "Alice", "Hello!", "2026-12-05", 1),
            )


def test_servers_have_separate_databases(database_dir):
    database.init_db(1)
    database.init_db(2)

    assert (database_dir / "server_1.db").is_file()
    assert (database_dir / "server_2.db").is_file()

    with closing(database.get_connection(1)) as conn:
        conn.execute("INSERT INTO chats VALUES (?, ?, ?)", ("chat1", "Test Chat", "1"))
        conn.commit()

    with closing(database.get_connection(2)) as conn:
        chat = conn.execute(
            "SELECT * FROM chats WHERE chat_id = ?", ("chat1",)
        ).fetchone()

    assert chat is None
