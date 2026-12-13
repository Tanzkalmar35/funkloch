import pytest

from database.message_store import InMemoryMessageStore, SqliteMessageStore
from protocol.request import MessageRecord


@pytest.fixture(params=["memory", "sqlite"])
def store(request, tmp_path, monkeypatch):
    if request.param == "memory":
        return InMemoryMessageStore()

    monkeypatch.setattr("database.database_connection.DATA_DIR", tmp_path)
    return SqliteMessageStore(id=1)


def test_create_and_get_by_chat(store):
    created = store.create_message("chat", "alice", "hello")
    store.create_message("other", "bob", "elsewhere")

    assert created.message_id
    assert created.created_at == created.updated_at
    assert created.deleted_at is None
    assert store.get_messages("chat") == [created]
    assert store.get_messages("missing") == []


def test_update_requires_owner(store):
    created = store.create_message("chat", "alice", "hello")

    assert store.update_message(created.message_id, "bob", "hacked") is None

    updated = store.update_message(created.message_id, "alice", "bye")

    assert updated is not None
    assert updated.msg == "bye"
    assert updated.origin_id == "alice"
    assert updated.updated_at >= created.updated_at
    assert store.get_messages("chat") == [updated]


def test_delete_is_soft_and_requires_owner(store):
    created = store.create_message("chat", "alice", "hello")

    assert store.delete_message(created.message_id, "bob") is None

    deleted = store.delete_message(created.message_id, "alice")

    assert deleted is not None
    assert deleted.deleted_at is not None
    assert store.get_messages("chat") == []
    assert store.update_message(created.message_id, "alice", "after delete") is None


def test_returned_records_are_copies(store):
    created = store.create_message("chat", "alice", "hello")
    created.msg = "mutated"

    assert store.get_messages("chat")[0].msg == "hello"


def test_event_sequence_numbers_increase_for_mutations(store):
    created = store.create_message("chat", "alice", "hello")
    assert created.deleted_at is None
    assert created.event_sequence_num > 0
    assert store.get_messages("chat")[0].event_sequence_num == created.event_sequence_num

    updated = store.update_message(created.message_id, "alice", "edited")
    assert updated is not None
    assert updated.event_sequence_num > created.event_sequence_num
    assert store.get_messages("chat")[0].event_sequence_num == updated.event_sequence_num

    deleted = store.delete_message(created.message_id, "alice")
    assert deleted is not None
    assert deleted.event_sequence_num > updated.event_sequence_num


def test_replaced_records_preserve_highest_sequence(store):
    newer = MessageRecord("message", "chat", "alice", "newer", 1, 1, None, 10)
    stale = MessageRecord("message", "chat", "alice", "stale", 1, 1, None, 9)
    latest = MessageRecord("message", "chat", "alice", "latest", 1, 2, None, 11)

    store.create_or_replace_message_record(newer)
    store.create_or_replace_message_record(stale)
    store.create_or_replace_message_record(latest)

    assert store.get_messages("chat") == [latest]
    following = store.create_message("chat", "bob", "next")
    assert following.event_sequence_num > latest.event_sequence_num


def test_get_rooms_lists_chats_with_messages(store):
    store.create_message("b", "alice", "hello")
    store.create_message("a", "bob", "hello")
    store.create_message("a", "alice", "again")

    assert store.get_rooms() == ["a", "b"]


def test_get_rooms_keeps_room_with_only_deleted_messages(store):
    created = store.create_message("gone", "alice", "hello")
    store.delete_message(created.message_id, "alice")

    assert store.get_rooms() == ["gone"]


def test_sqlite_get_rooms_ignores_empty_chats(tmp_path, monkeypatch):
    monkeypatch.setattr("database.database_connection.DATA_DIR", tmp_path)
    store = SqliteMessageStore(id=1)
    store._conn.execute(
        "INSERT INTO chats (chat_id, name, owner_server_id) VALUES ('empty', 'empty', 'local')"
    )

    assert store.get_rooms() == []
