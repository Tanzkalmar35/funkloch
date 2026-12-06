import pytest

from database.message_store import InMemoryMessageStore, SqliteMessageStore


@pytest.fixture(params=["memory", "sqlite"])
def store(request, tmp_path, monkeypatch):
    if request.param == "memory":
        return InMemoryMessageStore()

    monkeypatch.setattr("database.database_connection.DATA_DIR", tmp_path)
    return SqliteMessageStore(server_id=1)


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
