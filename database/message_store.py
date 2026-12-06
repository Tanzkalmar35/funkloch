import time
import uuid
from dataclasses import replace
from threading import Lock

from database.database_connection import get_connection, init_db
from protocol.request import MessageRecord


class InMemoryMessageStore:
    def __init__(self):
        self._messages: dict[str, MessageRecord] = {}
        self._lock = Lock()

    def create_message(self, id: str, origin_id: str, msg: str, known_message_id: str | None = None) -> MessageRecord:
        """See `SqliteMessageStore` :func:`~database.message_store.SqliteMessageStore.__init__`"""

        now = time.time_ns() // 1_000_000
        record = MessageRecord(known_message_id or uuid.uuid4().hex, id, origin_id, msg, now, now)
        with self._lock:
            self._messages[record.message_id] = record
        return replace(record)

    def get_messages(self, chat_id: str) -> list[MessageRecord]:
        with self._lock:
            messages = [
                replace(record)
                for record in self._messages.values()
                if record.chat_id == chat_id and record.deleted_at is None
            ]
        return sorted(messages, key=lambda record: (record.created_at, record.message_id))

    def update_message(self, message_id: str, origin_id: str, msg: str) -> MessageRecord | None:
        with self._lock:
            record = self._messages.get(message_id)
            if record is None or record.deleted_at is not None or record.origin_id != origin_id:
                return None
            updated = replace(record, msg=msg, updated_at=time.time_ns() // 1_000_000)
            self._messages[message_id] = updated
            return replace(updated)

    def delete_message(self, message_id: str, origin_id: str) -> MessageRecord | None:
        with self._lock:
            record = self._messages.get(message_id)
            if record is None or record.origin_id != origin_id:
                return None
            if record.deleted_at is None:
                now = time.time_ns() // 1_000_000
                record = replace(record, updated_at=now, deleted_at=now)
                self._messages[message_id] = record
            return replace(record)


class SqliteMessageStore:
    def __init__(self, id: int | str = 1, is_server: bool = True):
        """Load or create new database if none exists.

        :param id: Server id (int) or unique client username (str).
        :type id: int | str, optional
        :param is_server: Init DB for server or client.
        :type is_server: bool, optional
        """

        assert isinstance(id, int) and is_server or isinstance(id, str) and not is_server

        init_db(id, is_server)
        self._conn = get_connection(id, is_server)
        self._conn.isolation_level = None  # autocommit
        self._lock = Lock()

    def _row_to_record(self, row) -> MessageRecord:
        return MessageRecord(
            row["message_id"], row["chat_id"], row["origin_id"],
            row["msg"], row["created_at"], row["updated_at"], row["deleted_at"],
        )

    def create_message(self, chat_id: str, origin_id: str, msg: str, known_message_id: str | None = None) -> MessageRecord:
        # TODO: How do we handle UUIDs across servers?
        """
        :param known_message_id:
            - On server side: `known_message_id` = None to create a new UUID. \n
            - On client side: `known_message_id` = server supplied ID, obtain via `request.MessageRecord` reply.
        """

        now = time.time_ns() // 1_000_000
        message_id = known_message_id or uuid.uuid4().hex
        with self._lock:
            # shortcut: name=chat_id, upgrade when chats get real metadata
            self._conn.execute(
                "INSERT OR IGNORE INTO chats (chat_id, name, owner_server_id) VALUES (?, ?, 'local')",
                (chat_id, chat_id),
            )
            self._conn.execute(
                "INSERT INTO messages (message_id, chat_id, origin_id, msg, created_at, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (message_id, chat_id, origin_id, msg, now, now),
            )
        return MessageRecord(message_id, chat_id, origin_id, msg, now, now)

    def get_messages(self, chat_id: str) -> list[MessageRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM messages WHERE chat_id = ? AND deleted_at IS NULL"
                " ORDER BY created_at, message_id",
                (chat_id,),
            ).fetchall()
        return [self._row_to_record(r) for r in rows]

    def update_message(self, message_id: str, origin_id: str, msg: str) -> MessageRecord | None:
        now = time.time_ns() // 1_000_000
        with self._lock:
            cur = self._conn.execute(
                "UPDATE messages SET msg = ?, updated_at = ?"
                " WHERE message_id = ? AND origin_id = ? AND deleted_at IS NULL",
                (msg, now, message_id, origin_id),
            )
            if cur.rowcount == 0:
                return None
            row = self._conn.execute(
                "SELECT * FROM messages WHERE message_id = ?", (message_id,)
            ).fetchone()
        return self._row_to_record(row)

    def delete_message(self, message_id: str, origin_id: str) -> MessageRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM messages WHERE message_id = ? AND origin_id = ?",
                (message_id, origin_id),
            ).fetchone()
            if row is None:
                return None
            if row["deleted_at"] is None:
                now = time.time_ns() // 1_000_000
                self._conn.execute(
                    "UPDATE messages SET updated_at = ?, deleted_at = ? WHERE message_id = ?",
                    (now, now, message_id),
                )
                row = self._conn.execute(
                    "SELECT * FROM messages WHERE message_id = ?", (message_id,)
                ).fetchone()
        return self._row_to_record(row)


type MessageStore = SqliteMessageStore | InMemoryMessageStore
