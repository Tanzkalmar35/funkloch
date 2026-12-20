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
        self._last_event_sequence_num: int = 0

    def fetch_last_event_sequence_number(self, chat_id: str | None = None):
        with self._lock:
            if chat_id is None:
                return self._last_event_sequence_num
            return max(
                (
                    record.event_sequence_num
                    for record in self._messages.values()
                    if record.chat_id == chat_id
                ),
                default=0,
            )

    def create_message(
        self,
        id: str,
        origin_id: str,
        msg: str,
        known_message_id: str | None = None,
        known_event_sequence_num: int | None = None,
    ) -> MessageRecord:
        """See `SqliteMessageStore` :func:`~database.message_store.SqliteMessageStore.__init__`"""

        now = time.time_ns() // 1_000_000
        with self._lock:
            event_seq = known_event_sequence_num
            if event_seq is None:
                self._last_event_sequence_num += 1
                event_seq = self._last_event_sequence_num
            else:
                self._last_event_sequence_num = max(self._last_event_sequence_num, event_seq)
            record = MessageRecord(known_message_id or uuid.uuid4().hex, id, origin_id, msg, now, now, None, event_seq)
            self._messages[record.message_id] = record
        return replace(record)

    def get_message(self, message_id: str) -> MessageRecord | None:
        with self._lock:
            record = self._messages.get(message_id)
            return replace(record) if record is not None else None

    def get_messages(self, chat_id: str, after_event_sequence_num: int | None = None) -> list[MessageRecord]:
        with self._lock:
            messages = [
                replace(record) for record in self._messages.values() if (
                    record.chat_id == chat_id and record.deleted_at is None and
                    (after_event_sequence_num is None or record.event_sequence_num > after_event_sequence_num)
                )
            ]
        return sorted(messages, key=lambda record: (record.created_at, record.message_id))

    def get_rooms(self) -> list[str]:
        with self._lock:
            return sorted({record.chat_id for record in self._messages.values()})

    def update_message(self, message_id: str, origin_id: str, msg: str) -> MessageRecord | None:
        with self._lock:
            record = self._messages.get(message_id)
            if record is None or record.deleted_at is not None or record.origin_id != origin_id:
                return None
            self._last_event_sequence_num += 1
            record.event_sequence_num = self._last_event_sequence_num
            updated = replace(record, msg=msg, updated_at=time.time_ns() // 1_000_000)
            self._messages[message_id] = updated
            return replace(updated)

    def create_or_replace_message_record(self, record: MessageRecord):
        with self._lock:
            current = self._messages.get(record.message_id)
            if current is None or current.event_sequence_num <= record.event_sequence_num:
                self._messages[record.message_id] = replace(record)
                self._last_event_sequence_num = max(self._last_event_sequence_num, record.event_sequence_num)

    def delete_message(self, message_id: str, origin_id: str) -> MessageRecord | None:
        with self._lock:
            record = self._messages.get(message_id)
            if record is None or record.origin_id != origin_id:
                return None
            if record.deleted_at is None:
                self._last_event_sequence_num += 1
                record.event_sequence_num = self._last_event_sequence_num
                now = time.time_ns() // 1_000_000
                record = replace(record, updated_at=now, deleted_at=now)
                self._messages[message_id] = record
            return replace(record)


class SqliteMessageStore:
    def __init__(self, id: int | str = 1, is_server: bool = True):
        """
        Load or create new database if none exists.

        :param id: Server id (int) or unique client username (str).
        :type id: int | str, optional
        :param is_server: Init DB for server or client.
        :type is_server: bool, optional
        """

        assert isinstance(id, int) and is_server or isinstance(id, str) and not is_server

        init_db(id, is_server)
        self._conn = get_connection(id, is_server)
        self._conn.isolation_level = None  # autocommit
        # This lock coordinates callers using this instance only, not other instances or processes.
        self._lock = Lock()
        # We use a global event sequence counter here (a single increasing order across chats).
        # The client uses chat individual counters for synchronization to avoid skipping over messages in one chat
        # because the counter was increased by another chat.
        # A chat’s cursor can safely advance across gaps caused by other chats on the server side
        self._last_event_sequence_num = self.fetch_last_event_sequence_number()

    def fetch_last_event_sequence_number(self, chat_id: str | None = None):
        with self._lock:
            if chat_id is None:
                row = self._conn.execute(
                    "SELECT COALESCE(MAX(event_sequence_num), 0) FROM messages",
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT COALESCE(MAX(event_sequence_num), 0) FROM messages "
                    "WHERE chat_id = ?",
                    (chat_id,),
                ).fetchone()
            return row[0]

    def _row_to_record(self, row) -> MessageRecord:
        return MessageRecord(
            row["message_id"],
            row["chat_id"],
            row["origin_id"],
            row["msg"],
            row["created_at"],
            row["updated_at"],
            row["deleted_at"],
            row["event_sequence_num"],
        )

    def create_message(
        self,
        chat_id: str,
        origin_id: str,
        msg: str,
        known_message_id: str | None = None,
        known_event_sequence_num: int | None = None,
    ) -> MessageRecord:
        # TODO: How do we handle UUIDs across servers?
        """
        :param known_message_id:
            - On server side: `known_message_id` = None to create a new UUID. \n
            - On client side: `known_message_id` = server supplied ID, obtain via `request.MessageRecord` reply.
        :param last_event_sequence_num: like `known_message_id`
        """

        now: int = time.time_ns() // 1_000_000
        message_id: str = known_message_id or uuid.uuid4().hex
        event_seq: int = 0

        with self._lock:
            event_seq = self._last_event_sequence_num + 1 if known_event_sequence_num is None else known_event_sequence_num

            # shortcut: name=chat_id, upgrade when chats get real metadata
            self._conn.execute(
                "INSERT OR IGNORE INTO chats (chat_id, name, owner_server_id) VALUES (?, ?, 'local')",
                (chat_id, chat_id),
            )
            self._conn.execute(
                "INSERT INTO messages (message_id, chat_id, origin_id, msg, created_at, updated_at, event_sequence_num)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (message_id, chat_id, origin_id, msg, now, now, event_seq),
            )
            self._last_event_sequence_num = max(self._last_event_sequence_num, event_seq)

        return MessageRecord(message_id, chat_id, origin_id, msg, now, now, None, event_seq)

    def get_message(self, message_id: str) -> MessageRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM messages WHERE message_id = ?",
                (message_id,),
            ).fetchone()
        return self._row_to_record(row) if row is not None else None

    def get_messages(self, chat_id: str, after_event_sequence_num: int | None = None) -> list[MessageRecord]:
        with self._lock:
            if after_event_sequence_num is None:
                rows = self._conn.execute(
                    "SELECT * FROM messages WHERE chat_id = ? AND deleted_at IS NULL ORDER BY event_sequence_num, message_id",
                    (chat_id,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM messages WHERE chat_id = ? AND event_sequence_num > ? ORDER BY event_sequence_num, message_id",
                    (chat_id, after_event_sequence_num),
                ).fetchall()
        return [self._row_to_record(r) for r in rows]

    def get_rooms(self) -> list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT DISTINCT chat_id FROM messages ORDER BY chat_id"
            ).fetchall()
        return [row["chat_id"] for row in rows]

    def update_message(self, message_id: str, origin_id: str, msg: str) -> MessageRecord | None:
        now = time.time_ns() // 1_000_000
        with self._lock:
            event_sequence_num = self._last_event_sequence_num + 1
            cur = self._conn.execute(
                "UPDATE messages SET msg = ?, updated_at = ?, event_sequence_num = ?"
                " WHERE message_id = ? AND origin_id = ? AND deleted_at IS NULL",
                (msg, now, event_sequence_num, message_id, origin_id),
            )
            if cur.rowcount == 0:
                return None
            self._last_event_sequence_num = event_sequence_num
            row = self._conn.execute(
                "SELECT * FROM messages WHERE message_id = ?",
                (message_id,),
            ).fetchone()
        return self._row_to_record(row)

    def create_or_replace_message_record(self, record: MessageRecord):
        """
        Replace DB entry with message record icluding the event sequence number
        """

        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO chats (chat_id, name, owner_server_id) VALUES (?, ?, 'local')",
                (record.chat_id, record.chat_id),
            )
            self._conn.execute(
                """
                INSERT INTO messages (
                    message_id, chat_id, origin_id, msg,
                    created_at, updated_at, deleted_at, event_sequence_num
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(message_id) DO UPDATE SET
                    chat_id = excluded.chat_id,
                    origin_id = excluded.origin_id,
                    msg = excluded.msg,
                    created_at = excluded.created_at,
                    updated_at = excluded.updated_at,
                    deleted_at = excluded.deleted_at,
                    event_sequence_num = excluded.event_sequence_num
                WHERE messages.event_sequence_num <= excluded.event_sequence_num
                """,
                (
                    record.message_id,
                    record.chat_id,
                    record.origin_id,
                    record.msg,
                    record.created_at,
                    record.updated_at,
                    record.deleted_at,
                    record.event_sequence_num,
                ),
            )
            # TODO: Should never be necessary
            self._last_event_sequence_num = max(self._last_event_sequence_num, record.event_sequence_num)

    def delete_message(self, message_id: str, origin_id: str) -> MessageRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM messages WHERE message_id = ? AND origin_id = ?",
                (message_id, origin_id),
            ).fetchone()
            if row is None:
                return None
            if row["deleted_at"] is None:
                event_sequence_num = self._last_event_sequence_num + 1
                now = time.time_ns() // 1_000_000
                self._conn.execute(
                    "UPDATE messages SET updated_at = ?, deleted_at = ?, event_sequence_num = ? WHERE message_id = ?",
                    (now, now, event_sequence_num, message_id),
                )
                self._last_event_sequence_num = event_sequence_num
                row = self._conn.execute(
                    "SELECT * FROM messages WHERE message_id = ?",
                    (message_id,),
                ).fetchone()
        return self._row_to_record(row)


type MessageStore = SqliteMessageStore | InMemoryMessageStore
