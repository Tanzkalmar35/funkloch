import sqlite3
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR.parent / "data"


def get_connection(id: int | str, is_server: bool) -> sqlite3.Connection:
    """
    :param id: `server_id: int` or `client_id: str` (username)
    """
    DATA_DIR.mkdir(exist_ok=True)

    db_path = DATA_DIR / f"{'server' if is_server else 'client'}_{id}.db"

    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")

    return conn


def init_db(id: int | str, is_server: bool):
    conn = get_connection(id, is_server)

    try:
        schema = (BASE_DIR / "schema.sql").read_text(encoding="utf-8")

        conn.executescript(schema)
        conn.commit()
    finally:
        conn.close()


if __name__ == "__main__":
    init_db(1, True)
    print("Database initialized successfully.")
