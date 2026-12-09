import logging

from database.message_store import SqliteMessageStore
from server.endpoint.endpoint import ServerSocketEndpoint


def main():
    logging.basicConfig(
        format="[%(levelname)-.1s] %(name)s: %(message)s", level=logging.DEBUG
    )
    endpoint = ServerSocketEndpoint(SqliteMessageStore(), "0.0.0.0", 5000)
    try:
        endpoint.start()
        endpoint.wait_for_thread_finish()
    except KeyboardInterrupt:
        pass
    finally:
        endpoint.close()


if __name__ == "__main__":
    main()
