import logging

import uuid
import config

from database.message_store import SqliteMessageStore
from server.endpoint.endpoint import ServerSocketEndpoint


def main():
    cfg = config.parse_sysconfig()
    logging.basicConfig(
        format="[%(levelname)-.1s] %(name)s: %(message)s", level=logging.DEBUG
    )

    vnode_id = uuid.uuid4().hex

    endpoint = ServerSocketEndpoint(SqliteMessageStore(), "0.0.0.0", cfg.port)
    try:
        endpoint.start()
        endpoint.setup(vnode_id, 0.0, 0.0)
        endpoint.wait_for_thread_finish()
    except KeyboardInterrupt:
        pass
    finally:
        endpoint.close()


if __name__ == "__main__":
    main()
