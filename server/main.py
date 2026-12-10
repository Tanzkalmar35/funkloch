import logging

import uuid
import config

from database.message_store import SqliteMessageStore
from server.endpoint.endpoint import ServerSocketEndpoint


SEEDED_PORTS_LIST = [5000, 5001, 5002, 5003,
                     5004, 5005, 5006, 5007, 5008, 5009, 5010]


def main():
    cfg = config.parse_sysconfig()
    logging.basicConfig(
        format="[%(levelname)-.1s] %(name)s: %(message)s", level=logging.DEBUG
    )

    node_id = uuid.uuid4().hex

    endpoint = ServerSocketEndpoint(
        node_id, SqliteMessageStore(), "0.0.0.0", cfg.port)
    try:
        endpoint.start()
        if cfg.port != 5000:
            # Dial all ports from the seeds until a server responds,
            # then do server network init
            endpoint.connect(SEEDED_PORTS_LIST, node_id)
        endpoint.wait_for_thread_finish()
    except KeyboardInterrupt:
        pass
    finally:
        endpoint.close()


if __name__ == "__main__":
    main()
