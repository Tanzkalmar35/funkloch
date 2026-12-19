import logging

import uuid
from server import config, manager
from database.message_store import SqliteMessageStore

from protocol import dto


def main():
    cfg = config.parse_sysconfig()
    logging.basicConfig(
        format="[%(levelname)-.1s] %(name)s: %(message)s", level=logging.DEBUG
    )

    vnode_id = str(uuid.uuid4())
    vnode = dto.RingNode(vnode_id, cfg.lat, cfg.long)
    server = manager.ServerManager(cfg.port, vnode, SqliteMessageStore())
    server.start()


if __name__ == "__main__":
    main()
