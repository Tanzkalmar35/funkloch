import logging

import uuid
import config
import manager

from protocol import dto


def main():
    cfg = config.parse_sysconfig()
    logging.basicConfig(
        format="[%(levelname)-.1s] %(name)s: %(message)s", level=logging.DEBUG
    )

    vnode_id = uuid.uuid4().hex
    vnode = dto.RingNode(vnode_id, cfg.lat, cfg.long)
    manager.ServerManager(cfg.port, vnode, )


if __name__ == "__main__":
    main()
