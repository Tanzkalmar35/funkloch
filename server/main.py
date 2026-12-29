import logging
import uuid

from database.message_store import SqliteMessageStore
from multicast.transport import UdpMulticastTransport
from protocol import dto
from server import config, manager


def main():
    cfg = config.parse_sysconfig()
    logging.basicConfig(
        format="[%(levelname)-.1s] %(name)s: %(message)s", level=logging.DEBUG
    )

    vnode_id = str(uuid.uuid4())
    vnode = dto.RingNode(vnode_id, cfg.lat, cfg.long)
    rom_transport = UdpMulticastTransport(
        group_ip=cfg.multicast_group,
        port=cfg.multicast_port,
        interface_ip=cfg.multicast_interface,
    )
    server = manager.ServerManager(
        cfg.port,
        vnode,
        SqliteMessageStore(id=cfg.port, is_server=True),
        rom_transport=rom_transport,
        sync_replication=cfg.sync_replication,
    )
    server.start()


if __name__ == "__main__":
    main()
