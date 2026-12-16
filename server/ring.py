import uuid
import hashlib
import bisect

from protocol import dto


def ring_position(vnode_id: str, lat: float, lon: float) -> int:
    vid = str(uuid.UUID(str(vnode_id)))          # canonical lowercase form
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ValueError("invalid coordinates")
    lat = round(lat, 6) + 0.0                    # + 0.0 turns -0.0 into 0.0
    lon = round(lon, 6) + 0.0
    key = f"{vid}|{lat:.6f}|{lon:.6f}".encode()
    return int.from_bytes(hashlib.sha256(key).digest(), "big")

 
def add_node(ring: list[dto.RingNode], node: dto.RingNode) -> list[dto.RingNode]:
    if any(e.vnode_id == node.vnode_id for e in ring):
        return ring                                  # already a member
    bisect.insort(ring, node, key=_node_key)
    return ring


def remove_node(ring: list[dto.RingNode], vnode_id: str) -> list[dto.RingNode]:
    vid = str(uuid.UUID(str(vnode_id)))
    ring[:] = [e for e in ring if e.vnode_id != vid]
    return ring


def neighbours(ring: list[dto.RingNode], my_id: str) -> tuple[dto.RingNode, dto.RingNode]:
    """Returns (predecessor, successor). With a single node, both are that node."""
    vid = str(uuid.UUID(str(my_id)))
    i = next(i for i, e in enumerate(ring) if e.vnode_id == vid)
    return ring[i - 1], ring[(i + 1) % len(ring)]


def _node_key(node: dto.RingNode) -> tuple[int, str]:
    return ring_position(node.vnode_id, node.lat, node.long), node.vnode_id
