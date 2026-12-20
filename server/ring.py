import hashlib
import threading
import uuid
from dataclasses import replace

from protocol import dto


ring_lock = threading.RLock()


def normalize_id(vnode_id) -> str:
    """Return the one UUID text form used for comparisons and hashing."""
    return str(uuid.UUID(str(vnode_id)))


def ring_position(vnode_id: str, lat: float, lon: float) -> int:
    vnode_id = normalize_id(vnode_id)
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ValueError("invalid coordinates")
    lat = round(lat, 6) + 0.0                    # + 0.0 turns -0.0 into 0.0
    lon = round(lon, 6) + 0.0
    key = f"{vnode_id}|{lat:.6f}|{lon:.6f}".encode()
    return int.from_bytes(hashlib.sha256(key).digest(), "big")


def add_node(ring: list[dto.RingNode], node: dto.RingNode) -> list[dto.RingNode]:
    with ring_lock:
        vnode_id = normalize_id(node.vnode_id)
        if str(node.vnode_id) != vnode_id:
            node = replace(node, vnode_id=vnode_id)
        if any(normalize_id(e.vnode_id) == vnode_id for e in ring):
            return ring
        ring.append(node)
        ring.sort(key=_node_key)
        return ring


def remove_node(ring: list[dto.RingNode], vnode_id: str) -> list[dto.RingNode]:
    with ring_lock:
        vnode_id = normalize_id(vnode_id)
        ring[:] = [e for e in ring if normalize_id(e.vnode_id) != vnode_id]
        return ring


def neighbours(ring: list[dto.RingNode], my_id: str) -> tuple[dto.RingNode, dto.RingNode]:
    """Returns (predecessor, successor). With a single node, both are that node."""
    with ring_lock:
        vnode_id = normalize_id(my_id)
        i = next(
            (i for i, e in enumerate(ring) if normalize_id(e.vnode_id) == vnode_id),
            None,
        )
        if i is None:
            raise ValueError(f"node {vnode_id} is not in the ring")
        return ring[i - 1], ring[(i + 1) % len(ring)]


def owner_for_key(ring: list[dto.RingNode], key: str) -> dto.RingNode | None:
    """Return the first node at or after the key position, wrapping at the end."""
    with ring_lock:
        if not ring:
            return None
        key_pos = int.from_bytes(hashlib.sha256(str(key).encode()).digest(), "big")
        for node in ring:
            if ring_position(node.vnode_id, node.lat, node.long) >= key_pos:
                return node
        return ring[0]


def _node_key(node: dto.RingNode) -> tuple[int, str]:
    vnode_id = normalize_id(node.vnode_id)
    return ring_position(vnode_id, node.lat, node.long), vnode_id
