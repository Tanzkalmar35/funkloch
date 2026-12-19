from dataclasses import dataclass


@dataclass
class RingNode:
    vnode_id: str
    lat: float
    long: float
    host: str = ""
    port: int = 0
