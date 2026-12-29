from dataclasses import dataclass
import pickle
from typing import Any

HEADER = b"FunklochMC:"
MAX_PACKET_SIZE = 60 * 1024


@dataclass
class MulticastData:
    epoch: int
    group_id: str
    seq: int
    sender_id: str
    payload: Any


@dataclass
class MulticastNack:
    epoch: int
    group_id: str
    requester_id: str
    from_seq: int
    to_seq: int


@dataclass
class MulticastAck:
    epoch: int
    group_id: str
    sender_id: str
    delivered_seq: int


@dataclass
class MulticastHeartbeat:
    epoch: int
    sender_id: str
    # Maps group_id -> (latest_sent_seq, delivered_seq)
    group_seqs: dict[str, tuple[int, int]]


type MulticastPacket = (
    MulticastData | MulticastNack | MulticastAck | MulticastHeartbeat
)


def encode_packet(packet: MulticastPacket) -> bytes:
    payload = pickle.dumps(packet)
    data = HEADER + payload
    if len(data) > MAX_PACKET_SIZE:
        raise ValueError("Multicast packet exceeds UDP size limit")
    return data


def decode_packet(data: bytes) -> MulticastPacket:
    if not data.startswith(HEADER):
        raise ValueError("Invalid multicast packet header")
    return pickle.loads(data[len(HEADER) :])
