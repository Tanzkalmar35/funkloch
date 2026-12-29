from dataclasses import dataclass, field
from protocol.request import MessageRecord
from protocol import dto


# --------------- Client-Server traffic

@dataclass
class StatusResponse:
    ok: bool
    msg: str


@dataclass
class DiscoverServerResponse:
    ok: bool
    remote_addr: str
    port: int


@dataclass
class MessageResponse:
    request_id: str
    ok: bool
    message: MessageRecord | None = None
    error: str | None = None


@dataclass
class MessagesResponse:
    request_id: str
    ok: bool
    last_known_event_sequence_num: int  # TODO: Not used by server/store
    messages: list[MessageRecord] = field(default_factory=list)
    error: str | None = None


@dataclass
class MessageEvent:
    kind: str
    message: MessageRecord


# --------------- Server-Server traffic

@dataclass
class JoinServerNetworkResponse:
    accepted: bool
    current_ring: list[dto.RingNode]
    epoch: int = 1


@dataclass
class RoomsResponse:
    request_id: str
    ok: bool
    rooms: list[str] = field(default_factory=list)


type Response = (
    StatusResponse
    | DiscoverServerResponse
    | MessageResponse
    | MessagesResponse
    | MessageEvent
    | JoinServerNetworkResponse
    | RoomsResponse
)
