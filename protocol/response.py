from dataclasses import dataclass, field
from protocol.request import MessageRecord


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


@dataclass
class RoomsResponse:
    request_id: str
    ok: bool
    rooms: list[str] = field(default_factory=list)


type Response = StatusResponse | DiscoverServerResponse | MessageResponse | MessagesResponse | RoomsResponse | MessageEvent
