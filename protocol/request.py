from dataclasses import dataclass


# --------------- Client-Server traffic

@dataclass
class MessageRecord:
    message_id: str
    chat_id: str
    origin_id: str
    msg: str
    created_at: int
    updated_at: int
    deleted_at: int | None = None
    event_sequence_num: int = 0  # TODO: 0?


@dataclass
class CreateMessageRequest:
    request_id: str
    chat_id: str
    origin_id: str
    msg: str


@dataclass
class GetMessagesRequest:
    request_id: str
    chat_id: str
    last_known_event_sequence_num: int  # TODO: Not used by server/store


@dataclass
class GetRoomsRequest:
    request_id: str


@dataclass
class UpdateMessageRequest:
    request_id: str
    message_id: str
    origin_id: str
    msg: str


@dataclass
class DiscoverServerRequest:
    lat: float = 0.0
    long: float = 0.0


@dataclass
class RegisterNewUserRequest:
    username: str


@dataclass
class DeleteMessageRequest:
    request_id: str
    message_id: str
    origin_id: str


# --------------- Server-Server traffic

@dataclass
class JoinServerNetworkRequest:
    vnode_id: str
    lat: float
    long: float


@dataclass
class RegisterServerRequest:
    new_node_id: str
    lat: float
    long: float


type Request = (
    CreateMessageRequest
    | GetMessagesRequest
    | GetRoomsRequest
    | UpdateMessageRequest
    | DiscoverServerRequest
    | RegisterNewUserRequest
    | DeleteMessageRequest
    | JoinServerNetworkRequest
    | RegisterServerRequest
)
