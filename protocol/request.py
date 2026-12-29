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
    host: str = ""
    port: int = 0


@dataclass
class RegisterServerRequest:
    vnode_id: str
    lat: float
    long: float
    host: str = ""
    port: int = 0
    epoch: int = 1


@dataclass
class LeaveServerNetworkRequest:
    vnode_id: str
    epoch: int = 1


@dataclass
class ReplicateMessageRequest:
    kind: str  # "created", "updated" or "deleted"
    record: MessageRecord


@dataclass
class ForwardedClientRequest:
    inner: (
        CreateMessageRequest
        | GetMessagesRequest
        | UpdateMessageRequest
        | DeleteMessageRequest
    )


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
    | LeaveServerNetworkRequest
    | ReplicateMessageRequest
    | ForwardedClientRequest
)

# Type aliases cannot be used with isinstance(). Use this tuple at runtime.
REQUEST_TYPES = (
    CreateMessageRequest,
    GetMessagesRequest,
    GetRoomsRequest,
    UpdateMessageRequest,
    DiscoverServerRequest,
    RegisterNewUserRequest,
    DeleteMessageRequest,
    JoinServerNetworkRequest,
    RegisterServerRequest,
    LeaveServerNetworkRequest,
    ReplicateMessageRequest,
    ForwardedClientRequest,
)
