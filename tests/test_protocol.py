import pytest

from protocol import dto
from protocol.framing import serialize, deserialize
from protocol.request import (
    DiscoverServerRequest,
    ForwardedClientRequest,
    LeaveServerNetworkRequest,
    MessageRecord,
    CreateMessageRequest,
    GetMessagesRequest,
    GetRoomsRequest,
    RegisterServerRequest,
    UpdateMessageRequest,
    DeleteMessageRequest,
)
from protocol.response import (
    DiscoverServerResponse,
    JoinServerNetworkResponse,
    MessageResponse,
    MessagesResponse,
    RoomsResponse,
    MessageEvent,
)


RECORD = MessageRecord(
    "msg1", "chat1", "alice", "Hello! Grüße 👋", 1, 1, event_sequence_num=42
)


@pytest.mark.parametrize(
    "message",
    [
        DiscoverServerRequest(),
        DiscoverServerResponse(True, "127.0.0.1", 5001),
        RECORD,
        CreateMessageRequest("r1", "chat1", "alice", "Hello! Grüße 👋"),
        GetMessagesRequest("r2", "chat1", 0),
        GetRoomsRequest("r6"),
        UpdateMessageRequest("r3", "msg1", "alice", "Edited"),
        DeleteMessageRequest("r4", "msg1", "alice"),
        MessageResponse("r1", True, RECORD),
        MessageResponse("r3", False, error="Message not found"),
        MessagesResponse("r2", True, 0, [RECORD]),
        MessagesResponse("r5", True, 0),
        RoomsResponse("r6", True, ["chat1", "chat2"]),
        RoomsResponse("r7", True),
        MessageEvent("created", RECORD),
        MessageEvent("updated", MessageRecord("msg1", "chat1", "alice", "Edited", 1, 2)),
        MessageEvent("deleted", MessageRecord("msg1", "chat1", "alice", "Edited", 1, 3, 3)),
        RegisterServerRequest("node-1", 10.0, 20.0, "127.0.0.1", 5001, epoch=3),
        LeaveServerNetworkRequest("node-1", epoch=4),
        JoinServerNetworkResponse(True, [dto.RingNode("node-1", 10.0, 20.0, "127.0.0.1", 5001)], epoch=3),
        ForwardedClientRequest(CreateMessageRequest("r1", "chat1", "alice", "Hello!")),
    ],
)
def test_message_roundtrip(message):
    data = serialize(message)
    restored = deserialize(data)

    assert type(restored) is type(message)
    assert restored == message


def test_frame_structure():
    data = serialize(
        CreateMessageRequest("r1", "chat1", "alice", "Hello!")
    )

    header, length, payload = data.split(b":", 2)

    assert header == b"Funkloch"
    assert int(length) == len(payload)


@pytest.mark.parametrize(
    "data, error",
    [
        (b"Wrong:3:abc", "Invalid frame header"),
        (b"Funkloch:3", "Missing frame length delimiter"),
        (b"Funkloch:abc:data", "Invalid frame length"),
        (b"Funkloch:5:abc", "Frame payload length does not match header"),
        (b"Funkloch:2:abc", "Frame payload length does not match header"),
    ],
)
def test_invalid_frame(data, error):
    with pytest.raises(ValueError, match=error):
        deserialize(data)
