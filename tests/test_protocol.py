import pytest

from protocol.framing import serialize, deserialize
from protocol.request import (
    Heartbeat,
    ChatMessage,
    JoinGroupRequest,
    LeaveGroupRequest,
    DiscoverServerRequest,
    RegisterNewUserRequest,
)
from protocol.response import (
    StatusResponse,
    DiscoverServerResponse,
    RegisterNewUserResponse,
)


@pytest.mark.parametrize(
    "message",
    [
        Heartbeat(ok=True),
        ChatMessage("chat1", "alice", "Hello! Grüße 👋"),
        JoinGroupRequest("chat1", "alice"),
        LeaveGroupRequest("chat1", "alice"),
        DiscoverServerRequest("48.7", "9.0"),
        RegisterNewUserRequest("Alice"),
        StatusResponse(True, "OK"),
        DiscoverServerResponse(True, "127.0.0.1", 5001),
        RegisterNewUserResponse("user1"),
    ],
)
def test_message_roundtrip(message):
    # Convert the message to bytes and back.
    data = serialize(message)
    restored = deserialize(data)

    assert restored == message


def test_frame_structure():
    data = serialize(ChatMessage("chat1", "alice", "Hello!"))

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
    # Invalid network data must be rejected.
    with pytest.raises(ValueError, match=error):
        deserialize(data)
