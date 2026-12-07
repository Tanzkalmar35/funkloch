import socket

import pytest

from protocol import framing, request


@pytest.fixture
def socket_pair():
    sender, receiver = socket.socketpair()
    with sender, receiver:
        sender.settimeout(2)
        receiver.settimeout(2)
        yield sender, receiver


def test_recv_frame_handles_fragmentation(socket_pair):
    sender, receiver = socket_pair
    frame = request.CreateMessageRequest("r1", "chat", "user", "hello")
    data = framing.serialize(frame)

    for start in range(0, len(data), 3):
        sender.sendall(data[start : start + 3])

    assert framing.recv_frame(receiver) == frame


def test_recv_frame_handles_large_payload(socket_pair):
    sender, receiver = socket_pair
    frame = request.CreateMessageRequest("r1", "chat", "user", "x" * 5000)

    sender.sendall(framing.serialize(frame))

    assert framing.recv_frame(receiver) == frame


def test_recv_frame_handles_concatenation(socket_pair):
    sender, receiver = socket_pair
    frames = [
        request.CreateMessageRequest("r1", "chat", "user", "one"),
        request.GetMessagesRequest("r2", "chat", 0),
    ]

    sender.sendall(b"".join(framing.serialize(frame) for frame in frames))

    assert [framing.recv_frame(receiver) for _ in frames] == frames


def test_recv_frame_rejects_oversized_frame(socket_pair):
    sender, receiver = socket_pair
    sender.sendall(
        framing.HEADER + str(framing.MAX_FRAME_SIZE + 1).encode("ascii") + b":"
    )

    with pytest.raises(ValueError, match="Frame too large"):
        framing.recv_frame(receiver)


def test_recv_frame_rejects_invalid_header(socket_pair):
    sender, receiver = socket_pair
    sender.sendall(b"NotFunkloch:1:x")

    with pytest.raises(ValueError, match="Invalid frame header"):
        framing.recv_frame(receiver)
