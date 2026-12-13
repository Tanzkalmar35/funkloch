import socket

import pytest

from protocol import framing, request, response


def test_duplicate_online_nickname_rejected(alice, client_factory):
    with pytest.raises(ConnectionError, match="already online"):
        client_factory("alice")

    assert alice.create_message("chat", "still works").origin_id == "alice"


def test_nickname_released_after_disconnect(server, alice, client_factory, wait_until):
    alice.stop()
    wait_until(lambda: len(server._clients) == 0)

    again = client_factory("alice")

    assert again.create_message("chat", "back").origin_id == "alice"


def test_first_frame_must_be_registration(server):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as raw:
        raw.settimeout(2)
        raw.connect(("127.0.0.1", server.tcp_port))
        raw.sendall(
            framing.serialize(
                request.CreateMessageRequest("r1", "chat", "eve", "hi")
            )
        )

        reply = framing.recv_frame(raw)

    assert isinstance(reply, response.StatusResponse)
    assert reply.ok is False
    assert not server._clients
