import logging
import socket
import time

import pytest

from protocol import framing, request, response


@pytest.fixture(autouse=True)
def quiet_logging():
    previous_level = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        yield
    finally:
        logging.disable(previous_level)


@pytest.fixture
def bob_events(bob):
    events = []
    bob.add_message_event_callback(events.append)
    return events


def test_crud_flow_and_events(alice, bob, bob_events, wait_until):
    created = alice.create_message("chat", "hello")

    assert created.origin_id == "alice"
    assert created.msg == "hello"
    assert created.deleted_at is None

    wait_until(lambda: len(bob_events) >= 1)
    assert bob_events[0].kind == "created"
    assert bob_events[0].message.message_id == created.message_id
    assert [message.message_id for message in alice.get_messages("chat")] == [
        created.message_id
    ]

    with pytest.raises(RuntimeError, match="not found or not owned"):
        bob.update_message(created.message_id, "hacked")

    updated = alice.update_message(created.message_id, "bye")
    assert updated.msg == "bye"
    wait_until(lambda: len(bob_events) >= 2)
    assert bob_events[1].kind == "updated"
    assert bob_events[1].message.msg == "bye"

    deleted = alice.delete_message(created.message_id)
    assert deleted.deleted_at is not None
    assert alice.get_messages("chat") == []
    wait_until(lambda: len(bob_events) >= 3)
    assert bob_events[2].kind == "deleted"


def test_slow_client_does_not_block_other_clients(
    server, alice, bob_events, wait_until
):
    server._send_timeout = 0.5

    # Connect a client that never reads incoming messages.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as stalled:
        stalled.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        stalled.settimeout(2)
        stalled.connect(("127.0.0.1", server.tcp_port))
        wait_until(lambda: len(server._clients) == 3)

        alice.create_message("chat", "x" * (8 * 1024 * 1024))

        started = time.monotonic()
        reply = alice.create_message("chat", "still alive")
        elapsed = time.monotonic() - started

        assert reply.msg == "still alive"
        assert elapsed < 3
        wait_until(lambda: len(bob_events) >= 2)
        wait_until(lambda: len(server._clients) == 2)


def test_get_messages_filters_chat_and_deleted(alice):
    first = alice.create_message("chat-a", "one")
    second = alice.create_message("chat-b", "two")

    assert [message.message_id for message in alice.get_messages("chat-a")] == [
        first.message_id
    ]
    assert [message.message_id for message in alice.get_messages("chat-b")] == [
        second.message_id
    ]

    alice.delete_message(first.message_id)
    assert alice.get_messages("chat-a") == []


@pytest.mark.parametrize("host", ["127.0.0.1", "0.0.0.0"])
def test_discovery_advertises_reachable_address(server_factory, host):
    server = server_factory(host=host)

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
        udp.bind(("127.0.0.1", 0))
        udp.settimeout(2)
        udp.sendto(
            framing.serialize(request.DiscoverServerRequest()),
            ("127.0.0.1", server.udp_port),
        )
        data, _ = udp.recvfrom(1024)

    discovery: response.DiscoverServerResponse = framing.deserialize(data)  # type: ignore
    assert discovery.ok
    assert discovery.remote_addr == "127.0.0.1"
    assert discovery.port == server.tcp_port
