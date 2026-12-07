import logging
import socket
import time
from collections.abc import Callable

import pytest

from client.main import Client
from protocol import framing, request, response
from server.endpoint.endpoint import ServerSocketEndpoint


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


def test_offline_client_recovers_exact_missed_messages(
    server: ServerSocketEndpoint, alice: Client, bob: Client, wait_until: Callable, monkeypatch: pytest.MonkeyPatch
):
    alice_events = []
    bob_events = []
    alice.add_message_event_callback(alice_events.append)
    bob.add_message_event_callback(bob_events.append)
    wait_until(lambda: len(server._clients) == 2)

    first = alice.create_message("chat", "alice before disconnect")
    wait_until(lambda: len(alice_events) == 1 and len(bob_events) == 1)
    second = bob.create_message("chat", "bob before disconnect")
    wait_until(lambda: len(alice_events) == 2 and len(bob_events) == 2)

    initial_sequences = [first.event_sequence_num, second.event_sequence_num]
    assert all(
        earlier < later
        for earlier, later in zip(initial_sequences, initial_sequences[1:], strict=False)
    )
    bob.get_messages("chat")
    last_synced_sequence = max(initial_sequences)
    assert bob._last_known_event_sequence_num == last_synced_sequence

    bob.stop()
    wait_until(lambda: len(server._clients) == 1)

    missed = []
    for text in ("alice while bob is offline 1", "alice while bob is offline 2"):
        missed.append(alice.create_message("chat", text))
        wait_until(lambda: len(alice_events) == 2 + len(missed))

    captured_replies = []
    original_request = bob._request

    def capture_get_messages(frame):
        reply = original_request(frame)
        if isinstance(frame, request.GetMessagesRequest):
            captured_replies.append((frame.last_known_event_sequence_num, reply))
        return reply

    monkeypatch.setattr(bob, "_request", capture_get_messages)
    bob._start_tcp_connection("127.0.0.1", server.tcp_port)
    wait_until(lambda: len(server._clients) == 2)
    bob.get_messages("chat")

    assert len(captured_replies) == 1
    requested_after, reply = captured_replies[0]

    assert requested_after == last_synced_sequence
    assert reply.messages == missed
    assert reply.last_known_event_sequence_num == missed[-1].event_sequence_num

    all_sequences = [message.event_sequence_num for message in (first, second, *missed)]
    assert all(
        earlier < later for earlier, later in zip(all_sequences, all_sequences[1:], strict=False)
    )
    assert [event.message.event_sequence_num for event in alice_events] == all_sequences
    assert [event.message.event_sequence_num for event in bob_events] == initial_sequences

    alice.get_messages("chat")
    server_messages = {
        message.message_id: message
        for message in server.handler._db.get_messages("chat")
    }
    for client in (alice, bob):
        assert {
            message.message_id: message for message in client._db.get_messages("chat")
        } == server_messages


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
