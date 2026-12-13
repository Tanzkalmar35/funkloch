import logging
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from collections.abc import Callable
from threading import Barrier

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
        stalled.sendall(framing.serialize(request.RegisterNewUserRequest("stalled")))
        registration = framing.recv_frame(stalled)
        assert isinstance(registration, response.StatusResponse) and registration.ok
        wait_until(lambda: len(server._clients) == 3)

        alice.create_message("chat", "x" * (8 * 1024 * 1024))

        started = time.monotonic()
        reply = alice.create_message("chat", "still alive")
        elapsed = time.monotonic() - started

        assert reply.msg == "still alive"
        assert elapsed < 3
        wait_until(lambda: len(bob_events) >= 2)
        wait_until(lambda: len(server._clients) == 2)


def test_offline_client_recovers_exact_missed_messages_minimal(
    server: ServerSocketEndpoint, alice: Client, bob: Client, wait_until: Callable[..., Client], monkeypatch: pytest.MonkeyPatch
):
    """
    Check one chat on one server.
    - Alice and Bob write messages. Sequence nubmbers are strictly increasing.
    - Bob disconnects, Alice sends two more messages.
    - Bob reconnects, and receives the exact missed messages.
    - Wait for all send, join and leave events to complete before testing to check minimal functionality
    """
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
    assert bob._last_known_event_sequence_num["chat"] == last_synced_sequence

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


def test_get_rooms_lists_all_chats(alice: Client, bob: Client):
    alice.create_message("chat-a", "one")
    bob.create_message("chat-b", "two")

    assert alice.get_rooms() == ["chat-a", "chat-b"]


def test_get_messages_cursor_does_not_skip_other_chats(alice: Client, bob: Client):
    """
    Test: A chat-scoped sync cannot permanently skip another chat’s messages.
    If the client doesn't distinguish it's sync-counters (local seq numbers) between chats, the following scenario might occur:
    - Chat A (sequence = 1) Chat B (sequence = 2), client knows sequence = 1.
    - Syncing A advances the client’s cursor to 2.
    - Syncing B afterward asks for records after 2 and misses its sequence-2 message.
    """

    first = alice.create_message("chat-a", "one")
    second = bob.create_message("chat-b", "two")

    assert alice.get_messages("chat-a") == [first]
    assert alice.get_messages("chat-b") == [second]


# BUG: test_concurrent_edits_from_same_revision_conflict allowed?
@pytest.mark.skip("Discuss if this is a bug or allowed.")
def test_concurrent_edits_from_same_revision_conflict(alice: Client, client_factory: Callable[..., Client]):
    """
    Concurrent edits are serialized, but can still overwrite each other.
    The lock protects sequence allocation and Store writes, but update_message updates unconditionally.
    Two edits based on the same old message can both succeed
    """
    second_alice = client_factory("alice")
    message = alice.create_message("chat", "original")
    assert second_alice.get_messages("chat") == [message]

    barrier = Barrier(2)

    def edit(client, text):
        barrier.wait(timeout=2)
        try:
            return client.update_message(message.message_id, text)
        except RuntimeError as exc:
            return exc

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(
            executor.map(
                edit,
                (alice, second_alice),
                ("edit from client one", "edit from client two"),
            )
        )

    assert sum(isinstance(outcome, request.MessageRecord) for outcome in outcomes) == 1
    assert sum(isinstance(outcome, RuntimeError) for outcome in outcomes) == 1


def test_offline_client_recovers_exact_missed_messages_extensive(
    server: ServerSocketEndpoint,
    alice: Client,
    bob: Client,
    charlie: Client,
    wait_until: Callable[..., Client],
):
    wait_until(lambda: len(server._clients) == 3)

    # TODO: make charlie more aggressive, let him keep sending a lot in a loop in a separate thread.

    def send(message: tuple[Client, str, str]) -> request.MessageRecord:
        client, chat_id, text = message
        return client.create_message(chat_id, text)

    def send_in_parallel(
        messages: list[tuple[Client, str, str]],
    ) -> list[request.MessageRecord]:
        with ThreadPoolExecutor(max_workers=len(messages)) as executor:
            return list(executor.map(send, messages))

    send_in_parallel(
        [
            (alice, "chat-a", "alice initial"),
            (bob, "chat-a", "bob initial"),
            (bob, "chat-b", "bob initial"),
            (charlie, "chat-b", "charlie initial"),
        ]
    )

    for client, chat_id in (
        (alice, "chat-a"),
        (bob, "chat-a"),
        (bob, "chat-b"),
        (charlie, "chat-b"),
    ):
        client.get_messages(chat_id)

    alice.stop()
    wait_until(lambda: len(server._clients) == 2)

    send_in_parallel(
        [
            (bob, "chat-a", "bob while alice is offline"),
            (bob, "chat-b", "bob while alice is offline"),
            (charlie, "chat-b", "charlie while alice is offline"),
        ]
    )

    bob.stop()
    wait_until(lambda: len(server._clients) == 1)
    charlie.create_message("chat-b", "charlie while alice and bob are offline")

    alice._start_tcp_connection("127.0.0.1", server.tcp_port)
    bob._start_tcp_connection("127.0.0.1", server.tcp_port)
    wait_until(lambda: len(server._clients) == 3)

    server_chat_a = {
        message.message_id: message
        for message in server.handler._db.get_messages("chat-a")
    }
    server_chat_b = {
        message.message_id: message
        for message in server.handler._db.get_messages("chat-b")
    }

    def synced_messages(client: Client, chat_id: str) -> dict[str, request.MessageRecord]:
        return {
            message.message_id: message
            for message in client.get_messages(chat_id)
        }

    assert synced_messages(alice, "chat-a") == server_chat_a
    assert synced_messages(bob, "chat-a") == server_chat_a
    assert synced_messages(bob, "chat-b") == server_chat_b
    assert synced_messages(charlie, "chat-b") == server_chat_b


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
