import logging
import socket
import time
import uuid

import pytest

from client.main import Client
from database.message_store import InMemoryMessageStore
from protocol import dto, framing, request, response
from server import ring
from server.endpoint import ServerSocketEndpoint
from server.manager import ServerManager


@pytest.fixture(autouse=True)
def quiet_logging():
    previous_level = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        yield
    finally:
        logging.disable(previous_level)


class RunningServer:
    def __init__(self, manager, endpoint, store, vnode):
        self.manager = manager
        self.endpoint = endpoint
        self.store = store
        self.vnode = vnode

    @property
    def port(self):
        return self.endpoint.tcp_port

    @property
    def udp_port(self):
        return self.endpoint.udp_port


@pytest.fixture
def server_factory():
    running = []

    def start(lat=0.0, long=0.0):
        vnode_id = str(uuid.uuid4())
        vnode = dto.RingNode(vnode_id, lat, long)
        store = InMemoryMessageStore()
        manager = ServerManager(0, vnode, store)
        endpoint = ServerSocketEndpoint(
            manager.handle_incoming_request,
            "127.0.0.1",
            0,
            0,
            handle_join=manager.handle_join_request,
        )

        vnode.vnode_id = ring.normalize_id(vnode_id)
        vnode.host = "127.0.0.1"
        vnode.port = endpoint.tcp_port
        manager._endpoint = endpoint
        manager._ring = ring.add_node([], vnode)
        endpoint.start()

        server = RunningServer(manager, endpoint, store, vnode)
        running.append(server)
        return server

    yield start

    for server in reversed(running):
        server.endpoint.close()


def wait_until(predicate, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    pytest.fail("Timed out waiting for condition")


def udp_request(server, frame):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
        udp.bind(("127.0.0.1", 0))
        udp.settimeout(2.0)
        udp.sendto(framing.serialize(frame), ("127.0.0.1", server.udp_port))
        data, _ = udp.recvfrom(64 * 1024)
    return framing.deserialize(data)


def register(conn):
    conn.sendall(
        framing.serialize(request.RegisterNewUserRequest(f"raw-{uuid.uuid4().hex}"))
    )
    reply = framing.recv_frame(conn)
    assert isinstance(reply, response.StatusResponse)
    assert reply.ok


def tcp_request(server, frame):
    with socket.create_connection(("127.0.0.1", server.port), timeout=2.0) as conn:
        conn.settimeout(2.0)
        register(conn)
        conn.sendall(framing.serialize(frame))
        return framing.recv_frame(conn)


def join_servers(host, joining):
    join = request.JoinServerNetworkRequest(
        joining.vnode.vnode_id,
        joining.vnode.lat,
        joining.vnode.long,
        joining.vnode.host,
        joining.vnode.port,
    )
    reply = udp_request(host, join)
    assert isinstance(reply, response.JoinServerNetworkResponse)
    assert reply.accepted
    joining.manager._ring = ring.add_node(reply.current_ring, joining.vnode)
    return reply


def test_ring_positions_membership_and_neighbours():
    first = str(uuid.uuid4())
    second = str(uuid.uuid4())
    third = str(uuid.uuid4())

    assert ring.normalize_id(first.upper()) == first
    assert ring.ring_position(first, 10.0, 20.0) == ring.ring_position(first, 10.0, 20.0)
    assert ring.ring_position(first, 10.0, 20.0) != ring.ring_position(second, 10.0, 20.0)

    with pytest.raises(ValueError, match="invalid coordinates"):
        ring.ring_position(first, 91.0, 0.0)

    nodes = [
        dto.RingNode(first, 10.0, 20.0, "host-a", 5001),
        dto.RingNode(second, 11.0, 21.0, "host-b", 5002),
        dto.RingNode(third, 12.0, 22.0, "host-c", 5003),
    ]

    members = []
    for node in nodes:
        ring.add_node(members, node)
        ring.add_node(members, node)  # Duplicate joins must not add a second copy.

    assert len(members) == 3
    positions = [ring.ring_position(n.vnode_id, n.lat, n.long) for n in members]
    assert positions == sorted(positions)

    predecessor, successor = ring.neighbours(members, first)
    index = next(i for i, node in enumerate(members) if node.vnode_id == first)
    assert predecessor == members[index - 1]
    assert successor == members[(index + 1) % len(members)]

    ring.remove_node(members, first)
    assert all(node.vnode_id != first for node in members)
    with pytest.raises(ValueError, match="not in the ring"):
        ring.neighbours(members, first)

    assert ring.owner_for_key([], "chat") is None
    assert ring.owner_for_key(members, "chat") in members


def test_udp_discovery_and_join(server_factory):
    host = server_factory()
    joining = server_factory()

    discovery = udp_request(host, request.DiscoverServerRequest())
    assert isinstance(discovery, response.DiscoverServerResponse)
    assert discovery.ok
    assert discovery.remote_addr == "127.0.0.1"
    assert discovery.port == host.port

    reply = join_servers(host, joining)
    assert {node.vnode_id for node in reply.current_ring} == {
        host.vnode.vnode_id,
        joining.vnode.vnode_id,
    }
    assert {node.vnode_id for node in host.manager._ring} == {
        host.vnode.vnode_id,
        joining.vnode.vnode_id,
    }


def test_message_crud_replicates_to_peer_and_leave_updates_ring(server_factory):
    first = server_factory()
    second = server_factory()
    join_servers(first, second)

    created = tcp_request(
        first,
        request.CreateMessageRequest("r1", "chat", "alice", "hello"),
    )
    assert isinstance(created, response.MessageResponse)
    assert created.ok
    assert created.message is not None
    assert created.message.msg == "hello"
    assert [m.msg for m in second.store.get_messages("chat")] == ["hello"]

    updated = tcp_request(
        second,
        request.UpdateMessageRequest("r2", created.message.message_id, "alice", "edited"),
    )
    assert isinstance(updated, response.MessageResponse)
    assert updated.ok
    assert [m.msg for m in first.store.get_messages("chat")] == ["edited"]

    deleted = tcp_request(
        first,
        request.DeleteMessageRequest("r3", created.message.message_id, "alice"),
    )
    assert isinstance(deleted, response.MessageResponse)
    assert deleted.ok
    assert first.store.get_messages("chat") == []
    assert second.store.get_messages("chat") == []

    second.manager._notify_leave()
    assert [node.vnode_id for node in first.manager._ring] == [first.vnode.vnode_id]


def test_client_flow_with_two_servers(server_factory):
    first = server_factory()
    second = server_factory()
    join_servers(first, second)

    alice = Client(InMemoryMessageStore(), "alice")
    bob = Client(InMemoryMessageStore(), "bob")
    bob_events = []
    bob.add_message_event_callback(bob_events.append)

    try:
        alice._start_tcp_connection("127.0.0.1", first.port)
        bob._start_tcp_connection("127.0.0.1", second.port)
        wait_until(lambda: len(first.endpoint._clients) == 1)
        wait_until(lambda: len(second.endpoint._clients) == 1)

        created = alice.create_message("chat", "hello")
        wait_until(lambda: len(bob_events) >= 1)
        assert bob_events[0].kind == "created"
        assert bob.get_messages("chat") == [created]

        updated = alice.update_message(created.message_id, "edited")
        wait_until(lambda: len(bob_events) >= 2)
        assert bob_events[1].kind == "updated"
        assert bob.get_messages("chat") == [updated]

        deleted = alice.delete_message(created.message_id)
        wait_until(lambda: len(bob_events) >= 3)
        assert bob_events[2].kind == "deleted"
        assert bob.get_messages("chat") == []
        assert deleted.deleted_at is not None
    finally:
        alice.stop()
        bob.stop()


def test_clients_on_both_servers_receive_events(server_factory):
    first = server_factory()
    second = server_factory()
    join_servers(first, second)

    with socket.create_connection(("127.0.0.1", first.port), timeout=2.0) as client_a, socket.create_connection(
        ("127.0.0.1", second.port), timeout=2.0
    ) as client_b:
        client_a.settimeout(2.0)
        client_b.settimeout(2.0)
        register(client_a)
        register(client_b)
        wait_until(lambda: len(first.endpoint._clients) == 1)
        wait_until(lambda: len(second.endpoint._clients) == 1)

        client_a.sendall(
            framing.serialize(request.CreateMessageRequest("r1", "chat", "alice", "hello"))
        )

        reply = framing.recv_frame(client_a)
        assert isinstance(reply, response.MessageResponse)
        assert reply.ok

        event_a = framing.recv_frame(client_a)
        event_b = framing.recv_frame(client_b)
        assert isinstance(event_a, response.MessageEvent)
        assert isinstance(event_b, response.MessageEvent)
        assert event_a.kind == "created"
        assert event_b.kind == "created"
        assert event_a.message.msg == "hello"
        assert event_b.message.message_id == event_a.message.message_id
