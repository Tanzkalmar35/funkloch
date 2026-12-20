import time
import uuid

import pytest
from database import database_connection
from database.message_store import InMemoryMessageStore, SqliteMessageStore
from multicast.transport import InMemoryBus
from protocol import dto
from server import ring
from server.endpoint import ServerSocketEndpoint
from server.manager import ServerManager


@pytest.fixture(autouse=True)
def isolated_database_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(database_connection, "DATA_DIR", tmp_path / "data")


class TestServer:
    """Small test wrapper around the current server manager and endpoint."""

    def __init__(self, manager, endpoint):
        self.manager = manager
        self.endpoint = endpoint
        self.handler = manager
        self._send_timeout = 0.5

    @property
    def tcp_port(self):
        return self.endpoint.tcp_port

    @property
    def udp_port(self):
        return self.endpoint.udp_port

    @property
    def _clients(self):
        return self.endpoint._clients

    def close(self):
        self.manager.close()


@pytest.fixture
def server_factory(request):
    bus = InMemoryBus()

    def start_server(host="127.0.0.1"):
        store = InMemoryMessageStore()
        vnode_id = ring.normalize_id(str(uuid.uuid4()))
        vnode = dto.RingNode(vnode_id, 0.0, 0.0)
        manager = ServerManager(
            0,
            vnode,
            store,
            rom_transport=bus.create_transport(vnode_id),
            heartbeat_interval=0.05,
        )
        endpoint = ServerSocketEndpoint(
            manager.handle_incoming_request,
            host=host,
            tcp_port=0,
            udp_port=0,
            handle_join=manager.handle_join_request,
            auto_broadcast_events=False,
        )

        vnode.host = endpoint.advertised_host()
        vnode.port = endpoint.tcp_port
        manager.attach_endpoint(endpoint)
        endpoint.start()

        server = TestServer(manager, endpoint)
        request.addfinalizer(server.close)
        return server

    return start_server


@pytest.fixture
def server(server_factory):
    return server_factory()


@pytest.fixture
def client_factory(request, server):
    from client.main import Client

    def connect_client(username):
        client = Client(SqliteMessageStore(username, False), username)
        request.addfinalizer(client.stop)
        client._start_tcp_connection("127.0.0.1", server.tcp_port)
        return client

    return connect_client


@pytest.fixture
def alice(client_factory):
    return client_factory("alice")


@pytest.fixture
def bob(client_factory):
    return client_factory("bob")


@pytest.fixture
def charlie(client_factory):
    return client_factory("charlie")


@pytest.fixture
def wait_until():
    def wait(predicate, *, timeout=2.0, interval=0.01, pump=None):
        deadline = time.monotonic() + timeout
        while True:
            if pump is not None:
                pump()
            if predicate():
                return
            if time.monotonic() >= deadline:
                pytest.fail("Timed out waiting for condition")
            time.sleep(interval)

    return wait
