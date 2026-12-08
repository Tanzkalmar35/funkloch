import time

import pytest
from database import database_connection
from database.message_store import SqliteMessageStore


@pytest.fixture(autouse=True)
def isolated_database_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(database_connection, "DATA_DIR", tmp_path / "data")


@pytest.fixture
def server_factory(request):
    from server.main import ServerSocketEndpoint
    from database.message_store import InMemoryMessageStore

    def start_server(host="127.0.0.1"):
        server = ServerSocketEndpoint(
            InMemoryMessageStore(), host=host, udp_port=0, tcp_port=0
        )
        request.addfinalizer(server.close)
        server.start()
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
