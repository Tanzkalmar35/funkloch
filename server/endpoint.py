import contextlib
import logging
import socket
import struct
import sys
import time

from server import ring
from threading import Lock, Thread
from protocol import framing, request, response
from protocol.framing import recv_frame, serialize
from protocol import dto

DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 5000
DEFAULT_UDP_PORT = 5000
PEER_TIMEOUT = 2.0
HANDSHAKE_TIMEOUT = 5.0

# Requests whose successful reply is also broadcast as a message event.
_EVENT_KINDS = (
    (request.CreateMessageRequest, "created"),
    (request.UpdateMessageRequest, "updated"),
    (request.DeleteMessageRequest, "deleted"),
)

# One-shot requests from peer servers. They do not register as chat clients.
_SERVER_REQUEST_TYPES = (
    request.JoinServerNetworkRequest,
    request.RegisterServerRequest,
    request.LeaveServerNetworkRequest,
    request.ReplicateMessageRequest,
)


class ServerSocketEndpoint:
    def __init__(
        self,
        handle_req,
        host: str = DEFAULT_HOST,
        tcp_port: int = DEFAULT_PORT,
        udp_port: int = DEFAULT_UDP_PORT,
        handle_join=None,
    ):
        self.logger = logging.getLogger(__name__)
        self._running = False
        self._clients: dict[socket.socket, tuple[tuple[str, int], str]] = {}
        self._clients_lock = Lock()
        self._handle_req = handle_req
        self._handle_join = handle_join

        self._udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._udp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._udp.bind((host, udp_port))
        self._udp.settimeout(0.5)
        self.udp_port = self._udp.getsockname()[1]

        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._socket.bind((host, tcp_port))
        self._socket.settimeout(0.5)
        self._socket.listen()
        self.tcp_port = self._socket.getsockname()[1]
        self.address = self._socket.getsockname()

    def start(self):
        """
        Starts the actual event loop for the server
        """
        self._running = True

        self._discovery_thread = Thread(
            target=self._serve_discovery, daemon=True)
        self._serve_forever_thread = Thread(
            target=self._serve_forever, daemon=True)
        self._discovery_thread.start()
        self._serve_forever_thread.start()

    def setup(
        self,
        vnode_id: str,
        lat: float,
        long: float,
        host: str = "",
        port: int = 0,
        retries=5,
        timeout=2.0,
    ) -> list[dto.RingNode] | None:
        host = host or self.advertised_host()
        port = port or self.tcp_port
        msg = request.JoinServerNetworkRequest(vnode_id, lat, long, host, port)

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            for _ in range(retries):
                s.sendto(framing.serialize(msg), ("<broadcast>", self.udp_port))
                deadline = time.monotonic() + timeout

                while (left := deadline - time.monotonic()) > 0:
                    s.settimeout(left)
                    try:
                        data, _ = s.recvfrom(64 * 1024)
                        r = framing.deserialize(data)
                        if not isinstance(r, response.JoinServerNetworkResponse):
                            raise TypeError(
                                "Expected to receive JoinServerNetworkResponse, "
                                f"got {type(r).__name__}"
                            )
                        if not r.accepted:
                            raise ValueError(
                                "Server network not accepting this server's join request!")

                        self._node = dto.RingNode(
                            vnode_id, lat, long, host, port)
                        server_ring = ring.add_node(r.current_ring, self._node)
                        return server_ring
                    except socket.timeout:
                        break
                    except (ValueError, KeyError, TypeError):
                        continue
        return None

    def send(self, conn: socket.socket, data: bytes) -> bool:
        """
        Send a full frame; False if the connection is gone.

        :param conn: The connection to send the data to.
        :type conn: socket.socket
        :param data: The data to send.
        :type data: bytes
        :return: A flag indicating if the send was successful.
        :rtype: bool
        """
        try:
            conn.sendall(data)
        except OSError:
            return False

        return True

    def send_request(self, host: str, port: int, frame) -> response.Response | None:
        """Send one request to a peer server and return its reply."""
        try:
            with socket.create_connection((host, port), timeout=PEER_TIMEOUT) as conn:
                conn.settimeout(PEER_TIMEOUT)
                conn.sendall(serialize(frame))
                return recv_frame(conn)
        except Exception as exc:
            self.logger.warning(
                "peer request to %s:%s failed: %s", host, port, exc)
            return None

    def wait_for_thread_finish(self):
        if self._serve_forever_thread:
            self._serve_forever_thread.join()

    def _serve_forever(self):
        # Tcp event loop - accepting a connection and serving it
        self.logger.info("tcp: listening on %s:%s", *self.address)
        while self._running:
            try:
                conn, addr = self._socket.accept()
            except TimeoutError:
                continue
            except OSError as exc:
                if self._running:
                    self.logger.error("accept failed: %s", exc)
                break

            self.logger.debug("connection from %s:%s", *addr)
            thread = Thread(
                target=self._serve_client_connection, args=(
                    conn, addr), daemon=True
            )
            thread.start()

    def _serve_client_connection(self, conn: socket.socket, addr):
        """
        Handle one client connection

        :param conn: the connection to handle
        :param addr: the client connection to use
        """
        self._set_send_timeout(conn, 0.5)

        try:
            if not self._register(conn, addr):
                return

            while self._running:
                frame = recv_frame(conn)
                if frame is None or not isinstance(frame, request.REQUEST_TYPES):
                    break

                reply = self._handle_req(conn, frame)
                if reply is None:
                    # Fire-and-forget request: no reply frame is sent.
                    continue

                if not self.send(conn, serialize(reply)):
                    self.logger.warning("dropping %s:%s: send failed", *addr)
                    break

                event = self._event_for(frame, reply)
                if event is not None:
                    self._broadcast(event)
        except (OSError, EOFError, ValueError) as exc:
            self.logger.debug("connection %s:%s closed: %s", *addr, exc)
        finally:
            self._drop_client(conn)

    def _register(self, conn: socket.socket, addr) -> bool:
        """
        Require a `RegisterNewUserRequest` as the first frame and claim the nickname.

        :return: True if the nickname was registered and the client may proceed.
        """
        conn.settimeout(HANDSHAKE_TIMEOUT)
        try:
            frame = recv_frame(conn)
        except (OSError, ValueError) as exc:
            self.logger.debug("registration from %s:%s failed: %s", *addr, exc)
            return False
        finally:
            conn.settimeout(None)

        if isinstance(frame, _SERVER_REQUEST_TYPES):
            reply = self._handle_req(conn, frame)
            if reply is not None:
                self.send(conn, serialize(reply))
                event = self._event_for(frame, reply)
                if event is not None:
                    self._broadcast(event)
            return False

        if not isinstance(frame, request.RegisterNewUserRequest) or not frame.username.strip():
            self.send(conn, serialize(response.StatusResponse(False, "registration required")))
            return False

        username = frame.username.strip()
        with self._clients_lock:
            duplicate = any(name == username for _, name in self._clients.values())
            if not duplicate:
                self._clients[conn] = (addr, username)

        if duplicate:
            self.logger.info("rejecting %s:%s: nickname %r already online", *addr, username)
            self.send(conn, serialize(response.StatusResponse(False, f"nickname {username!r} is already online")))
            return False

        return self.send(conn, serialize(response.StatusResponse(True, "accepted")))

    def _set_send_timeout(self, conn, timeout_s: float):
        if sys.platform == "win32":
            timeout_value = max(1, round(timeout_s * 1000))
        else:
            timeout_us = int(timeout_s * 1_000_000)
            timeout_value = struct.pack(
                "@ll", timeout_us // 1_000_000, timeout_us % 1_000_000)
        conn.setsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, timeout_value)

    def _broadcast(self, event: response.MessageEvent):
        """
        Broadcast an event to all connected chat clients

        :param event: The event to broadcast
        :type event: response.MessageEvent
        """
        data = serialize(event)

        with self._clients_lock:
            clients = list(self._clients.items())

        for conn, (addr, _username) in clients:
            if not self.send(conn, data):
                self.logger.warning(
                    "dropping client %s:%s: send failed", *addr)
                self._drop_client(conn)

    def _drop_client(self, conn: socket.socket):
        """
        Disconnects a client

        :param conn: The client connection to disconnect
        :type conn: socket.socket
        """
        with self._clients_lock:
            self._clients.pop(conn, None)

        with contextlib.suppress(OSError):
            conn.shutdown(socket.SHUT_RDWR)
        with contextlib.suppress(OSError):
            conn.close()

    def _event_for(self, frame, reply) -> response.MessageEvent | None:
        """
        Parse the given frame into a MessageEvent.

        :param frame: The frame to parse.
        :type frame:
        :param reply: The reply format.
        :type reply:
        :return: The parsed frame if successful, otherwise None.
        :rtype: response.MessageEvent | None
        """
        if isinstance(frame, request.ReplicateMessageRequest):
            if isinstance(reply, response.StatusResponse) and reply.ok:
                return response.MessageEvent(frame.kind, frame.record)
            return None

        if not isinstance(reply, response.MessageResponse) or not reply.ok:
            return None
        if reply.message is None:
            return None

        for request_type, kind in _EVENT_KINDS:
            if isinstance(frame, request_type):
                return response.MessageEvent(kind, reply.message)

        return None

    def _serve_discovery(self):
        """
        Serves the udp server discovery endpoint.
        """
        self.logger.info("udp: listening on port: %s", self.udp_port)

        while self._running:
            try:
                data, peer = self._udp.recvfrom(64 * 1024)
            except TimeoutError:
                continue
            except OSError:
                break
            try:
                msg = framing.deserialize(data)
            except ValueError:
                self.logger.debug("malformed datagram from %s",
                                  peer)  # keep serving
                continue
            if isinstance(msg, request.DiscoverServerRequest):
                reply = response.DiscoverServerResponse(
                    True, self._advertised_host(peer), self.address[1])
                self._send_discovery_reply(reply, peer)
            elif isinstance(msg, request.JoinServerNetworkRequest):
                if self._handle_join is None:
                    self._send_discovery_reply(
                        response.JoinServerNetworkResponse(False, []), peer)
                    continue
                try:
                    reply = self._handle_join(msg)
                except (ValueError, KeyError, TypeError) as exc:
                    self.logger.warning(
                        "join request from %s failed: %s", peer, exc)
                    reply = response.JoinServerNetworkResponse(False, [])
                if reply is not None:
                    self._send_discovery_reply(reply, peer)

    def _send_discovery_reply(self, reply: response.Response, peer):
        try:
            self._udp.sendto(serialize(reply), peer)
        except OSError as exc:
            self.logger.warning(
                "discovery reply to %s failed: %s", peer, exc)

    def advertised_host(self, peer=("8.8.8.8", 80)) -> str:
        return self._advertised_host(peer)

    def _advertised_host(self, peer):
        """
        Returns this server's host information.
        """
        bound = self._udp.getsockname()[0]
        if bound not in ("0.0.0.0", "::", ""):
            return bound
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.connect(peer)  # route lookup only, sends nothing
                return probe.getsockname()[0]
        except OSError:
            return "127.0.0.1"

    def close(self):
        """
        Clean close of all running endpoint resources.
        """
        self._running = False

        with self._clients_lock:
            clients = list(self._clients)

        for conn in clients:
            self._drop_client(conn)

        self._socket.close()
        self._udp.close()
