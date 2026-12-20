import contextlib
import logging
import os
import socket
import uuid
from collections.abc import Callable
from queue import Empty, Queue
from threading import Lock, Thread
from typing import Any

from database.message_store import MessageStore, SqliteMessageStore
from protocol import framing, request, response

REQUEST_TIMEOUT = 5.0


def _set_logging_format():
    logging.basicConfig(format="[%(levelname)-.1s] %(name)s: %(message)s", level=logging.DEBUG)


class Client:
    def __init__(self, store: MessageStore, username: str):
        my_host = socket.gethostname()
        my_ip = socket.gethostbyname(my_host)

        self.logger = logging.getLogger(f"Client_{os.getpid()} ({my_ip})")
        self.logger.setLevel(logging.DEBUG)

        self.username = username

        self.client_tcp_socket: socket.socket | None = None

        self.on_message_event_callback: Callable[[response.MessageEvent], None] | None = None

        self._db = store
        self._pending: dict[str, Queue] = {}
        self._pending_lock = Lock()
        self._send_lock = Lock()

        self._last_known_event_sequence_num: dict[str, int] = {}
        self._cursor_lock = Lock()

    def _discover_server(self, broadcast_ip: str, discovery_port: int, timeout_s: float) -> response.DiscoverServerResponse:
        BUFFER_SIZE = 1024

        self.logger.info(f"Broadcasting server discovery {broadcast_ip}:{discovery_port} (timeout = {timeout_s} s)")

        discovery_message = framing.serialize(request.DiscoverServerRequest())

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as broadcast_socket:
            broadcast_socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            broadcast_socket.settimeout(timeout_s)

            broadcast_socket.sendto(discovery_message, (broadcast_ip, discovery_port))

            try:
                while True:
                    data, (server_ip, server_port) = broadcast_socket.recvfrom(BUFFER_SIZE)

                    try:
                        discovery_response = framing.deserialize(data)
                        if isinstance(discovery_response, response.DiscoverServerResponse):
                            self.logger.debug(
                                f"Broadcast response from {server_ip}:{server_port}: "
                                f"{discovery_response.remote_addr}:{discovery_response.port}: "
                                f"{'OK' if discovery_response.ok else 'NOK'}"
                            )
                            return discovery_response
                        else:
                            raise ValueError()
                    except ValueError:
                        self.logger.debug(f"Unrecognized response during discovery from {server_ip}:{server_port}")

            except TimeoutError:
                self.logger.debug("Timeout for broadcast response.")
                return response.DiscoverServerResponse(False, "", 0)

    def _handle_received_frame(self, frame):
        if isinstance(frame, response.MessageEvent):
            self._db.create_or_replace_message_record(frame.message)
            if self.on_message_event_callback is not None:
                self.on_message_event_callback(frame)
        elif isinstance(frame, (response.MessageResponse, response.MessagesResponse, response.RoomsResponse)):
            with self._pending_lock:
                pending = self._pending.get(frame.request_id)
            if pending is not None:
                pending.put(frame)
            else:
                self.logger.warning(f"Unexpected response: {frame}")
        else:
            self.logger.warning(f"Frame handling not implemented for {frame}.")

    def _receive_loop(self):
        assert self.client_tcp_socket is not None, "Socket not initialized. No TCP connection established."

        while True:
            try:
                frame = framing.recv_frame(self.client_tcp_socket)
            except Exception as e:
                self.logger.error(f"Receive-loop stopped: {e}")  # TODO: propagate error
                break

            try:
                self.logger.info(f"Server Response: {frame}")
                self._handle_received_frame(frame)
            except Exception as e:
                self.logger.error(f"Unexpected failure in receive-loop: {e}")  # TODO: propagate error

    def _send_frame(self, frame: Any):
        assert self.client_tcp_socket is not None, "Socket not initialized. No TCP connection established."
        with self._send_lock:
            self.client_tcp_socket.sendall(framing.serialize(frame))

    def _request(self, frame: Any) -> Any:
        request_id = uuid.uuid4().hex
        frame.request_id = request_id
        reply: Queue = Queue()

        with self._pending_lock:
            self._pending[request_id] = reply

        try:
            self._send_frame(frame)
            try:
                return reply.get(timeout=REQUEST_TIMEOUT)
            except Empty as exc:
                raise TimeoutError(f"Request {request_id} timed out") from exc
        finally:
            with self._pending_lock:
                self._pending.pop(request_id, None)

    def _request_message(self, frame: Any) -> request.MessageRecord:
        reply = self._request(frame)
        if not reply.ok or reply.message is None:
            raise RuntimeError(reply.error or f"{type(frame).__name__} failed")
        return reply.message

    def create_message(self, chat_id: str, message: str) -> request.MessageRecord:
        reply = self._request_message(
            request.CreateMessageRequest("", chat_id, self.username, message)
        )
        self._db.create_or_replace_message_record(reply)
        return reply

    def get_messages(self, chat_id: str) -> list[request.MessageRecord]:
        with self._cursor_lock:
            last_known_event_sequence_num = self._last_known_event_sequence_num.get(chat_id, 0)
        reply: response.MessagesResponse = self._request(
            request.GetMessagesRequest("", chat_id, last_known_event_sequence_num)
        )
        if not reply.ok:
             raise RuntimeError(reply.error or "get_messages failed")
        # TODO: does this need to be locked (mutex)?
        for message in reply.messages:
            self._db.create_or_replace_message_record(message)
        with self._cursor_lock:
            self._last_known_event_sequence_num[chat_id] = max(
                self._last_known_event_sequence_num.get(chat_id, 0),
                reply.last_known_event_sequence_num,
            )
        return self._db.get_messages(chat_id)

    def get_rooms(self) -> list[str]:
        reply: response.RoomsResponse = self._request(request.GetRoomsRequest(""))
        if not reply.ok:
            raise RuntimeError("get_rooms failed")
        return reply.rooms

    def update_message(self, message_id: str, message: str) -> request.MessageRecord:
        reply = self._request_message(
            request.UpdateMessageRequest("", message_id, self.username, message)
        )
        self._db.create_or_replace_message_record(reply)
        return reply

    def delete_message(self, message_id: str) -> request.MessageRecord:
        reply = self._request_message(
            request.DeleteMessageRequest("", message_id, self.username)
        )
        self._db.create_or_replace_message_record(reply)
        return reply

    def add_message_event_callback(self, on_event: Callable[[response.MessageEvent], None]):
        """Add a function to be called after a message is created, updated or deleted."""

        self.on_message_event_callback = on_event

    def _start_tcp_connection(self, server_ip: str, port: int):
        self.logger.info(f"Establishing TCP connection: {server_ip}:{port}")

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.settimeout(REQUEST_TIMEOUT)
            sock.connect((server_ip, port))
            sock.sendall(framing.serialize(request.RegisterNewUserRequest(self.username)))
            reply = framing.recv_frame(sock)
            if not isinstance(reply, response.StatusResponse) or not reply.ok:
                raise ConnectionError(
                    reply.msg
                    if isinstance(reply, response.StatusResponse)
                    else "registration rejected"
                )
        except Exception:
            sock.close()
            raise

        sock.settimeout(None)
        self.client_tcp_socket = sock

        receive_thread = Thread(target=self._receive_loop, daemon=True)
        receive_thread.start()

    def start(self):
        """Start the client: Boradcast server-discovery, establishment of a TCP connection and the reveival-loop-thread."""

        BROADCAST_IP = "255.255.255.255"
        BROADCAST_PORT = 5000

        self.logger.info(f"Searching server at: {BROADCAST_IP}:{BROADCAST_PORT}")
        discovery_response = self._discover_server(BROADCAST_IP, BROADCAST_PORT, 5)

        if not discovery_response.ok:
            raise ConnectionError("Server discovery failed")

        self.logger.info(f"Discovered server at: {discovery_response.remote_addr}:{discovery_response.port}")

        self._start_tcp_connection(discovery_response.remote_addr, discovery_response.port)

    def stop(self):
        if self.client_tcp_socket:
            with contextlib.suppress(OSError):
                self.client_tcp_socket.shutdown(socket.SHUT_RDWR)
            self.client_tcp_socket.close()


if __name__ == "__main__":
    _set_logging_format()
    client = Client(SqliteMessageStore(id=1, is_server=False), "Tester")
    client.add_message_event_callback(print)
    client.start()

    client.create_message("chat", "testmessage")
