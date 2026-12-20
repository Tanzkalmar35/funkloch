import socket

from protocol import dto, request, response
from server import endpoint, ring
from database.message_store import SqliteMessageStore
from typing import Any


class ServerManager:
    def __init__(self, port: int, vnode: dto.RingNode, db: SqliteMessageStore):
        self._vnode = vnode
        self._port = port
        self._db = db

        self._endpoint = None
        self._ring: list[dto.RingNode] = []

    def start(self):
        self._endpoint = endpoint.ServerSocketEndpoint(
            self.handle_incoming_request,
            "0.0.0.0",
            self._port,
            handle_join=self.handle_join_request,
        )
        self._vnode.vnode_id = ring.normalize_id(self._vnode.vnode_id)
        if not self._vnode.host:
            self._vnode.host = self._endpoint.advertised_host()
        if not self._vnode.port:
            self._vnode.port = self._endpoint.tcp_port
        self._ring = ring.add_node([], self._vnode)

        try:
            self._endpoint.start()

            ring_nodes = self._endpoint.setup(
                self._vnode.vnode_id,
                self._vnode.lat,
                self._vnode.long,
                self._vnode.host,
                self._vnode.port,
            )
            if ring_nodes is not None:
                with ring.ring_lock:
                    self._ring = ring_nodes
            # If no server answered, this node keeps its one-node ring.

            self._endpoint.wait_for_thread_finish()
        except KeyboardInterrupt:
            pass
        finally:
            self._notify_leave()
            self._endpoint.close()

    def handle_join_request(self, req: request.JoinServerNetworkRequest) -> response.JoinServerNetworkResponse | None:
        # A broadcast can loop back to this server. Ignore our own join request.
        if ring.normalize_id(req.vnode_id) == ring.normalize_id(self._vnode.vnode_id):
            return None
        return self._handle_server_join(
            req.vnode_id, req.lat, req.long, req.host, req.port)

    def handle_incoming_request(self, conn: socket.socket, req: request.Request):
        match req:
            case request.JoinServerNetworkRequest(vnode_id, lat, long, host, port):
                return self._handle_server_join(vnode_id, lat, long, host, port)
            case request.RegisterServerRequest(vnode_id, lat, long, host, port):
                return self._handle_server_joined(vnode_id, lat, long, host, port)
            case request.LeaveServerNetworkRequest(vnode_id):
                return self._handle_server_leave(vnode_id)
            case request.ReplicateMessageRequest(kind, record):
                return self._handle_replicate_message(kind, record)
            case request.CreateMessageRequest(request_id, chat_id, origin_id, msg):
                return self._handle_create_message(
                    request_id, chat_id, origin_id, msg)
            case request.GetMessagesRequest(request_id, chat_id, last_known_event_sequence_num=event_seq_number):
                return self._handle_get_message(
                    request_id, chat_id, event_seq_number)
            case request.UpdateMessageRequest(request_id, message_id, origin_id, msg):
                return self._handle_update_message(
                    request_id, message_id, origin_id, msg)
            case request.DeleteMessageRequest(request_id, message_id, origin_id):
                return self._handle_delete_message(
                    request_id, message_id, origin_id)
            case request.RegisterNewUserRequest(username):
                return self._handle_register_user_request(username)
            case request.GetRoomsRequest(request_id):
                return self.handle_get_rooms(request_id)
            case _:
                return response.StatusResponse(
                    ok=False,
                    msg=f"Unsupported request: {type(req).__name__}"
                )

    def _handle_server_join(
        self,
        vnode_id: str,
        lat: float,
        long: float,
        host: str = "",
        port: int = 0,
    ) -> response.JoinServerNetworkResponse:
        print(f"New server attempting to join: id={vnode_id}, lat={lat}, long={long}")

        node = dto.RingNode(ring.normalize_id(vnode_id), lat, long, host, port)
        with ring.ring_lock:
            before = len(self._ring)
            self._ring = ring.add_node(self._ring, node)
            added = len(self._ring) > before
            current_ring = list(self._ring)

        if added:
            # Tell existing servers about the new node. The new server already
            # gets the current ring in the join response.
            self._broadcast_to_peers(
                request.RegisterServerRequest(
                    node.vnode_id, lat, long, host, port),
                exclude_ids={node.vnode_id},
            )

        return response.JoinServerNetworkResponse(True, current_ring)

    def _handle_server_joined(
        self,
        vnode_id: str,
        lat: float,
        long: float,
        host: str = "",
        port: int = 0,
    ) -> response.StatusResponse:
        node = dto.RingNode(ring.normalize_id(vnode_id), lat, long, host, port)
        with ring.ring_lock:
            self._ring = ring.add_node(self._ring, node)
        return response.StatusResponse(ok=True, msg="registered")

    def _handle_server_leave(self, vnode_id: str) -> response.StatusResponse:
        with ring.ring_lock:
            self._ring = ring.remove_node(self._ring, vnode_id)
        return response.StatusResponse(ok=True, msg="removed")

    def _notify_leave(self):
        if self._endpoint is None or not self._ring:
            return
        self._broadcast_to_peers(
            request.LeaveServerNetworkRequest(self._vnode.vnode_id))

    def _broadcast_to_peers(self, frame, exclude_ids=()):
        if self._endpoint is None:
            return
        my_id = ring.normalize_id(self._vnode.vnode_id)
        exclude = {my_id, *(ring.normalize_id(i) for i in exclude_ids)}
        with ring.ring_lock:
            peers = list(self._ring)

        for node in peers:
            node_id = ring.normalize_id(node.vnode_id)
            if node_id in exclude or not node.host or not node.port:
                continue
            self._endpoint.send_request(node.host, node.port, frame)

    def _replicate_message(self, kind: str, record: request.MessageRecord):
        self._broadcast_to_peers(request.ReplicateMessageRequest(kind, record))

    def _handle_replicate_message(self, kind: str, record: request.MessageRecord) -> response.StatusResponse:
        self._db.create_or_replace_message_record(record)
        return response.StatusResponse(ok=True, msg=kind)

    def _handle_create_message(self, req_id: str, chat_id: str, origin_id: str, msg: str) -> Any:
        print(f"Is create msg request: req_id={req_id}, chat_id={chat_id}, origin_id={origin_id}, msg={msg}")
        record = self._db.create_message(chat_id, origin_id, msg)
        self._replicate_message("created", record)
        return response.MessageResponse(req_id, True, record)

    def _handle_get_message(self, req_id: str, chat_id: str, event_seq_number: int | None) -> Any:
        print(f"Is get msg request: req_id={req_id}, chat_id={chat_id}")
        event_seq = self._db.fetch_last_event_sequence_number(chat_id)
        return response.MessagesResponse(
            req_id,
            True,
            event_seq,
            messages=self._db.get_messages(
                chat_id, after_event_sequence_num=event_seq_number),
        )

    def _handle_update_message(self, req_id: str, msg_id: str, origin_id: str, msg: str):
        print(f"Is update msg request: req_id={req_id}, msg_id={msg_id}, origin_id={origin_id}, msg={msg}")

        record = self._db.update_message(msg_id, origin_id, msg)
        if record is None:
            return response.MessageResponse(req_id, False, None, "not found or not owned")
        self._replicate_message("updated", record)
        return response.MessageResponse(req_id, True, record)

    def _handle_delete_message(self, req_id: str, msg_id: str, origin_id: str):
        print(f"Is delete msg request: req_id={req_id}, msg_id={msg_id}, origin_id={origin_id}")
        record = self._db.delete_message(msg_id, origin_id)
        if record is None:
            return response.MessageResponse(req_id, False, None, "not found or not owned")
        self._replicate_message("deleted", record)
        return response.MessageResponse(req_id, True, record)

    def handle_get_rooms(self, req_id: str) -> Any:
        return response.RoomsResponse(req_id, True, self._db.get_rooms())

    def _handle_register_user_request(self, username: str) -> Any:
        print(f"Is new user request: username={username}")
        return response.StatusResponse(ok=True, msg="accepted")
