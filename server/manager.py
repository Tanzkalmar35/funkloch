from protocol import dto, request, response
from server import endpoint, ring
from database.message_store import SqliteMessageStore
from typing import Any


class ServerManager:
    def __init__(self, port: int, vnode: dto.RingNode):
        self._vnode = vnode
        self._port = port

        self._endpoint = None
        self._ring = None

        self._leader = False

    def start(self):
        self._endpoint = endpoint.ServerSocketEndpoint(
            SqliteMessageStore(), self.handle_incoming_request, "0.0.0.0", self._port)
        try:
            self._endpoint.start()

            ring_nodes = self._endpoint.setup(self._vnode.id, 0.0, 0.0)
            self._ring = ring_nodes

            self._endpoint.wait_for_thread_finish()
        except KeyboardInterrupt:
            pass
        finally:
            endpoint.close()

    def handle_incoming_request(self, req: request.Request):
        match req:
            case request.JoinServerNetworkRequest(vnode_id, lat, long):
                return self._handle_server_join(vnode_id, lat, long)
            case request.RegisterServerRequest(vnode_id, lat, long):
                return self._handle_server_joined(vnode_id, lat, long)
            case request.CreateMessageRequest(request_id, chat_id, origin_id, msg):
                return self._handle_create_message(request_id, chat_id, origin_id, msg)
            case request.GetMessagesRequest(request_id, chat_id, last_known_event_sequence_num=event_seq_number):
                return self._handle_get_message(request_id, chat_id, event_seq_number)
            case request.UpdateMessageRequest(request_id, message_id, origin_id, msg):
                return self._handle_update_message(request_id, message_id, origin_id, msg)
            case request.DeleteMessageRequest(request_id, message_id, origin_id):
                return self._handle_delete_message(request_id, message_id, origin_id)
            case request.RegisterNewUserRequest(username):
                return self._handle_register_user_request(username)
            case request.GetRoomsRequest(request_id):
                return self.handle_get_rooms(request_id)
            case _:
                return response.StatusResponse(
                    ok=False,
                    msg=f"Unsupported request: {type(req).__name__}"
                )

    def _handle_server_join(self, vnode_id: str, lat: float, long: float) -> response.JoinServerNetworkResponse:
        print(f"New server attempting to join: id={
              vnode_id}, lat={lat}, long={long}")
        if not self._leader:
            return None

        # Todo: Acceptance criteria

        # Broadcast to all active servers that a new server joined
        r = request.RegisterServerRequest(vnode_id, lat, long)
        self._endpoint._broadcast(r)

        # Response for the new server
        r = response.JoinServerNetworkResponse(True, self._ring)
        return r

    def _handle_server_joined(self, vnode_id: str, lat: float, long: float):
        node = dto.RingNode(vnode_id, lat, long)
        self._ring = ring.add_node(self._ring, node)

    def _handle_create_message(self, req_id: str, chat_id: str, origin_id: str, msg: str) -> Any:
        print(f"Is create msg request: req_id={req_id}, chat_id={
              chat_id}, origin_id={origin_id}, msg={msg}")
        return response.MessageResponse(req_id, True, self._db.create_message(chat_id, origin_id, msg))

    # TODO: is this save (multiple threads, clients...)? lock?
    def _handle_get_message(self, req_id: str, chat_id: str, event_seq_number: int | None) -> Any:
        print(f"Is get msg request: req_id={req_id}, chat_id={chat_id}")
        event_seq = self._db.fetch_last_event_sequence_number(chat_id)
        return response.MessagesResponse(req_id, True, event_seq, messages=self._db.get_messages(chat_id, after_event_sequence_num=event_seq_number))

    def _handle_update_message(self, req_id: str, msg_id: str, origin_id: str, msg: str):
        print(f"Is update msg request: req_id={req_id}, msg_id={
              msg_id}, origin_id={origin_id}, msg={msg}")

        response = self._db.update_message(msg_id, origin_id, msg)
        if response is None:
            return response.MessageResponse(req_id, False, response, "not found or not owned")
        else:
            return response.MessageResponse(req_id, True, response)

    def _handle_delete_message(self, req_id: str, msg_id: str, origin_id: str):
        print(f"Is delete msg request: req_id={
              req_id}, msg_id={msg_id}, origin_id={origin_id}")
        response = self._db.delete_message(msg_id, origin_id)
        if response is None:
            return response.MessageResponse(req_id, False, response, "not found or not owned")
        else:
            return response.MessageResponse(req_id, True, response)

    def handle_get_rooms(self, req_id: str) -> Any:
        return response.RoomsResponse(req_id, True, self._db.get_rooms())

    def _handle_register_user_request(self, username: str) -> Any:
        print(f"Is new user request: username={username}")
        return response.StatusResponse(ok=True, msg="accepted")
