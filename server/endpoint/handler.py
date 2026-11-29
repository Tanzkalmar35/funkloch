from protocol import request
from protocol.framing import deserialize
from protocol.request import (
    Heartbeat,
    ChatMessage,
    JoinGroupRequest,
    LeaveGroupRequest,
    DiscoverServerRequest,
    RegisterNewUserRequest, 
)
from protocol.response import StatusResponse
from typing import Any


class MessageHandler:
    def handle(self, msg: Any) -> Any:
        msg = deserialize(msg)
        match msg:
            case Heartbeat(ok=ok):
                return self.handle_heartbeat(ok)
            case ChatMessage(chat_id=chat_id, origin_id=origin_id, msg=msg):
                return self.handle_chat_message(chat_id, origin_id, msg)
            case JoinGroupRequest(chat_id=chat_id, origin_id=origin_id):
                return self.handle_join_group_request(chat_id, origin_id)
            case LeaveGroupRequest(chat_id=chat_id, origin_id=origin_id):
                return self.handle_leave_group_request(chat_id, origin_id)
            case DiscoverServerRequest(lat=lat, long=long):
                return self.handle_discover_server_request(lat, long)
            case RegisterNewUserRequest(username=username):
                return self.handle_register_user_request(username)
            case _:
                return StatusResponse(
                    ok=False,
                    msg=f"Unsupported request: {type(msg).__name__}"
                )

    def handle_heartbeat(self, ok: bool) -> Any:
        print(f"Is heartbeat: {ok}")
        return StatusResponse(ok=True, msg="ok")

    def handle_chat_message(self, chat_id: str, origin_id: str, msg: str) -> Any:
        print(f"Is chat message: chat={
            chat_id}, origin_id={origin_id}, msg={msg}")
        return StatusResponse(ok=True, msg="accepted")

    def handle_join_group_request(self, chat_id: str, origin_id: str) -> Any:
        print(f"Is join group request: chat={chat_id}, origin_id={origin_id}")
        return StatusResponse(ok=True, msg="accepted")

    def handle_leave_group_request(self, chat_id: str, origin_id: str) -> Any:
        print(f"Is leave group request: chat={chat_id}, origin_id={origin_id}")
        return StatusResponse(ok=True, msg="accepted")

    def handle_discover_server_request(self, lat: float, long: float) -> Any:
        print(f"Is discover server request: lat={lat}, long={long}")
        return StatusResponse(ok=True, msg="accepted")

    def handle_register_user_request(self, username: str) -> Any:
        print(f"Is new user request: username={username}")
        return StatusResponse(ok=True, msg="accepted")
