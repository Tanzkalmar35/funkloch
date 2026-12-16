from protocol.framing import Frame
from protocol.request import (
    CreateMessageRequest,
    DeleteMessageRequest,
    GetMessagesRequest,
    RegisterNewUserRequest,
    UpdateMessageRequest,
    GetRoomsRequest,
    UpdateMessageRequest,
)
from protocol.response import MessageResponse, MessagesResponse, RoomsResponse, StatusResponse
from typing import Any

from database.message_store import MessageStore


class MessageHandler:
    def __init__(self, db: MessageStore):
        self._db = db

    def handle(self, frame: Frame) -> Any:
        match frame:
            case CreateMessageRequest(request_id=request_id, chat_id=chat_id, origin_id=origin_id, msg=msg):
                return self.handle_create_message(request_id, chat_id, origin_id, msg)
            case GetMessagesRequest(request_id=request_id, chat_id=chat_id, last_known_event_sequence_num=event_seq_number):
                return self.handle_get_message(request_id, chat_id, event_seq_number)
            case GetRoomsRequest(request_id=request_id):
                return self.handle_get_rooms(request_id)
            case UpdateMessageRequest(request_id=request_id, message_id=message_id, origin_id=origin_id, msg=msg):
                return self.handle_update_message(request_id, message_id, origin_id, msg)
            case DeleteMessageRequest(request_id=request_id, message_id=message_id, origin_id=origin_id):
                return self.handle_delete_message(request_id, message_id, origin_id)
            case _:
                return StatusResponse(
                    ok=False,
                    msg=f"Unsupported request: {type(frame).__name__}"
                )

    def handle_create_message(self, req_id: str, chat_id: str, origin_id: str, msg: str) -> Any:
        print(f"Is create msg request: req_id={req_id}, chat_id={
              chat_id}, origin_id={origin_id}, msg={msg}")
        return MessageResponse(req_id, True, self._db.create_message(chat_id, origin_id, msg))

    # TODO: is this save (multiple threads, clients...)? lock?
    def handle_get_message(self, req_id: str, chat_id: str, event_seq_number: int | None) -> Any:
        print(f"Is get msg request: req_id={req_id}, chat_id={chat_id}")
        event_seq = self._db.fetch_last_event_sequence_number(chat_id)
        return MessagesResponse(req_id, True, event_seq, messages=self._db.get_messages(chat_id, after_event_sequence_num=event_seq_number))

    def handle_get_rooms(self, req_id: str) -> Any:
        return RoomsResponse(req_id, True, self._db.get_rooms())

    def handle_update_message(self, req_id: str, msg_id: str, origin_id: str, msg: str):
        print(f"Is update msg request: req_id={req_id}, msg_id={
              msg_id}, origin_id={origin_id}, msg={msg}")

        response = self._db.update_message(msg_id, origin_id, msg)
        if response is None:
            return MessageResponse(req_id, False, response, "not found or not owned")
        else:
            return MessageResponse(req_id, True, response)

    def handle_delete_message(self, req_id: str, msg_id: str, origin_id: str):
        print(f"Is delete msg request: req_id={
              req_id}, msg_id={msg_id}, origin_id={origin_id}")
        response = self._db.delete_message(msg_id, origin_id)
        if response is None:
            return MessageResponse(req_id, False, response, "not found or not owned")
        else:
            return MessageResponse(req_id, True, response)
