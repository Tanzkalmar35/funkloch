import logging
import socket
from typing import Any

from database.message_store import MessageStore
from multicast.service import ReliableOrderedMulticast
from multicast.transport import UdpMulticastTransport
from protocol import dto, request, response
from server import endpoint, ring

logger = logging.getLogger(__name__)


class ServerManager:
    def __init__(
        self,
        port: int,
        vnode: dto.RingNode,
        db: MessageStore,
        rom_transport: Any | None = None,
        sync_replication: bool = True,
        heartbeat_interval: float = 0.5,
        ack_timeout: float = 2.0,
    ):
        self._vnode = vnode
        self._vnode.vnode_id = ring.normalize_id(self._vnode.vnode_id)
        self._port = port
        self._db = db
        self._sync_replication = sync_replication

        self._endpoint: endpoint.ServerSocketEndpoint | None = None
        self._ring: list[dto.RingNode] = []
        self._epoch: int = 1

        transport = (
            rom_transport if rom_transport is not None else UdpMulticastTransport()
        )
        self._rom = ReliableOrderedMulticast(
            node_id=self._vnode.vnode_id,
            transport=transport,
            epoch=self._epoch,
            heartbeat_interval=heartbeat_interval,
            ack_timeout=ack_timeout,
            group_resolver=self._resolve_rom_group,
        )
        self._rom.on_deliver(self._on_rom_deliver)

    @property
    def epoch(self) -> int:
        return self._epoch

    @property
    def rom(self) -> ReliableOrderedMulticast:
        return self._rom

    def attach_endpoint(
        self,
        ep: endpoint.ServerSocketEndpoint,
        *,
        start_rom: bool = True,
    ):
        """Attach an already-constructed endpoint (used by start() and tests)."""
        self._endpoint = ep
        self._endpoint._auto_broadcast_events = False
        self._vnode.vnode_id = ring.normalize_id(self._vnode.vnode_id)
        if not self._vnode.host:
            self._vnode.host = ep.advertised_host()
        if not self._vnode.port:
            self._vnode.port = ep.tcp_port
        with ring.ring_lock:
            if not self._ring:
                self._ring = ring.add_node([], self._vnode)
            current_epoch = self._epoch
        self._rom.refresh_membership(current_epoch)
        if start_rom:
            self._rom.start()

    def apply_ring(self, ring_nodes: list[dto.RingNode], epoch: int):
        """Replace the local ring view and epoch, then refresh ROM membership."""
        with ring.ring_lock:
            self._ring = list(ring_nodes)
            self._epoch = max(self._epoch, epoch)
            current_epoch = self._epoch
        self._rom.refresh_membership(current_epoch)

    def start(self):
        ep = endpoint.ServerSocketEndpoint(
            self.handle_incoming_request,
            "0.0.0.0",
            self._port,
            handle_join=self.handle_join_request,
            auto_broadcast_events=False,
        )
        self.attach_endpoint(ep, start_rom=False)

        try:
            ep.start()

            joined = ep.setup(
                self._vnode.vnode_id,
                self._vnode.lat,
                self._vnode.long,
                self._vnode.host,
                self._vnode.port,
            )
            if joined is not None:
                ring_nodes, joined_epoch = joined
                self.apply_ring(ring_nodes, joined_epoch)
            # If no server answered, this node keeps its one-node ring.

            self._rom.start()
            ep.wait_for_thread_finish()
        except KeyboardInterrupt:
            pass
        finally:
            self._notify_leave()
            self.close()

    def close(self):
        self._rom.stop()
        if self._endpoint is not None:
            self._endpoint.close()

    def handle_join_request(
        self, req: request.JoinServerNetworkRequest
    ) -> response.JoinServerNetworkResponse | None:
        # A broadcast can loop back to this server. Ignore our own join request.
        if ring.normalize_id(req.vnode_id) == ring.normalize_id(self._vnode.vnode_id):
            return None
        return self._handle_server_join(
            req.vnode_id, req.lat, req.long, req.host, req.port
        )

    def handle_incoming_request(self, conn: socket.socket, req: request.Request):
        match req:
            case request.JoinServerNetworkRequest(vnode_id, lat, long, host, port):
                return self._handle_server_join(vnode_id, lat, long, host, port)
            case request.RegisterServerRequest(vnode_id, lat, long, host, port, epoch):
                return self._handle_server_joined(
                    vnode_id, lat, long, host, port, epoch=epoch
                )
            case request.LeaveServerNetworkRequest(vnode_id, epoch):
                return self._handle_server_leave(vnode_id, epoch=epoch)
            case request.ReplicateMessageRequest(kind, record):
                return self._handle_replicate_message(kind, record)
            case request.ForwardedClientRequest(inner):
                return self._handle_forwarded_request(inner)
            case request.CreateMessageRequest(request_id, chat_id, origin_id, msg):
                return self._handle_create_message(
                    request_id, chat_id, origin_id, msg
                )
            case request.GetMessagesRequest(
                request_id,
                chat_id,
                last_known_event_sequence_num=event_seq_number,
            ):
                return self._handle_get_message(
                    request_id, chat_id, event_seq_number
                )
            case request.UpdateMessageRequest(request_id, message_id, origin_id, msg):
                return self._handle_update_message(
                    request_id, message_id, origin_id, msg
                )
            case request.DeleteMessageRequest(request_id, message_id, origin_id):
                return self._handle_delete_message(
                    request_id, message_id, origin_id
                )
            case request.RegisterNewUserRequest(username):
                return self._handle_register_user_request(username)
            case request.GetRoomsRequest(request_id):
                return self.handle_get_rooms(request_id)
            case _:
                return response.StatusResponse(
                    ok=False,
                    msg=f"Unsupported request: {type(req).__name__}",
                )

    def _handle_forwarded_request(self, inner: request.Request):
        match inner:
            case request.CreateMessageRequest(request_id, chat_id, origin_id, msg):
                return self._handle_create_message(
                    request_id, chat_id, origin_id, msg, forwarded=True
                )
            case request.GetMessagesRequest(
                request_id,
                chat_id,
                last_known_event_sequence_num=event_seq_number,
            ):
                return self._handle_get_message(
                    request_id, chat_id, event_seq_number, forwarded=True
                )
            case request.UpdateMessageRequest(request_id, message_id, origin_id, msg):
                return self._handle_update_message(
                    request_id, message_id, origin_id, msg, forwarded=True
                )
            case request.DeleteMessageRequest(request_id, message_id, origin_id):
                return self._handle_delete_message(
                    request_id, message_id, origin_id, forwarded=True
                )
            case _:
                return response.StatusResponse(
                    ok=False,
                    msg=f"Unsupported forwarded request: {type(inner).__name__}",
                )

    def _resolve_rom_group(self, chat_id: str) -> tuple[set[str], str] | None:
        """
        Resolve the ROM replication group for `chat_id` from the current ring.

        Returns `(members, sequencer_id)` where `sequencer_id` is the chat owner
        and `members` contains the owner plus its left and right ring neighbours.
        """
        with ring.ring_lock:
            if not self._ring:
                return None
            owner = ring.owner_for_key(self._ring, chat_id)
            if owner is None:
                return None
            pred, succ = ring.neighbours(self._ring, owner.vnode_id)
            owner_id = ring.normalize_id(owner.vnode_id)
            members = {
                owner_id,
                ring.normalize_id(pred.vnode_id),
                ring.normalize_id(succ.vnode_id),
            }
            return members, owner_id

    def _owner_for_chat(self, chat_id: str) -> dto.RingNode | None:
        with ring.ring_lock:
            return ring.owner_for_key(self._ring, chat_id)

    def _is_local(self, node: dto.RingNode) -> bool:
        return ring.normalize_id(node.vnode_id) == ring.normalize_id(
            self._vnode.vnode_id
        )

    def _forward_to_node(
        self, node: dto.RingNode, inner: request.Request
    ) -> response.Response | None:
        if self._endpoint is None or not node.host or not node.port:
            return None
        return self._endpoint.send_request(
            node.host, node.port, request.ForwardedClientRequest(inner)
        )

    def _handle_server_join(
        self,
        vnode_id: str,
        lat: float,
        long: float,
        host: str = "",
        port: int = 0,
    ) -> response.JoinServerNetworkResponse:
        """Add a joining server to the ring, bump the epoch, and notify existing peers."""
        logger.info(
            "New server attempting to join: id=%s, lat=%s, long=%s",
            vnode_id,
            lat,
            long,
        )

        node = dto.RingNode(ring.normalize_id(vnode_id), lat, long, host, port)
        with ring.ring_lock:
            before = len(self._ring)
            self._ring = ring.add_node(self._ring, node)
            added = len(self._ring) > before
            if added:
                self._epoch += 1
            current_epoch = self._epoch
            current_ring = list(self._ring)

        if added:
            self._rom.refresh_membership(current_epoch)
            # Tell existing servers about the new node. The new server already
            # gets the current ring and epoch in the join response.
            self._broadcast_to_peers(
                request.RegisterServerRequest(
                    node.vnode_id, lat, long, host, port, epoch=current_epoch
                ),
                exclude_ids={node.vnode_id},
            )

        return response.JoinServerNetworkResponse(
            True, current_ring, epoch=current_epoch
        )

    def _handle_server_joined(
        self,
        vnode_id: str,
        lat: float,
        long: float,
        host: str = "",
        port: int = 0,
        epoch: int = 1,
    ) -> response.StatusResponse:
        node = dto.RingNode(ring.normalize_id(vnode_id), lat, long, host, port)
        with ring.ring_lock:
            self._ring = ring.add_node(self._ring, node)
            self._epoch = max(self._epoch, epoch)
            current_epoch = self._epoch
        self._rom.refresh_membership(current_epoch)
        return response.StatusResponse(ok=True, msg="registered")

    def _handle_server_leave(
        self, vnode_id: str, epoch: int = 1
    ) -> response.StatusResponse:
        with ring.ring_lock:
            self._ring = ring.remove_node(self._ring, vnode_id)
            self._epoch = max(self._epoch, epoch)
            current_epoch = self._epoch
        self._rom.refresh_membership(current_epoch)
        return response.StatusResponse(ok=True, msg="removed")

    def _notify_leave(self):
        if self._endpoint is None or not self._ring:
            return
        with ring.ring_lock:
            self._epoch += 1
            current_epoch = self._epoch
        self._broadcast_to_peers(
            request.LeaveServerNetworkRequest(
                self._vnode.vnode_id, epoch=current_epoch
            )
        )

    def _broadcast_to_peers(self, frame, exclude_ids=(), only_ids=None):
        if self._endpoint is None:
            return
        my_id = ring.normalize_id(self._vnode.vnode_id)
        exclude = {my_id, *(ring.normalize_id(i) for i in exclude_ids)}
        allowed = (
            {ring.normalize_id(i) for i in only_ids}
            if only_ids is not None
            else None
        )
        with ring.ring_lock:
            peers = list(self._ring)

        for node in peers:
            node_id = ring.normalize_id(node.vnode_id)
            if node_id in exclude or not node.host or not node.port:
                continue
            if allowed is not None and node_id not in allowed:
                continue
            self._endpoint.send_request(node.host, node.port, frame)

    def _on_rom_deliver(self, group_id: str, seq: int, payload: Any):
        """Persist a delivered ROM replication record and broadcast it to local clients."""
        if not isinstance(payload, request.ReplicateMessageRequest):
            return
        self._db.create_or_replace_message_record(payload.record)
        if self._endpoint is not None:
            self._endpoint.broadcast_event(
                response.MessageEvent(payload.kind, payload.record)
            )

    def _replicate_message(self, kind: str, record: request.MessageRecord):
        """
        Replicate a chat mutation to the chat's ROM group (owner + 2 neighbours).

        Falls back to direct TCP replication if the serialized payload exceeds the
        UDP datagram size limit. Logs and returns cleanly if waiting for ACKs times
        out or the group membership changes while waiting.
        """
        payload = request.ReplicateMessageRequest(kind, record)
        if self._rom.is_running:
            try:
                self._rom.multicast(
                    record.chat_id,
                    payload,
                    wait_for_acks=self._sync_replication,
                )
                return
            except ValueError as exc:
                # Payloads exceeding the UDP datagram size limit fall back to TCP.
                logger.warning(
                    "ROM payload for %s exceeded datagram limit (%s); falling back to TCP",
                    record.chat_id,
                    exc,
                )
            except (TimeoutError, RuntimeError) as exc:
                logger.warning(
                    "ROM replication did not finish ACKs for %s: %s",
                    record.chat_id,
                    exc,
                )
                return

        resolved = self._resolve_rom_group(record.chat_id)
        replica_ids = resolved[0] if resolved is not None else None
        self._broadcast_to_peers(payload, only_ids=replica_ids)
        if self._endpoint is not None and not self._endpoint._auto_broadcast_events:
            self._endpoint.broadcast_event(response.MessageEvent(kind, record))

    def _handle_replicate_message(
        self, kind: str, record: request.MessageRecord
    ) -> response.StatusResponse:
        self._db.create_or_replace_message_record(record)
        if self._endpoint is not None and not self._endpoint._auto_broadcast_events:
            self._endpoint.broadcast_event(response.MessageEvent(kind, record))
        return response.StatusResponse(ok=True, msg=kind)

    def _handle_create_message(
        self,
        req_id: str,
        chat_id: str,
        origin_id: str,
        msg: str,
        *,
        forwarded: bool = False,
    ) -> Any:
        owner = self._owner_for_chat(chat_id)
        if owner is not None and not self._is_local(owner):
            if forwarded:
                return response.MessageResponse(req_id, False, None, "not chat owner")
            reply = self._forward_to_node(
                owner,
                request.CreateMessageRequest(req_id, chat_id, origin_id, msg),
            )
            if isinstance(reply, response.MessageResponse):
                return reply
            return response.MessageResponse(
                req_id, False, None, "chat owner unreachable"
            )

        record = self._db.create_message(chat_id, origin_id, msg)
        self._replicate_message("created", record)
        return response.MessageResponse(req_id, True, record)

    def _handle_get_message(
        self,
        req_id: str,
        chat_id: str,
        event_seq_number: int | None,
        *,
        forwarded: bool = False,
    ) -> Any:
        owner = self._owner_for_chat(chat_id)
        if owner is not None and not self._is_local(owner) and not forwarded:
            reply = self._forward_to_node(
                owner,
                request.GetMessagesRequest(req_id, chat_id, event_seq_number or 0),
            )
            if isinstance(reply, response.MessagesResponse):
                return reply

        event_seq = self._db.fetch_last_event_sequence_number(chat_id)
        return response.MessagesResponse(
            req_id,
            True,
            event_seq,
            messages=self._db.get_messages(
                chat_id, after_event_sequence_num=event_seq_number
            ),
        )

    def _handle_update_message(
        self,
        req_id: str,
        msg_id: str,
        origin_id: str,
        msg: str,
        *,
        forwarded: bool = False,
    ):
        existing = self._db.get_message(msg_id)
        if existing is not None:
            owner = self._owner_for_chat(existing.chat_id)
            if owner is not None and not self._is_local(owner):
                if forwarded:
                    return response.MessageResponse(
                        req_id, False, None, "not chat owner"
                    )
                reply = self._forward_to_node(
                    owner,
                    request.UpdateMessageRequest(req_id, msg_id, origin_id, msg),
                )
                if isinstance(reply, response.MessageResponse):
                    return reply
                return response.MessageResponse(
                    req_id, False, None, "chat owner unreachable"
                )
        elif not forwarded:
            reply = self._forward_by_message_id(
                request.UpdateMessageRequest(req_id, msg_id, origin_id, msg)
            )
            if reply is not None:
                return reply
            return response.MessageResponse(
                req_id, False, None, "not found or not owned"
            )

        record = self._db.update_message(msg_id, origin_id, msg)
        if record is None:
            return response.MessageResponse(
                req_id, False, None, "not found or not owned"
            )
        self._replicate_message("updated", record)
        return response.MessageResponse(req_id, True, record)

    def _handle_delete_message(
        self,
        req_id: str,
        msg_id: str,
        origin_id: str,
        *,
        forwarded: bool = False,
    ):
        existing = self._db.get_message(msg_id)
        if existing is not None:
            owner = self._owner_for_chat(existing.chat_id)
            if owner is not None and not self._is_local(owner):
                if forwarded:
                    return response.MessageResponse(
                        req_id, False, None, "not chat owner"
                    )
                reply = self._forward_to_node(
                    owner,
                    request.DeleteMessageRequest(req_id, msg_id, origin_id),
                )
                if isinstance(reply, response.MessageResponse):
                    return reply
                return response.MessageResponse(
                    req_id, False, None, "chat owner unreachable"
                )
        elif not forwarded:
            reply = self._forward_by_message_id(
                request.DeleteMessageRequest(req_id, msg_id, origin_id)
            )
            if reply is not None:
                return reply
            return response.MessageResponse(
                req_id, False, None, "not found or not owned"
            )

        record = self._db.delete_message(msg_id, origin_id)
        if record is None:
            return response.MessageResponse(
                req_id, False, None, "not found or not owned"
            )
        self._replicate_message("deleted", record)
        return response.MessageResponse(req_id, True, record)

    def _forward_by_message_id(
        self, inner: request.UpdateMessageRequest | request.DeleteMessageRequest
    ) -> response.MessageResponse | None:
        my_id = ring.normalize_id(self._vnode.vnode_id)
        with ring.ring_lock:
            peers = list(self._ring)
        for node in peers:
            if ring.normalize_id(node.vnode_id) == my_id:
                continue
            reply = self._forward_to_node(node, inner)
            if isinstance(reply, response.MessageResponse) and reply.ok:
                return reply
        return None

    def handle_get_rooms(self, req_id: str) -> Any:
        return response.RoomsResponse(req_id, True, self._db.get_rooms())

    def _handle_register_user_request(self, username: str) -> Any:
        return response.StatusResponse(ok=True, msg="accepted")
