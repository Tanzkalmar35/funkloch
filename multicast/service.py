from collections.abc import Callable
from dataclasses import dataclass, field
import logging
from queue import Empty, Queue
from threading import Condition, Event, Lock, Thread
import time
from typing import Any

from multicast.messages import (
    MulticastAck,
    MulticastData,
    MulticastHeartbeat,
    MulticastNack,
    MulticastPacket,
)


@dataclass
class _GroupState:
    members: set[str]
    sequencer_id: str
    next_seq: int = 0
    delivered_seq: int = 0
    holdback: dict[int, MulticastData] = field(default_factory=dict)
    history: dict[int, MulticastData] = field(default_factory=dict)
    acked_by: dict[str, int] = field(default_factory=dict)


class ReliableOrderedMulticast:
    """
    Sequencer-based reliable totally ordered multicast.

    The group sequencer (e.g. chat owner or cluster leader) assigns consecutive
    sequence numbers per group. Receivers buffer out-of-order packets in a
    hold-back queue, request missing gaps via NACKs, and move ready messages
    into a delivery queue. All members keep delivered messages in their history
    buffer until everyone has acknowledged them, so peers can answer NACKs even
    if the original sender crashes.
    """

    def __init__(
        self,
        node_id: str,
        transport: Any,
        epoch: int = 1,
        heartbeat_interval: float = 0.5,
        ack_timeout: float = 2.0,
        group_resolver: Callable[[str], tuple[set[str], str] | None] | None = None,
    ):
        self.node_id = node_id
        self.transport = transport
        self.epoch = epoch
        self.heartbeat_interval = heartbeat_interval
        self.ack_timeout = ack_timeout
        self._group_resolver = group_resolver

        self.logger = logging.getLogger(f"ROM.{node_id}")
        self._lock = Lock()
        self._ack_cond = Condition(self._lock)
        self._groups: dict[str, _GroupState] = {}
        self._on_deliver_cb: Callable[[str, int, Any], None] | None = None

        self._delivery_queue: Queue[tuple[str, int, Any, bool] | None] = Queue()
        self._stop_event = Event()
        self._running = False
        self._delivery_thread: Thread | None = None
        self._heartbeat_thread: Thread | None = None

    @property
    def is_running(self) -> bool:
        return self._running

    def on_deliver(self, callback: Callable[[str, int, Any], None]):
        self._on_deliver_cb = callback

    def _get_or_resolve_group_locked(self, group_id: str) -> _GroupState | None:
        state = self._groups.get(group_id)
        if state is not None or self._group_resolver is None:
            return state
        resolved = self._group_resolver(group_id)
        if resolved is None:
            return None
        members, sequencer_id = resolved
        member_set = set(members)
        if self.node_id not in member_set:
            return None
        state = _GroupState(members=member_set, sequencer_id=sequencer_id)
        self._groups[group_id] = state
        return state

    def update_membership(
        self,
        epoch: int,
        group_id: str,
        members: set[str],
        sequencer_id: str,
        initial_seq: int | None = None,
    ):
        """
        Set new members and sequencer. (blocking)

        Ignores stale updates whose epoch is older than the current epoch.
        For a non-existent group (`state is None`): create a new `_GroupState`
        and set the initial sequence number.
        For an existing group:
          - update `members`, `sequencer_id`, and advance to `initial_seq` if higher,
          - garbage collect the hold-back queue and history based on sequence
            numbers and acknowledgements.
        Notifies `_ack_cond`.
        """
        with self._lock:
            if epoch < self.epoch:
                self.logger.debug(
                    "Ignoring stale membership update for %s (epoch=%s < %s)",
                    group_id,
                    epoch,
                    self.epoch,
                )
                return
            self.epoch = epoch
            state = self._groups.get(group_id)
            if state is None:
                start_seq = initial_seq if initial_seq is not None else 0
                acked = {self.node_id: start_seq} if start_seq > 0 else {}
                self._groups[group_id] = _GroupState(
                    members=set(members),
                    sequencer_id=sequencer_id,
                    next_seq=start_seq,
                    delivered_seq=start_seq,
                    acked_by=acked,
                )
            else:
                state.members = set(members)
                state.sequencer_id = sequencer_id
                if initial_seq is not None and initial_seq > state.delivered_seq:
                    state.delivered_seq = initial_seq
                    state.acked_by[self.node_id] = max(
                        state.acked_by.get(self.node_id, 0), initial_seq
                    )
                    for seq in [s for s in state.holdback if s <= state.delivered_seq]:
                        del state.holdback[seq]
                # Ensure a promoted replica continues from the highest delivered sequence.
                state.next_seq = max(state.next_seq, state.delivered_seq)
                # Drop acks from nodes that are no longer part of the group.
                state.acked_by = {
                    m: seq for m, seq in state.acked_by.items() if m in state.members
                }
                self._gc_history(state)
            self._ack_cond.notify_all()

    def refresh_membership(self, epoch: int):
        """Update epoch and re-resolve all tracked groups from group_resolver."""
        with self._lock:
            if epoch < self.epoch:
                self.logger.debug(
                    "Ignoring stale membership refresh (epoch=%s < %s)",
                    epoch,
                    self.epoch,
                )
                return
            self.epoch = epoch
            if self._group_resolver is not None:
                for group_id in list(self._groups):
                    resolved = self._group_resolver(group_id)
                    if resolved is None:
                        del self._groups[group_id]
                        continue
                    members, sequencer_id = resolved
                    member_set = set(members)
                    if self.node_id not in member_set:
                        del self._groups[group_id]
                        continue
                    state = self._groups[group_id]
                    state.members = member_set
                    state.sequencer_id = sequencer_id
                    state.next_seq = max(state.next_seq, state.delivered_seq)
                    state.acked_by = {
                        m: seq
                        for m, seq in state.acked_by.items()
                        if m in state.members
                    }
                    self._gc_history(state)
            self._ack_cond.notify_all()

    def start(self):
        if self._running:
            return
        self._stop_event.clear()
        self._running = True
        self._delivery_thread = Thread(target=self._delivery_loop, daemon=True)
        self._delivery_thread.start()

        self.transport.start(self._handle_packet)

        if self.heartbeat_interval > 0:
            self._heartbeat_thread = Thread(target=self._heartbeat_loop, daemon=True)
            self._heartbeat_thread.start()

    def stop(self):
        if not self._running and self._delivery_thread is None and self._heartbeat_thread is None:
            return
        self._running = False
        self._stop_event.set()
        self.transport.stop()
        self._delivery_queue.put(None)

        with self._ack_cond:
            self._ack_cond.notify_all()

        if self._heartbeat_thread is not None:
            self._heartbeat_thread.join(timeout=1.0)
            self._heartbeat_thread = None
        if self._delivery_thread is not None:
            self._delivery_thread.join(timeout=1.0)
            self._delivery_thread = None

    def multicast(
        self,
        group_id: str,
        payload: Any,
        wait_for_acks: bool = False,
        timeout: float | None = None,
    ) -> int:
        """
        Sequence and multicast a payload to all members of `group_id`.

        Only the designated sequencer for `group_id` may call this method;
        other nodes raise `PermissionError`. If `wait_for_acks` is True,
        blocks until every group member has delivered and acknowledged `seq`.
        """
        with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                if self._group_resolver is None:
                    raise ValueError(f"Unknown multicast group: {group_id}")
                resolved = self._group_resolver(group_id)
                if resolved is None:
                    raise ValueError(f"Unknown multicast group: {group_id}")
                members, sequencer_id = resolved
                member_set = set(members)
                if sequencer_id != self.node_id or self.node_id not in member_set:
                    raise PermissionError(
                        f"Node {self.node_id} is not the sequencer for group {group_id}"
                    )
                state = _GroupState(members=member_set, sequencer_id=sequencer_id)
                self._groups[group_id] = state
            elif state.sequencer_id != self.node_id:
                raise PermissionError(
                    f"Node {self.node_id} is not the sequencer for group {group_id}"
                )

            state.next_seq += 1
            seq = state.next_seq
            packet = MulticastData(
                epoch=self.epoch,
                group_id=group_id,
                seq=seq,
                sender_id=self.node_id,
                payload=payload,
            )
            has_remote_members = any(m != self.node_id for m in state.members)
            state.history[seq] = packet
            self._deliver_ready_locked(group_id, state, packet, send_ack=False)

        if has_remote_members:
            self.transport.send(packet)

        if wait_for_acks:
            self._wait_for_acks(group_id, seq, timeout or self.ack_timeout)

        return seq

    def _wait_for_acks(self, group_id: str, seq: int, timeout: float):
        """
        Block until every member of `group_id` has acknowledged `seq`.

        Raises `TimeoutError` if the deadline expires or `RuntimeError` if
        membership changes remove `group_id` from this node while waiting.
        """
        deadline = time.monotonic() + timeout
        with self._ack_cond:
            while not self._stop_event.is_set():
                state = self._groups.get(group_id)
                if state is None:
                    raise RuntimeError(f"Group {group_id} disappeared while waiting for ACKs")
                if all(state.acked_by.get(m, 0) >= seq for m in state.members):
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    missing = [m for m in state.members if state.acked_by.get(m, 0) < seq]
                    raise TimeoutError(
                        f"Timed out waiting for ACKs on {group_id} seq={seq} from {missing}"
                    )
                self._ack_cond.wait(timeout=remaining)

    def _handle_packet(self, packet: MulticastPacket):
        if isinstance(packet, MulticastData):
            self._on_data(packet)
        elif isinstance(packet, MulticastNack):
            self._on_nack(packet)
        elif isinstance(packet, MulticastAck):
            self._on_ack(packet)
        elif isinstance(packet, MulticastHeartbeat):
            self._on_heartbeat(packet)

    def _on_data(self, packet: MulticastData):
        """Process an incoming data packet: deliver in order, buffer gaps in hold-back, or re-ACK duplicates."""
        nack: MulticastNack | None = None
        ack: MulticastAck | None = None

        with self._lock:
            if packet.epoch != self.epoch:
                self.logger.debug("Dropping data from stale epoch %s", packet.epoch)
                return

            state = self._get_or_resolve_group_locked(packet.group_id)
            if state is None or self.node_id not in state.members:
                return

            if packet.seq <= state.delivered_seq:
                if (
                    packet.sender_id != self.node_id
                    and state.acked_by.get(self.node_id, 0) >= packet.seq
                ):
                    ack = MulticastAck(
                        epoch=self.epoch,
                        group_id=packet.group_id,
                        sender_id=self.node_id,
                        delivered_seq=state.acked_by[self.node_id],
                    )
            elif packet.seq == state.delivered_seq + 1:
                self._deliver_ready_locked(
                    packet.group_id, state, packet, send_ack=(packet.sender_id != self.node_id)
                )
            else:
                # Gap detected: keep message in hold-back queue and ask for missing ones.
                if packet.seq not in state.holdback:
                    state.holdback[packet.seq] = packet
                    self.logger.info(
                        "Holdback %s seq=%s (expected %s)",
                        packet.group_id,
                        packet.seq,
                        state.delivered_seq + 1,
                    )
                nack = MulticastNack(
                    epoch=self.epoch,
                    group_id=packet.group_id,
                    requester_id=self.node_id,
                    from_seq=state.delivered_seq + 1,
                    to_seq=packet.seq - 1,
                )

        if ack is not None:
            self.transport.send(ack)
        if nack is not None:
            self.transport.send(nack)

    def _deliver_ready_locked(
        self,
        group_id: str,
        state: _GroupState,
        packet: MulticastData,
        send_ack: bool = False,
    ):
        """
        Handle newly received multicast packet.

        - Store the packet in state history for peer retransmission.
        - Advance the delivered seq.
        - Drain all in-order held-back packets into the delivery queue for app processing.
        """
        state.history[packet.seq] = packet
        state.delivered_seq = packet.seq
        self._delivery_queue.put((group_id, packet.seq, packet.payload, send_ack))

        # Drain consecutive messages that were waiting in the hold-back queue.
        while (state.delivered_seq + 1) in state.holdback:
            next_packet = state.holdback.pop(state.delivered_seq + 1)
            state.history[next_packet.seq] = next_packet
            state.delivered_seq = next_packet.seq
            self._delivery_queue.put(
                (
                    group_id,
                    next_packet.seq,
                    next_packet.payload,
                    next_packet.sender_id != self.node_id,
                )
            )

    def _on_nack(self, packet: MulticastNack):
        """Retransmit any requested sequence numbers still present in local history."""
        if packet.requester_id == self.node_id:
            return

        to_resend: list[MulticastData] = []
        with self._lock:
            if packet.epoch != self.epoch:
                return
            state = self._groups.get(packet.group_id)
            if state is None:
                return
            for seq in range(packet.from_seq, packet.to_seq + 1):
                stored = state.history.get(seq)
                if stored is not None:
                    to_resend.append(stored)

        for stored in to_resend:
            self.logger.info(
                "Retransmitting %s seq=%s for %s",
                stored.group_id,
                stored.seq,
                packet.requester_id,
            )
            self.transport.send(stored)

    def _on_ack(self, packet: MulticastAck):
        """Record a peer's delivery progress and garbage collect history when safe."""
        with self._lock:
            if packet.epoch != self.epoch:
                return
            state = self._groups.get(packet.group_id)
            if state is None or packet.sender_id not in state.members:
                return
            prev = state.acked_by.get(packet.sender_id, 0)
            if packet.delivered_seq > prev:
                state.acked_by[packet.sender_id] = packet.delivered_seq
                self._gc_history(state)
                self._ack_cond.notify_all()

    def _on_heartbeat(self, packet: MulticastHeartbeat):
        """Use periodic peer heartbeats to advance ACK progress and NACK trailing gaps."""
        if packet.sender_id == self.node_id:
            return

        nacks: list[MulticastNack] = []
        with self._lock:
            if packet.epoch != self.epoch:
                return
            for group_id, (remote_sent, remote_delivered) in packet.group_seqs.items():
                state = self._get_or_resolve_group_locked(group_id)
                if (
                    state is None
                    or self.node_id not in state.members
                    or packet.sender_id not in state.members
                ):
                    continue

                prev = state.acked_by.get(packet.sender_id, 0)
                if remote_delivered > prev:
                    state.acked_by[packet.sender_id] = remote_delivered
                    self._gc_history(state)
                    self._ack_cond.notify_all()

                highest_known = max(remote_sent, remote_delivered)
                if highest_known > state.delivered_seq:
                    nacks.append(
                        MulticastNack(
                            epoch=self.epoch,
                            group_id=group_id,
                            requester_id=self.node_id,
                            from_seq=state.delivered_seq + 1,
                            to_seq=highest_known,
                        )
                    )

        for nack in nacks:
            self.logger.info(
                "Heartbeat gap on %s: requesting seq %s..%s",
                nack.group_id,
                nack.from_seq,
                nack.to_seq,
            )
            self.transport.send(nack)

    def _gc_history(self, state: _GroupState):
        """Discard buffered history entries already acknowledged by every group member."""
        if not state.members:
            return
        if not all(m in state.acked_by for m in state.members):
            return
        min_acked = min(state.acked_by[m] for m in state.members)
        for seq in [s for s in state.history if s <= min_acked]:
            del state.history[seq]

    def _heartbeat_loop(self):
        while not self._stop_event.wait(self.heartbeat_interval):
            with self._lock:
                group_seqs = {
                    gid: (
                        max(state.next_seq, state.delivered_seq),
                        state.acked_by.get(self.node_id, 0),
                    )
                    for gid, state in self._groups.items()
                    if self.node_id in state.members
                }
                epoch = self.epoch
            if group_seqs:
                self.transport.send(
                    MulticastHeartbeat(
                        epoch=epoch,
                        sender_id=self.node_id,
                        group_seqs=group_seqs,
                    )
                )

    def _delivery_loop(self):
        while True:
            try:
                item = self._delivery_queue.get(timeout=0.2)
            except Empty:
                if self._stop_event.is_set():
                    break
                continue
            if item is None:
                break
            group_id, seq, payload, send_ack = item
            delivered_ok = True
            if self._on_deliver_cb is not None:
                try:
                    self._on_deliver_cb(group_id, seq, payload)
                except Exception as exc:
                    delivered_ok = False
                    self.logger.error("Delivery callback failed: %s", exc)

            if not delivered_ok:
                continue

            ack: MulticastAck | None = None
            with self._lock:
                state = self._groups.get(group_id)
                if state is not None and self.node_id in state.members:
                    prev = state.acked_by.get(self.node_id, 0)
                    if seq > prev:
                        state.acked_by[self.node_id] = seq
                        self._gc_history(state)
                        self._ack_cond.notify_all()
                    if send_ack:
                        ack = MulticastAck(
                            epoch=self.epoch,
                            group_id=group_id,
                            sender_id=self.node_id,
                            delivered_seq=state.acked_by[self.node_id],
                        )

            if ack is not None and self._running:
                self.transport.send(ack)
