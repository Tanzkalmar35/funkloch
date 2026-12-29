from __future__ import annotations

import contextlib
import logging
import random
import socket
from collections.abc import Callable
from threading import Lock, Thread, Timer

from multicast.messages import MulticastPacket, decode_packet, encode_packet

DEFAULT_MULTICAST_GROUP = "239.255.42.1"
DEFAULT_MULTICAST_PORT = 5007
BUFFER_SIZE = 64 * 1024

logger = logging.getLogger(__name__)


class UdpMulticastTransport:
    def __init__(
        self,
        group_ip: str = DEFAULT_MULTICAST_GROUP,
        port: int = DEFAULT_MULTICAST_PORT,
        interface_ip: str = "0.0.0.0",
        ttl: int = 1,
        loss_prob: float = 0.0,
        max_delay_s: float = 0.0,
    ):
        self.group_ip = group_ip
        self.port = port
        self.interface_ip = interface_ip
        self.ttl = ttl
        self.loss_prob = loss_prob
        self.max_delay_s = max_delay_s

        self._on_packet: Callable[[MulticastPacket], None] | None = None
        self._running = False
        self._recv_sock: socket.socket | None = None
        self._send_sock: socket.socket | None = None
        self._thread: Thread | None = None

    def start(self, on_packet: Callable[[MulticastPacket], None]):
        self._on_packet = on_packet
        self._running = True

        recv_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        recv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            with contextlib.suppress(OSError):
                recv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)

        recv_sock.bind(("", self.port))
        membership = socket.inet_aton(self.group_ip) + socket.inet_aton(self.interface_ip)
        recv_sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
        recv_sock.settimeout(0.2)
        self._recv_sock = recv_sock

        send_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        send_sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, self.ttl)
        send_sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
        if self.interface_ip != "0.0.0.0":
            send_sock.setsockopt(
                socket.IPPROTO_IP,
                socket.IP_MULTICAST_IF,
                socket.inet_aton(self.interface_ip),
            )
        self._send_sock = send_sock

        self._thread = Thread(target=self._recv_loop, daemon=True)
        self._thread.start()

    def send(self, packet: MulticastPacket):
        if not self._running or self._send_sock is None:
            return
        data = encode_packet(packet)
        with contextlib.suppress(OSError):
            self._send_sock.sendto(data, (self.group_ip, self.port))

    def _recv_loop(self):
        assert self._recv_sock is not None
        while self._running:
            try:
                data, _addr = self._recv_sock.recvfrom(BUFFER_SIZE)
            except TimeoutError:
                continue
            except OSError:
                break

            try:
                packet = decode_packet(data)
            except Exception as exc:
                logger.debug("Ignored invalid multicast datagram: %s", exc)
                continue

            # Optional fault injection for testing and demos.
            if self.loss_prob > 0.0 and random.random() < self.loss_prob:
                logger.debug("Simulated packet drop: %s", packet)
                continue

            if self.max_delay_s > 0.0:
                delay = random.uniform(0.0, self.max_delay_s)
                Timer(delay, self._dispatch, args=(packet,)).start()
            else:
                self._dispatch(packet)

    def _dispatch(self, packet: MulticastPacket):
        if self._running and self._on_packet is not None:
            self._on_packet(packet)

    def stop(self):
        self._running = False
        if self._recv_sock is not None:
            with contextlib.suppress(OSError):
                membership = socket.inet_aton(self.group_ip) + socket.inet_aton(self.interface_ip)
                self._recv_sock.setsockopt(
                    socket.IPPROTO_IP, socket.IP_DROP_MEMBERSHIP, membership
                )
            self._recv_sock.close()
            self._recv_sock = None
        if self._send_sock is not None:
            self._send_sock.close()
            self._send_sock = None
        if self._thread is not None:
            self._thread.join(timeout=1.0)
            self._thread = None


class InMemoryBus:
    """In-memory multicast bus for deterministic tests without real sockets."""

    def __init__(self):
        self._lock = Lock()
        self._transports: dict[str, InMemoryTransport] = {}
        self.drop_rules: list[Callable[[str, MulticastPacket], bool]] = []

    def create_transport(self, node_id: str) -> InMemoryTransport:
        transport = InMemoryTransport(self, node_id)
        with self._lock:
            self._transports[node_id] = transport
        return transport

    def remove_transport(self, node_id: str):
        with self._lock:
            self._transports.pop(node_id, None)

    def broadcast(self, packet: MulticastPacket):
        # Round-trip through serialization so tests cover encoding too.
        raw = encode_packet(packet)
        with self._lock:
            targets = list(self._transports.items())

        for node_id, transport in targets:
            copy = decode_packet(raw)
            if any(rule(node_id, copy) for rule in self.drop_rules):
                continue
            transport.receive(copy)


class InMemoryTransport:
    def __init__(self, bus: InMemoryBus, node_id: str):
        self._bus = bus
        self.node_id = node_id
        self._on_packet: Callable[[MulticastPacket], None] | None = None
        self._running = False

    def start(self, on_packet: Callable[[MulticastPacket], None]):
        self._on_packet = on_packet
        self._running = True

    def send(self, packet: MulticastPacket):
        if self._running:
            self._bus.broadcast(packet)

    def receive(self, packet: MulticastPacket):
        if self._running and self._on_packet is not None:
            self._on_packet(packet)

    def stop(self):
        self._running = False
        self._bus.remove_transport(self.node_id)
