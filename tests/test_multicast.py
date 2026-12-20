import time

import pytest

from multicast.messages import MulticastData, MulticastNack
from multicast.service import ReliableOrderedMulticast
from multicast.transport import InMemoryBus, UdpMulticastTransport


def wait_until(predicate, timeout: float = 2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    assert predicate()


def build_cluster(bus: InMemoryBus, node_ids: list[str], heartbeat_interval: float = 0.0):
    nodes: dict[str, ReliableOrderedMulticast] = {}
    delivered: dict[str, list[tuple[str, int, object]]] = {}
    members = set(node_ids)

    for node_id in node_ids:
        delivered[node_id] = []
        node = ReliableOrderedMulticast(
            node_id=node_id,
            transport=bus.create_transport(node_id),
            epoch=1,
            heartbeat_interval=heartbeat_interval,
        )
        node.update_membership(1, "chat:general", members, sequencer_id=node_ids[0])
        node.on_deliver(
            lambda gid, seq, payload, nid=node_id: delivered[nid].append((gid, seq, payload))
        )
        node.start()
        nodes[node_id] = node

    return nodes, delivered


def stop_cluster(nodes: dict[str, ReliableOrderedMulticast]):
    for node in nodes.values():
        node.stop()


def test_in_order_delivery_across_replicas():
    bus = InMemoryBus()
    nodes, delivered = build_cluster(bus, ["s1", "s2", "s3"])
    try:
        nodes["s1"].multicast("chat:general", "first")
        nodes["s1"].multicast("chat:general", "second")
        nodes["s1"].multicast("chat:general", "third")

        expected = [
            ("chat:general", 1, "first"),
            ("chat:general", 2, "second"),
            ("chat:general", 3, "third"),
        ]
        wait_until(lambda: all(delivered[n] == expected for n in nodes))
    finally:
        stop_cluster(nodes)


def test_out_of_order_uses_holdback_queue():
    bus = InMemoryBus()
    nodes, delivered = build_cluster(bus, ["s1", "s2"])
    try:
        # Feed seq 2 before seq 1 directly into s2 without triggering retransmits from s1.
        bus.drop_rules.append(lambda target, pkt: isinstance(pkt, MulticastNack))

        msg1 = MulticastData(1, "chat:general", 1, "s1", "one")
        msg2 = MulticastData(1, "chat:general", 2, "s1", "two")

        nodes["s2"]._handle_packet(msg2)
        time.sleep(0.05)
        assert delivered["s2"] == []
        assert 2 in nodes["s2"]._groups["chat:general"].holdback

        nodes["s2"]._handle_packet(msg1)
        wait_until(
            lambda: delivered["s2"]
            == [("chat:general", 1, "one"), ("chat:general", 2, "two")]
        )
        assert nodes["s2"]._groups["chat:general"].holdback == {}
    finally:
        stop_cluster(nodes)


def test_duplicate_messages_are_ignored():
    bus = InMemoryBus()
    nodes, delivered = build_cluster(bus, ["s1", "s2"])
    try:
        msg1 = MulticastData(1, "chat:general", 1, "s1", "hello")
        nodes["s2"]._handle_packet(msg1)
        nodes["s2"]._handle_packet(msg1)

        wait_until(lambda: delivered["s2"] == [("chat:general", 1, "hello")])
        time.sleep(0.05)
        assert delivered["s2"] == [("chat:general", 1, "hello")]
    finally:
        stop_cluster(nodes)


def test_lost_message_recovered_via_nack():
    bus = InMemoryBus()
    dropped = {"done": False}

    def drop_first_seq1_for_s3(target, pkt):
        if (
            not dropped["done"]
            and target == "s3"
            and isinstance(pkt, MulticastData)
            and pkt.seq == 1
        ):
            dropped["done"] = True
            return True
        return False

    bus.drop_rules.append(drop_first_seq1_for_s3)
    nodes, delivered = build_cluster(bus, ["s1", "s2", "s3"])
    try:
        nodes["s1"].multicast("chat:general", "m1")
        nodes["s1"].multicast("chat:general", "m2")

        expected = [("chat:general", 1, "m1"), ("chat:general", 2, "m2")]
        wait_until(lambda: all(delivered[n] == expected for n in nodes))
    finally:
        stop_cluster(nodes)


def test_lost_last_message_recovered_via_heartbeat():
    bus = InMemoryBus()
    dropped = {"done": False}

    def drop_first_seq1_for_s2(target, pkt):
        if (
            not dropped["done"]
            and target == "s2"
            and isinstance(pkt, MulticastData)
            and pkt.seq == 1
        ):
            dropped["done"] = True
            return True
        return False

    bus.drop_rules.append(drop_first_seq1_for_s2)
    nodes, delivered = build_cluster(bus, ["s1", "s2"], heartbeat_interval=0.05)
    try:
        nodes["s1"].multicast("chat:general", "only-message")

        wait_until(
            lambda: delivered["s2"] == [("chat:general", 1, "only-message")]
        )
    finally:
        stop_cluster(nodes)


def test_owner_crash_agreement_via_peer_retransmission():
    bus = InMemoryBus()
    dropped = {"done": False}

    def drop_seq2_for_s3_once(target, pkt):
        if (
            not dropped["done"]
            and target == "s3"
            and isinstance(pkt, MulticastData)
            and pkt.seq == 2
        ):
            dropped["done"] = True
            return True
        return False

    bus.drop_rules.append(drop_seq2_for_s3_once)
    nodes, delivered = build_cluster(bus, ["s1", "s2", "s3"], heartbeat_interval=0.05)
    try:
        nodes["s1"].multicast("chat:general", "m1", wait_for_acks=True)
        nodes["s1"].multicast("chat:general", "m2")

        wait_until(lambda: len(delivered["s2"]) == 2)
        assert len(delivered["s3"]) == 1

        # Simulate sequencer crash before s3 gets seq 2.
        nodes["s1"].stop()

        # s3 should recover seq 2 from replica s2 via heartbeat + NACK.
        expected = [("chat:general", 1, "m1"), ("chat:general", 2, "m2")]
        wait_until(lambda: delivered["s3"] == expected)
    finally:
        stop_cluster(nodes)


def test_wrong_epoch_messages_are_dropped():
    bus = InMemoryBus()
    nodes, delivered = build_cluster(bus, ["s1", "s2"])
    try:
        stale = MulticastData(epoch=99, group_id="chat:general", seq=1, sender_id="s1", payload="stale")
        nodes["s2"]._handle_packet(stale)
        time.sleep(0.05)
        assert delivered["s2"] == []
    finally:
        stop_cluster(nodes)


def test_sync_ack_waits_for_all_replicas():
    bus = InMemoryBus()
    nodes, delivered = build_cluster(bus, ["s1", "s2", "s3"])
    try:
        seq = nodes["s1"].multicast("chat:general", "commit-me", wait_for_acks=True, timeout=1.0)
        assert seq == 1
        wait_until(lambda: all(len(delivered[n]) == 1 for n in nodes))

        # Now drop all packets to s3 so sync ack must time out.
        bus.drop_rules.append(lambda target, _pkt: target == "s3")
        with pytest.raises(TimeoutError):
            nodes["s1"].multicast("chat:general", "cannot-commit", wait_for_acks=True, timeout=0.15)
    finally:
        stop_cluster(nodes)


def test_history_garbage_collection():
    bus = InMemoryBus()
    nodes, _delivered = build_cluster(bus, ["s1", "s2", "s3"])
    try:
        nodes["s1"].multicast("chat:general", "m1", wait_for_acks=True)
        nodes["s1"].multicast("chat:general", "m2", wait_for_acks=True)

        # Once all replicas have acknowledged seq 2, s1 can discard buffered history.
        wait_until(lambda: nodes["s1"]._groups["chat:general"].history == {})
    finally:
        stop_cluster(nodes)


def test_promoted_replica_continues_sequence():
    bus = InMemoryBus()
    nodes, delivered = build_cluster(bus, ["s1", "s2", "s3"])
    try:
        nodes["s1"].multicast("chat:general", "m1", wait_for_acks=True)
        nodes["s1"].stop()

        # Promote s2 in epoch 2.
        for nid in ("s2", "s3"):
            nodes[nid].update_membership(2, "chat:general", {"s2", "s3"}, sequencer_id="s2")

        seq = nodes["s2"].multicast("chat:general", "m2", wait_for_acks=True)
        assert seq == 2

        expected = [("chat:general", 1, "m1"), ("chat:general", 2, "m2")]
        wait_until(lambda: delivered["s2"] == expected and delivered["s3"] == expected)
    finally:
        stop_cluster(nodes)


def test_udp_multicast_loopback_end_to_end():
    port = 51427
    nodes: dict[str, ReliableOrderedMulticast] = {}
    delivered: dict[str, list[tuple[str, int, object]]] = {}
    members = {"s1", "s2", "s3"}

    try:
        for nid in ("s1", "s2", "s3"):
            delivered[nid] = []
            transport = UdpMulticastTransport(
                group_ip="239.255.42.99",
                port=port,
                interface_ip="0.0.0.0",
            )
            node = ReliableOrderedMulticast(nid, transport, epoch=1, heartbeat_interval=0.1)
            node.update_membership(1, "chat:udp", members, sequencer_id="s1")
            node.on_deliver(
                lambda gid, seq, payload, n=nid: delivered[n].append((gid, seq, payload))
            )
            node.start()
            nodes[nid] = node

        for i in range(1, 5):
            nodes["s1"].multicast("chat:udp", f"msg-{i}", wait_for_acks=True, timeout=2.0)

        expected = [("chat:udp", i, f"msg-{i}") for i in range(1, 5)]
        wait_until(lambda: all(delivered[n] == expected for n in nodes), timeout=3.0)
    except OSError as exc:
        pytest.skip(f"UDP multicast loopback unavailable in this environment: {exc}")
    finally:
        stop_cluster(nodes)
