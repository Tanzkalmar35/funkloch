import argparse
import logging
import sys
import time

from multicast.messages import MulticastData
from multicast.service import ReliableOrderedMulticast
from multicast.transport import (
    DEFAULT_MULTICAST_GROUP,
    DEFAULT_MULTICAST_PORT,
    InMemoryBus,
    UdpMulticastTransport,
)


def run_demo(
    use_in_memory: bool,
    loss_prob: float,
    max_delay_s: float,
    count: int,
    interface_ip: str = "0.0.0.0",
):
    logging.basicConfig(
        stream=sys.stdout,
        format="[%(levelname)-.1s] %(name)s: %(message)s",
        level=logging.INFO,
    )

    node_ids = ["server-1", "server-2", "server-3"]
    members = set(node_ids)
    group_id = "chat:general"
    delivered: dict[str, list[tuple[int, str]]] = {nid: [] for nid in node_ids}
    nodes: dict[str, ReliableOrderedMulticast] = {}
    bus = InMemoryBus() if use_in_memory else None

    for nid in node_ids:
        if bus is not None:
            transport = bus.create_transport(nid)
        else:
            # Inject packet loss and jitter only on replicas so recovery is clearly visible.
            is_replica = nid != "server-1"
            transport = UdpMulticastTransport(
                group_ip=DEFAULT_MULTICAST_GROUP,
                port=DEFAULT_MULTICAST_PORT,
                interface_ip=interface_ip,
                loss_prob=loss_prob if is_replica else 0.0,
                max_delay_s=max_delay_s if is_replica else 0.0,
            )

        node = ReliableOrderedMulticast(
            node_id=nid,
            transport=transport,
            epoch=1,
            heartbeat_interval=0.4,
            ack_timeout=4.0,
        )
        node.update_membership(1, group_id, members, sequencer_id="server-1")
        node.on_deliver(
            lambda _gid, seq, payload, n=nid: delivered[n].append((seq, payload))
        )
        node.start()
        nodes[nid] = node

    try:
        mode = "in-memory" if use_in_memory else f"UDP multicast {DEFAULT_MULTICAST_GROUP}:{DEFAULT_MULTICAST_PORT}"
        print(f"\n--- Scenario 1: Replicating {count} messages ({mode}, loss={loss_prob:.0%}, jitter={max_delay_s}s) ---")

        for i in range(1, count + 1):
            text = f"chat update #{i}"
            seq = nodes["server-1"].multicast(group_id, text)
            print(f"[server-1] sent seq={seq}: {text}")
            time.sleep(0.08)

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if all(len(delivered[nid]) == count for nid in node_ids):
                break
            time.sleep(0.05)

        print("\nDelivered order after recovery:")
        for nid in node_ids:
            print(f"  {nid}: {delivered[nid]}")

        all_equal = delivered["server-1"] == delivered["server-2"] == delivered["server-3"]
        print(f"All replicas identical & totally ordered: {all_equal}")

        print("\n--- Scenario 2: Sequencer crash mid-replication (peer retransmission) ---")
        # Disable random loss now and simulate a targeted drop on server-3 only.
        if bus is not None:
            dropped = {"done": False}

            def drop_once(target, pkt):
                if (
                    not dropped["done"]
                    and target == "server-3"
                    and isinstance(pkt, MulticastData)
                    and pkt.seq == count + 1
                ):
                    dropped["done"] = True
                    return True
                return False

            bus.drop_rules.append(drop_once)
        else:
            nodes["server-2"].transport.loss_prob = 0.0
            nodes["server-2"].transport.max_delay_s = 0.0
            nodes["server-3"].transport.loss_prob = 1.0
            nodes["server-3"].transport.max_delay_s = 0.0

        nodes["server-1"].multicast(group_id, f"chat update #{count + 1} (before crash)")

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and len(delivered["server-2"]) < count + 1:
            time.sleep(0.02)

        print(f"[server-1] CRASHING now! (server-2 has {len(delivered['server-2'])}, server-3 has {len(delivered['server-3'])})")
        nodes["server-1"].stop()

        if bus is None:
            # Re-enable reception on server-3 so it can recover from server-2.
            nodes["server-3"].transport.loss_prob = 0.0

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and len(delivered["server-3"]) < count + 1:
            time.sleep(0.05)

        print(f"  server-2: {delivered['server-2'][-2:]}")
        print(f"  server-3: {delivered['server-3'][-2:]}")
        print(f"Replicas agreed despite owner crash: {delivered['server-2'] == delivered['server-3']}")
    finally:
        for node in nodes.values():
            node.stop()


def main():
    parser = argparse.ArgumentParser(description="Reliable Ordered Multicast demo")
    parser.add_argument("--in-memory", action="store_true", help="Use in-memory bus instead of UDP multicast")
    parser.add_argument("--loss", type=float, default=0.25, help="Simulated packet loss probability on replicas")
    parser.add_argument("--delay", type=float, default=0.12, help="Max random receive jitter in seconds")
    parser.add_argument("--count", type=int, default=8, help="Number of messages to replicate")
    parser.add_argument("--interface", default="0.0.0.0", help="Local interface IP for multicast")
    args = parser.parse_args()

    run_demo(args.in_memory, args.loss, args.delay, args.count, args.interface)


if __name__ == "__main__":
    main()
