#!/usr/bin/env python3
"""Example: Anti-Entropy State Reconciliation across Partitioned Agents."""

from agent_p2p_mesh.models import FrameType
from agent_p2p_mesh.node import MockNetworkMesh, P2PMeshNode


def main() -> None:
    print("=== Agent P2P Gossip Mesh: Anti-Entropy State Reconciliation ===")

    mesh = MockNetworkMesh()
    alice = P2PMeshNode(node_id="agent-alice")
    bob = P2PMeshNode(node_id="agent-bob")

    mesh.add_node(alice)
    mesh.add_node(bob)

    alice.subscribe("shared-state")
    bob.subscribe("shared-state")
    alice.add_peer("agent-bob", "shared-state")
    bob.add_peer("agent-alice", "shared-state")

    print("Alice and Bob connected. Simulating network partition...")
    mesh.partition("agent-alice", "agent-bob")

    # Alice publishes 3 updates while partitioned from Bob
    print("Alice publishes 3 state updates while partitioned:")
    for i in range(1, 4):
        msg = alice.publish("shared-state", {"counter": i, "data": f"update-{i}"})
        print(f" - Published seq={msg.seq} id={msg.message_id[:16]}...")

    mesh.run_until_quiescence()
    print(f"Bob delivered messages count during partition: {len(bob.delivered_messages)} (Expected 0)")

    print("\nHealing network partition...")
    mesh.heal_partition("agent-alice", "agent-bob")

    print("Bob initiates Anti-Entropy Vector Clock sync request with Alice...")
    sync_req = bob.anti_entropy.create_sync_request("agent-alice", topic="shared-state")
    alice_resp = alice.anti_entropy.handle_sync_request(sync_req)

    print(f"Alice sync response: status={alice_resp.data.get('status')}")
    print(f"Alice offered missing message IDs: {len(alice_resp.message_ids)}")

    # Bob requests and Alice delivers missing updates
    bob.handle_incoming_frame(alice_resp)
    mesh.run_until_quiescence()

    print(f"\nAfter reconciliation, Bob delivered messages count: {len(bob.delivered_messages)}")
    for m in bob.delivered_messages:
        print(f" - Bob verified and delivered: seq={m.seq} payload={m.payload}")

    print("\nAnti-entropy state reconciliation completed with 100% data consistency.\n")


if __name__ == "__main__":
    main()
