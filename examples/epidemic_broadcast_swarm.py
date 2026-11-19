#!/usr/bin/env python3
"""Example: Epidemic Broadcast and PlumTree Spanning Tree Pruning across an 8-Agent Swarm."""

import time
from agent_p2p_mesh.node import MockNetworkMesh, P2PMeshNode


def main() -> None:
    print("=== Agent P2P Gossip Mesh: Epidemic Swarm Broadcast ===")

    mesh = MockNetworkMesh()
    nodes = [P2PMeshNode(node_id=f"agent-{i:02d}") for i in range(8)]

    for n in nodes:
        mesh.add_node(n)
        n.subscribe("mission-alpha")

    # Interconnect in ring topology with diagonal cross-links
    for i in range(8):
        nxt = (i + 1) % 8
        diag = (i + 4) % 8
        nodes[i].add_peer(nodes[nxt].node_id, topic="mission-alpha", is_eager=True)
        nodes[i].add_peer(nodes[diag].node_id, topic="mission-alpha", is_eager=True)

    print(f"Initialized {len(nodes)} autonomous agents with redundant overlay edges.")

    # Agent 0 broadcasts a mission directive
    directive = {
        "directive_id": "OP-OMEGA-99",
        "action": "COORDINATED_SWARM_INFERENCE",
        "timestamp": time.time(),
    }
    print(f"\n[agent-00] Broadcasting message: {directive['directive_id']}")
    nodes[0].publish("mission-alpha", directive)

    # Propagate through the mesh
    rounds = 0
    total_frames = 0
    while True:
        delivered = mesh.step()
        if delivered == 0:
            break
        rounds += 1
        total_frames += delivered
        print(f"Round {rounds}: Delivered {delivered} frames across the mesh.")

    print(f"\nBroadcast reached quiescence in {rounds} rounds ({total_frames} total frames).")

    # Delivery verification
    all_delivered = all(
        any(m.payload.get("directive_id") == "OP-OMEGA-99" for m in n.delivered_messages)
        for n in nodes
    )
    print(f"Swarm delivery rate: {'100% SUCCESS' if all_delivered else 'PARTIAL'}")

    # Metrics on PlumTree pruning
    total_prunes = sum(n.plumtree.stats.prunes_sent for n in nodes)
    print(f"Redundant graph cycles pruned: {total_prunes} PRUNE frames executed.")
    print("Tree overlay optimized to minimal spanning tree.\n")


if __name__ == "__main__":
    main()
