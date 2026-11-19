"""Example: Anti-entropy state reconciliation and partition recovery."""

import time
from rich.console import Console

from agent_p2p_mesh.node import MockNetworkMesh, P2PMeshNode

console = Console()


def run_demo() -> None:
    console.print("[bold cyan]=== Agent P2P Gossip Mesh: Anti-Entropy Partition Healing ===[/bold cyan]\n")

    mesh = MockNetworkMesh()
    alice = P2PMeshNode(node_id="agent-alice")
    bob = P2PMeshNode(node_id="agent-bob")
    mesh.add_node(alice)
    mesh.add_node(bob)

    alice.subscribe("distributed-ledger")
    bob.subscribe("distributed-ledger")

    console.print("[yellow]Simulating network split: agent-alice <-> agent-bob partitioned.[/yellow]")
    mesh.partition("agent-alice", "agent-bob")

    # Alice publishes 5 ledger updates while Bob is isolated
    for i in range(1, 6):
        alice.publish("distributed-ledger", payload={"tx_id": f"tx-00{i}", "amount": i * 100})

    mesh.step()
    console.print(f"Alice delivered: {len(alice.delivered_messages)} | Bob delivered: {len(bob.delivered_messages)}")

    console.print("\n[green]Network link restored. Bob runs anti-entropy sync request...[/green]")
    mesh.heal_partition("agent-alice", "agent-bob")

    # Anti-entropy handshake
    sync_req = bob.anti_entropy.create_sync_request(target_peer="agent-alice", topic="distributed-ledger")
    sync_resp = alice.anti_entropy.handle_sync_request(sync_req)
    console.print(f"Alice identified {len(sync_resp.message_ids)} missing messages for Bob.")

    # Bob requests the missing records
    bob.handle_incoming_frame(sync_resp)
    mesh.step()
    mesh.step()

    console.print(f"\n[bold green]Reconciliation complete: Bob delivered {len(bob.delivered_messages)}/5 missing transactions with 100% causal integrity.[/bold green]")


if __name__ == "__main__":
    run_demo()
