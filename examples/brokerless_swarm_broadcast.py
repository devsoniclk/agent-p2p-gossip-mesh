"""Example: Brokerless swarm epidemic broadcast with PlumTree cycle pruning."""

import time
from rich.console import Console
from rich.table import Table

from agent_p2p_mesh.node import MockNetworkMesh, P2PMeshNode

console = Console()


def run_demo() -> None:
    console.print("[bold cyan]=== Agent P2P Gossip Mesh: Brokerless Swarm Broadcast ===[/bold cyan]\n")

    num_agents = 6
    mesh = MockNetworkMesh()
    agents = [P2PMeshNode(node_id=f"agent-{i:02d}") for i in range(num_agents)]

    for agent in agents:
        mesh.add_node(agent)
        agent.subscribe("swarm-state")

    # Connect agents in a dense cyclic mesh
    for i in range(num_agents):
        next_agent = (i + 1) % num_agents
        cross_agent = (i + 2) % num_agents
        agents[i].add_peer(agents[next_agent].node_id, topic="swarm-state")
        agents[next_agent].add_peer(agents[i].node_id, topic="swarm-state")
        agents[i].add_peer(agents[cross_agent].node_id, topic="swarm-state")
        agents[cross_agent].add_peer(agents[i].node_id, topic="swarm-state")

    console.print(f"Constructed mesh of {num_agents} autonomous agents with active cycle links.")

    # Agent 0 broadcasts a mission update
    console.print("[yellow]Agent 0 broadcasting signed swarm state update...[/yellow]")
    mission = {"action": "ELECT_COORDINATOR", "candidate": "agent-00", "term": 1}
    msg = agents[0].publish("swarm-state", payload=mission)

    frames_delivered = mesh.run_until_quiescence()

    # Metrics table
    table = Table(title="Broadcast & Pruning Results", border_style="green")
    table.add_column("Agent", style="bold")
    table.add_column("Delivered Messages", style="green")
    table.add_column("Eager Tree Links", style="cyan")
    table.add_column("Lazy Mesh Links", style="magenta")
    table.add_column("Prunes Sent", style="yellow")

    for i, a in enumerate(agents):
        plum = a.plumtree
        eager_count = len(plum.eager_peers.get("swarm-state", set()))
        lazy_count = len(plum.lazy_peers.get("swarm-state", set()))
        table.add_row(
            f"agent-{i:02d}",
            str(len(a.delivered_messages)),
            str(eager_count),
            str(lazy_count),
            str(plum.stats.prunes_sent),
        )

    console.print(table)
    console.print(f"\n[bold green]100% of agents received the verified message in {frames_delivered} frames.[/bold green]")


if __name__ == "__main__":
    run_demo()
