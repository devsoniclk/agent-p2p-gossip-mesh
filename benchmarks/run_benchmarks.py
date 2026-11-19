#!/usr/bin/env python3
"""Performance and Throughput Benchmarks for Agent P2P Gossip Mesh."""

import time
from agent_p2p_mesh.crypto import CryptoEngine, SecureSession
from agent_p2p_mesh.models import GossipMessage
from agent_p2p_mesh.node import MockNetworkMesh, P2PMeshNode
from rich.console import Console
from rich.table import Table

console = Console()


def benchmark_signing(iterations: int = 5000) -> None:
    crypto = CryptoEngine()
    msg = GossipMessage(topic="bench", payload={"value": 100}, origin="bench", seq=1)

    t0 = time.perf_counter()
    for i in range(iterations):
        msg.seq = i
        crypto.sign_message(msg)
    elapsed = time.perf_counter() - t0

    ops_sec = iterations / elapsed
    return ops_sec, (elapsed / iterations) * 1e6


def benchmark_verification(iterations: int = 5000) -> None:
    crypto = CryptoEngine()
    msg = GossipMessage(topic="bench", payload={"value": 100}, origin="bench", seq=1)
    crypto.sign_message(msg)

    t0 = time.perf_counter()
    for _ in range(iterations):
        crypto.verify_message(msg)
    elapsed = time.perf_counter() - t0

    ops_sec = iterations / elapsed
    return ops_sec, (elapsed / iterations) * 1e6


def benchmark_aead_framing(iterations: int = 10000) -> None:
    key = b"\x42" * 32
    session_init = SecureSession(session_key=key, is_initiator=True)
    session_resp = SecureSession(session_key=key, is_initiator=False)
    data = b'{"agent": "worker-1", "action": "INFER", "params": {"k": 5}}'

    t0 = time.perf_counter()
    for _ in range(iterations):
        n, ct = session_init.encrypt_frame(data)
        session_resp.decrypt_frame(n, ct)
    elapsed = time.perf_counter() - t0

    ops_sec = iterations / elapsed
    return ops_sec, (elapsed / iterations) * 1e6


def benchmark_mesh_broadcast(swarm_size: int = 20, message_count: int = 10) -> None:
    mesh = MockNetworkMesh()
    nodes = [P2PMeshNode(node_id=f"agent-{i:02d}") for i in range(swarm_size)]

    for n in nodes:
        mesh.add_node(n)
        n.subscribe("bench-topic")

    for i in range(swarm_size):
        nxt = (i + 1) % swarm_size
        chord = (i + 3) % swarm_size
        nodes[i].add_peer(nodes[nxt].node_id, "bench-topic")
        nodes[i].add_peer(nodes[chord].node_id, "bench-topic")

    t0 = time.perf_counter()
    for m in range(message_count):
        nodes[m % swarm_size].publish("bench-topic", {"index": m, "payload": "bench-data"})
    total_frames = mesh.run_until_quiescence()
    elapsed = time.perf_counter() - t0

    return swarm_size * message_count, total_frames, elapsed * 1000


def main() -> None:
    console.print("[bold cyan]=== Running Agent P2P Gossip Mesh Benchmarks ===[/bold cyan]\n")

    table = Table(title="Micro-Benchmarks & Swarm Throughput", border_style="cyan")
    table.add_column("Benchmark Operation", style="bold yellow")
    table.add_column("Throughput / Total", style="green")
    table.add_column("Mean Latency", style="magenta")

    # 1. Ed25519 Signing
    ops_sign, lat_sign = benchmark_signing()
    table.add_row("Ed25519 Message Signing", f"{ops_sign:,.0f} ops/sec", f"{lat_sign:.2f} µs/op")

    # 2. Ed25519 Verification
    ops_verify, lat_verify = benchmark_verification()
    table.add_row("Ed25519 Signature Verification", f"{ops_verify:,.0f} ops/sec", f"{lat_verify:.2f} µs/op")

    # 3. AEAD AES-GCM Framing
    ops_aead, lat_aead = benchmark_aead_framing()
    table.add_row("AES-256-GCM Framing + Replay Check", f"{ops_aead:,.0f} frames/sec", f"{lat_aead:.2f} µs/frame")

    # 4. Swarm Multicast
    deliveries, frames, dur_ms = benchmark_mesh_broadcast(swarm_size=20, message_count=10)
    table.add_row(
        "20-Node Swarm Multicast (10 msgs)",
        f"{deliveries} deliveries ({frames} frames)",
        f"{dur_ms:.2f} ms total",
    )

    console.print(table)
    console.print("\n[bold green]All benchmarks completed successfully![/bold green]")


if __name__ == "__main__":
    main()
