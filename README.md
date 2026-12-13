# agent-p2p-gossip-mesh

Decentralized P2P gossip mesh with PlumTree epidemic broadcast, cryptographic framing, and vector-clock anti-entropy for autonomous multi-agent swarms.

## Install

```bash
pip install "git+https://github.com/devsoniclk/agent-p2p-gossip-mesh.git"
```

## Features
- **PlumTree Broadcast Engine**: Dynamic spanning tree construction with redundant loop pruning.
- **Cryptographic Transport**: Ed25519 identity keypairs, SHA-256 digest validation, and AEAD encryption with replay prevention.
- **Anti-Entropy Engine**: Vector clock tracking and partition reconciliation.
- **Peer Scoring**: Latency, delivery, and verification tracking with automated quarantine.
- **FastMCP Protocol Suite**: Swarm broadcast tools for autonomous agents.

## Quick CLI
- `agent-p2p status`: View node status and tree topology.
- `agent-p2p simulate`: Run in-memory swarm epidemic broadcast simulation.
- `agent-p2p benchmark`: Measure signing and transport throughput.

## Automated Verification
Run tests with `python3 -m pytest -v`.
