"""FastMCP tool runner exposing decentralized P2P gossip mesh capabilities to AI agents."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from .models import GossipMessage
from .node import P2PMeshNode


class P2PMeshMCPServer:
    """In-process tool server exposing mesh broadcast and discovery tools to LLM swarms."""

    def __init__(self, node: Optional[P2PMeshNode] = None) -> None:
        self.node = node or P2PMeshNode()

    def get_node_status(self) -> Dict[str, Any]:
        """Return local node identity, stats, and connected peer counts."""
        plum = self.node.plumtree
        total_eager = sum(len(peers) for peers in plum.eager_peers.values())
        total_lazy = sum(len(peers) for peers in plum.lazy_peers.values())

        return {
            "node_id": self.node.node_id,
            "seq_counter": self.node.seq_counter,
            "active_topics": list(set(list(plum.eager_peers.keys()) + list(plum.lazy_peers.keys()))),
            "eager_tree_links": total_eager,
            "lazy_mesh_links": total_lazy,
            "total_messages_delivered": len(self.node.delivered_messages),
            "stats": {
                "eager_pushes_sent": plum.stats.eager_pushes_sent,
                "eager_pushes_received": plum.stats.eager_pushes_received,
                "lazy_announces_sent": plum.stats.lazy_announces_sent,
                "prunes_sent": plum.stats.prunes_sent,
                "grafts_sent": plum.stats.grafts_sent,
                "duplicates_detected": plum.stats.duplicates_detected,
            },
        }

    def publish_message(self, topic: str, payload: Any, ttl: int = 10) -> Dict[str, Any]:
        """Sign and broadcast a verified message across the swarm mesh."""
        msg = self.node.publish(topic=topic, payload=payload, ttl=ttl)
        return {
            "status": "broadcast",
            "message_id": msg.message_id,
            "topic": msg.topic,
            "seq": msg.seq,
            "origin": msg.origin,
            "timestamp": msg.timestamp,
        }

    def get_received_messages(self, topic: Optional[str] = None, limit: int = 20) -> List[Dict[str, Any]]:
        """Retrieve recent delivered messages, optionally filtered by topic."""
        msgs = self.node.delivered_messages
        if topic:
            msgs = [m for m in msgs if m.topic == topic]
        selected = msgs[-limit:]
        return [m.to_dict() for m in selected]

    def get_peer_topology(self) -> Dict[str, Any]:
        """Inspect the eager spanning tree and lazy gossip links per topic."""
        plum = self.node.plumtree
        topology: Dict[str, Any] = {}
        all_topics = set(list(plum.eager_peers.keys()) + list(plum.lazy_peers.keys()))
        for t in all_topics:
            topology[t] = {
                "eager_peers": list(plum.eager_peers.get(t, set())),
                "lazy_peers": list(plum.lazy_peers.get(t, set())),
            }
        return {
            "node_id": self.node.node_id,
            "topics": topology,
            "banned_peers": list(self.node.reputation.banned_peers),
        }

    def get_reputation_scores(self) -> List[Dict[str, Any]]:
        """Return ranking of all observed peers by composite trust score."""
        ranked = self.node.reputation.list_peers_by_rank()
        return [
            {
                "peer_id": s.peer_id,
                "score": s.compute_composite_score(),
                "state": s.state.value,
                "delivery_count": s.delivery_count,
                "duplicate_count": s.duplicate_count,
                "validation_failures": s.validation_failures,
                "avg_latency_ms": round(s.avg_latency_ms, 2),
            }
            for s in ranked
        ]
