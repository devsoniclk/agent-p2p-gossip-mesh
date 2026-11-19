"""Agent P2P Gossip Mesh package.

Decentralized Peer-to-Peer Gossip Protocol Mesh, Noise Stream Framing,
PlumTree Epidemic Broadcast & Anti-Entropy State Reconciliation for Autonomous Multi-Agent Swarms.
"""

from .anti_entropy import AntiEntropyEngine
from .crypto import CryptoEngine, PeerKeyPair
from .mcp_server import P2PMeshMCPServer
from .models import (
    FrameType,
    GossipMessage,
    PeerScore,
    PeerState,
    ProtocolFrame,
    VectorClock,
)
from .node import MockNetworkMesh, P2PMeshNode
from .plumtree import PlumTreeEngine, PlumTreeStats
from .scoring import PeerReputationManager

__version__ = "0.1.0"
__all__ = [
    "AntiEntropyEngine",
    "CryptoEngine",
    "FrameType",
    "GossipMessage",
    "MockNetworkMesh",
    "P2PMeshMCPServer",
    "P2PMeshNode",
    "PeerKeyPair",
    "PeerReputationManager",
    "PeerScore",
    "PeerState",
    "PlumTreeEngine",
    "PlumTreeStats",
    "ProtocolFrame",
    "VectorClock",
]
