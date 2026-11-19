"""Autonomous P2P Mesh Node coordinating transport, crypto, overlay, and reconciliation."""

from __future__ import annotations

import collections
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from .anti_entropy import AntiEntropyEngine
from .crypto import CryptoEngine, PeerKeyPair
from .models import FrameType, GossipMessage, PeerState, ProtocolFrame
from .plumtree import PlumTreeEngine
from .scoring import PeerReputationManager


class P2PMeshNode:
    """Decentralized peer node operating in an autonomous agent swarm."""

    def __init__(
        self,
        node_id: Optional[str] = None,
        keypair: Optional[PeerKeyPair] = None,
        graft_timeout: float = 0.05,
    ) -> None:
        self.crypto = CryptoEngine(keypair=keypair)
        self.node_id = node_id or self.crypto.peer_id

        self.plumtree = PlumTreeEngine(node_id=self.node_id, graft_timeout=graft_timeout)
        self.anti_entropy = AntiEntropyEngine(node_id=self.node_id)
        self.reputation = PeerReputationManager()

        self.seq_counter = 0
        self.subscribers: Dict[str, List[Callable[[GossipMessage], None]]] = collections.defaultdict(list)
        self.delivered_messages: List[GossipMessage] = []

        # Outbox of frames awaiting network transmission: (target_peer_id, ProtocolFrame)
        self.outbox: List[Tuple[str, ProtocolFrame]] = []

    def subscribe(self, topic: str, callback: Optional[Callable[[GossipMessage], None]] = None) -> None:
        if callback:
            self.subscribers[topic].append(callback)
        # Ensure topic exists in plumtree
        if topic not in self.plumtree.eager_peers:
            self.plumtree.eager_peers[topic] = set()
            self.plumtree.lazy_peers[topic] = set()

    def add_peer(self, peer_id: str, topic: str = "default", is_eager: bool = True) -> None:
        if self.reputation.is_banned(peer_id):
            return
        self.plumtree.add_peer(peer_id, topic=topic, is_eager=is_eager)
        self.reputation.get_or_create(peer_id)

    def publish(self, topic: str, payload: Any, ttl: int = 10) -> GossipMessage:
        """Create, sign, and broadcast a verified gossip message to the swarm."""
        self.seq_counter += 1
        msg = GossipMessage(
            topic=topic,
            payload=payload,
            origin=self.node_id,
            seq=self.seq_counter,
            ttl=ttl,
            hops=0,
        )
        self.crypto.sign_message(msg)

        # Mark seen locally
        self.plumtree.mark_seen(msg)
        self.anti_entropy.record_message(msg)
        self.delivered_messages.append(msg)

        # Deliver to local subscribers
        for cb in self.subscribers.get(topic, []):
            try:
                cb(msg)
            except Exception:
                pass

        # Push eager frames to all eager peers for this topic
        eager_targets = list(self.plumtree.eager_peers.get(topic, set()))
        for peer in eager_targets:
            frame = ProtocolFrame(
                frame_type=FrameType.GOSSIP_EAGER,
                sender=self.node_id,
                target=peer,
                topic=topic,
                message=msg,
            )
            self.outbox.append((peer, frame))
            self.plumtree.stats.eager_pushes_sent += 1

        return msg

    def handle_incoming_frame(
        self,
        frame: ProtocolFrame,
        now: Optional[float] = None,
    ) -> List[Tuple[str, ProtocolFrame]]:
        """Process incoming protocol frame from a remote peer."""
        current_time = now or time.time()
        sender_id = frame.sender

        # Check banned status
        if self.reputation.is_banned(sender_id):
            return []

        out_frames: List[Tuple[str, ProtocolFrame]] = []

        if frame.frame_type == FrameType.GOSSIP_EAGER and frame.message:
            msg = frame.message
            # Verify cryptographic signature
            if not self.crypto.verify_message(msg):
                self.reputation.record_failure(sender_id)
                return []

            is_duplicate = self.plumtree.has_seen(msg.message_id)
            self.reputation.record_delivery(sender_id, is_duplicate=is_duplicate)

            forward_frames, is_new = self.plumtree.handle_eager_push(sender_id, msg)
            out_frames.extend(forward_frames)

            if is_new:
                self.anti_entropy.record_message(msg)
                self.delivered_messages.append(msg)
                for cb in self.subscribers.get(msg.topic, []):
                    try:
                        cb(msg)
                    except Exception:
                        pass

        elif frame.frame_type == FrameType.PRUNE:
            self.plumtree.handle_prune(sender_id, frame.topic)

        elif frame.frame_type == FrameType.IHAVE:
            self.plumtree.handle_ihave(sender_id, frame.topic, frame.message_ids, now=current_time)

        elif frame.frame_type == FrameType.GRAFT:
            graft_responses = self.plumtree.handle_graft(sender_id, frame.topic, frame.message_ids)
            out_frames.extend(graft_responses)

        elif frame.frame_type == FrameType.ANTI_ENTROPY_REQ:
            resp = self.anti_entropy.handle_sync_request(frame)
            out_frames.append((sender_id, resp))

        elif frame.frame_type == FrameType.ANTI_ENTROPY_RESP:
            # Remote offered missing message IDs
            if frame.message_ids:
                # Request them via GRAFT / IWANT
                iwant_frame = ProtocolFrame(
                    frame_type=FrameType.GRAFT,
                    sender=self.node_id,
                    target=sender_id,
                    topic=frame.topic,
                    message_ids=frame.message_ids,
                )
                out_frames.append((sender_id, iwant_frame))

        self.outbox.extend(out_frames)
        return out_frames

    def periodic_tick(self, now: Optional[float] = None) -> List[Tuple[str, ProtocolFrame]]:
        """Periodic maintenance: checks graft timeouts and emits lazy announcements."""
        current_time = now or time.time()
        new_frames: List[Tuple[str, ProtocolFrame]] = []

        # 1. Check graft timeouts for missing messages
        graft_frames = self.plumtree.check_graft_timeouts(now=current_time)
        new_frames.extend(graft_frames)

        # 2. Emit lazy IHAVE announcements across active topics
        all_topics = set(list(self.plumtree.eager_peers.keys()) + list(self.plumtree.lazy_peers.keys()))
        for topic in all_topics:
            announcements = self.plumtree.generate_lazy_announcements(topic=topic)
            new_frames.extend(announcements)

        self.outbox.extend(new_frames)
        return new_frames

    def drain_outbox(self) -> List[Tuple[str, ProtocolFrame]]:
        frames = list(self.outbox)
        self.outbox.clear()
        return frames


class MockNetworkMesh:
    """In-memory simulated network harness for deterministic swarm testing."""

    def __init__(self) -> None:
        self.nodes: Dict[str, P2PMeshNode] = {}
        self.partitions: Set[Tuple[str, str]] = set()

    def add_node(self, node: P2PMeshNode) -> None:
        self.nodes[node.node_id] = node

    def partition(self, peer_a: str, peer_b: str) -> None:
        self.partitions.add((peer_a, peer_b))
        self.partitions.add((peer_b, peer_a))

    def heal_partition(self, peer_a: str, peer_b: str) -> None:
        self.partitions.discard((peer_a, peer_b))
        self.partitions.discard((peer_b, peer_a))

    def step(self, now: Optional[float] = None) -> int:
        """Deliver all pending outbox frames across the mesh.

        Returns total frames delivered.
        """
        total_delivered = 0
        all_frames: List[Tuple[str, str, ProtocolFrame]] = []

        # Collect outbox from all nodes
        for sender_id, node in self.nodes.items():
            for target_id, frame in node.drain_outbox():
                all_frames.append((sender_id, target_id, frame))

        # Deliver frames
        for sender_id, target_id, frame in all_frames:
            if (sender_id, target_id) in self.partitions:
                continue  # Drop packet in partitioned link
            target_node = self.nodes.get(target_id)
            if target_node:
                target_node.handle_incoming_frame(frame, now=now)
                total_delivered += 1

        return total_delivered

    def run_until_quiescence(self, max_rounds: int = 20, now: Optional[float] = None) -> int:
        total = 0
        for _ in range(max_rounds):
            delivered = self.step(now=now)
            total += delivered
            if delivered == 0:
                break
        return total
