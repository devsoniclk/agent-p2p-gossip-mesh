"""PlumTree (Push-Lazy-Push Multicast) epidemic broadcast tree engine."""

from __future__ import annotations

import collections
import time
from dataclasses import dataclass, field
from typing import Callable, Deque, Dict, List, Optional, Set, Tuple

from .models import FrameType, GossipMessage, ProtocolFrame


@dataclass
class PlumTreeStats:
    eager_pushes_sent: int = 0
    eager_pushes_received: int = 0
    lazy_announces_sent: int = 0
    lazy_announces_received: int = 0
    prunes_sent: int = 0
    prunes_received: int = 0
    grafts_sent: int = 0
    grafts_received: int = 0
    duplicates_detected: int = 0
    messages_delivered: int = 0


class PlumTreeEngine:
    """Manages eager and lazy spanning tree overlays for efficient O(N) multicast."""

    def __init__(
        self,
        node_id: str,
        graft_timeout: float = 0.05,
        history_capacity: int = 10000,
        lazy_batch_size: int = 20,
    ) -> None:
        self.node_id = node_id
        self.graft_timeout = graft_timeout
        self.history_capacity = history_capacity
        self.lazy_batch_size = lazy_batch_size

        # topic -> set of peer IDs
        self.eager_peers: Dict[str, Set[str]] = collections.defaultdict(set)
        self.lazy_peers: Dict[str, Set[str]] = collections.defaultdict(set)

        # Message store and seen cache
        self.seen_messages: Dict[str, float] = {}  # msg_id -> timestamp
        self.message_store: Dict[str, GossipMessage] = {}
        self.recent_msg_ids: Deque[str] = collections.deque(maxlen=history_capacity)

        # Missing messages awaiting graft: msg_id -> (peer_id, topic, expiry)
        self.missing_timers: Dict[str, Tuple[str, str, float]] = {}

        self.stats = PlumTreeStats()

    def add_peer(self, peer_id: str, topic: str = "default", is_eager: bool = True) -> None:
        """Add peer to topic overlay, defaulting to eager tree for initial exploration."""
        if peer_id == self.node_id:
            return
        if is_eager:
            self.eager_peers[topic].add(peer_id)
            self.lazy_peers[topic].discard(peer_id)
        else:
            self.lazy_peers[topic].add(peer_id)
            self.eager_peers[topic].discard(peer_id)

    def remove_peer(self, peer_id: str, topic: Optional[str] = None) -> None:
        topics = [topic] if topic else list(set(list(self.eager_peers.keys()) + list(self.lazy_peers.keys())))
        for t in topics:
            self.eager_peers[t].discard(peer_id)
            self.lazy_peers[t].discard(peer_id)
        # Clear any missing timers for this peer
        self.missing_timers = {
            mid: (p, top, exp) for mid, (p, top, exp) in self.missing_timers.items() if p != peer_id
        }

    def has_seen(self, message_id: str) -> bool:
        return message_id in self.seen_messages

    def mark_seen(self, message: GossipMessage) -> None:
        self.seen_messages[message.message_id] = time.time()
        self.message_store[message.message_id] = message
        self.recent_msg_ids.append(message.message_id)

        # Cancel any pending graft timer
        if message.message_id in self.missing_timers:
            del self.missing_timers[message.message_id]

        # Prune history if beyond capacity
        if len(self.seen_messages) > self.history_capacity:
            oldest = list(self.seen_messages.keys())[: (self.history_capacity // 4)]
            for mid in oldest:
                self.seen_messages.pop(mid, None)
                self.message_store.pop(mid, None)

    def handle_eager_push(
        self,
        sender_id: str,
        message: GossipMessage,
    ) -> Tuple[List[Tuple[str, ProtocolFrame]], bool]:
        """Process incoming eager message.

        Returns: (frames_to_send, is_new_message)
        """
        self.stats.eager_pushes_received += 1
        frames: List[Tuple[str, ProtocolFrame]] = []
        topic = message.topic

        if self.has_seen(message.message_id):
            # Redundant path detected: Send PRUNE to remove cycle
            self.stats.duplicates_detected += 1
            self.eager_peers[topic].discard(sender_id)
            self.lazy_peers[topic].add(sender_id)
            prune_frame = ProtocolFrame(
                frame_type=FrameType.PRUNE,
                sender=self.node_id,
                target=sender_id,
                topic=topic,
            )
            frames.append((sender_id, prune_frame))
            self.stats.prunes_sent += 1
            return frames, False

        # First delivery of this message
        self.mark_seen(message)
        self.stats.messages_delivered += 1

        # Optimization: ensure sender is recognized in eager tree if not already
        if sender_id not in self.eager_peers[topic]:
            self.eager_peers[topic].add(sender_id)
            self.lazy_peers[topic].discard(sender_id)

        # Forward GOSSIP_EAGER to all other eager peers
        forward_msg = GossipMessage(
            topic=message.topic,
            payload=message.payload,
            origin=message.origin,
            seq=message.seq,
            timestamp=message.timestamp,
            ttl=message.ttl - 1,
            hops=message.hops + 1,
            signature=message.signature,
            message_id=message.message_id,
        )

        if forward_msg.ttl > 0:
            for peer in list(self.eager_peers[topic]):
                if peer != sender_id:
                    frame = ProtocolFrame(
                        frame_type=FrameType.GOSSIP_EAGER,
                        sender=self.node_id,
                        target=peer,
                        topic=topic,
                        message=forward_msg,
                    )
                    frames.append((peer, frame))
                    self.stats.eager_pushes_sent += 1

        return frames, True

    def handle_prune(self, sender_id: str, topic: str) -> None:
        """Peer requested pruning from their eager tree."""
        self.stats.prunes_received += 1
        self.eager_peers[topic].discard(sender_id)
        self.lazy_peers[topic].add(sender_id)

    def handle_ihave(
        self,
        sender_id: str,
        topic: str,
        message_ids: List[str],
        now: Optional[float] = None,
    ) -> None:
        """Peer lazily announces message IDs they possess."""
        self.stats.lazy_announces_received += 1
        current_time = now if now is not None else time.time()
        for mid in message_ids:
            if not self.has_seen(mid) and mid not in self.missing_timers:
                # Schedule graft timer for this missing message
                self.missing_timers[mid] = (sender_id, topic, current_time + self.graft_timeout)

    def check_graft_timeouts(self, now: Optional[float] = None) -> List[Tuple[str, ProtocolFrame]]:
        """Check expired graft timers to request missing messages and repair the tree."""
        current_time = now or time.time()
        frames: List[Tuple[str, ProtocolFrame]] = []
        expired_ids = [
            mid
            for mid, (peer, topic, expiry) in self.missing_timers.items()
            if current_time >= expiry and not self.has_seen(mid)
        ]

        for mid in expired_ids:
            peer, topic, _ = self.missing_timers.pop(mid)
            # Promote peer to eager tree
            self.lazy_peers[topic].discard(peer)
            self.eager_peers[topic].add(peer)

            graft_frame = ProtocolFrame(
                frame_type=FrameType.GRAFT,
                sender=self.node_id,
                target=peer,
                topic=topic,
                message_ids=[mid],
            )
            frames.append((peer, graft_frame))
            self.stats.grafts_sent += 1

        return frames

    def handle_graft(
        self,
        sender_id: str,
        topic: str,
        message_ids: List[str],
    ) -> List[Tuple[str, ProtocolFrame]]:
        """Peer requests missing messages and tree promotion."""
        self.stats.grafts_received += 1
        self.lazy_peers[topic].discard(sender_id)
        self.eager_peers[topic].add(sender_id)

        frames: List[Tuple[str, ProtocolFrame]] = []
        for mid in message_ids:
            msg = self.message_store.get(mid)
            if msg:
                frame = ProtocolFrame(
                    frame_type=FrameType.GOSSIP_EAGER,
                    sender=self.node_id,
                    target=sender_id,
                    topic=topic,
                    message=msg,
                )
                frames.append((sender_id, frame))
                self.stats.eager_pushes_sent += 1

        return frames

    def generate_lazy_announcements(self, topic: str = "default") -> List[Tuple[str, ProtocolFrame]]:
        """Generate lazy IHAVE announcements for non-tree mesh peers."""
        peers = list(self.lazy_peers.get(topic, set()))
        if not peers or not self.recent_msg_ids:
            return []

        recent_batch = list(self.recent_msg_ids)[-self.lazy_batch_size :]
        frames: List[Tuple[str, ProtocolFrame]] = []

        for peer in peers:
            frame = ProtocolFrame(
                frame_type=FrameType.IHAVE,
                sender=self.node_id,
                target=peer,
                topic=topic,
                message_ids=recent_batch,
            )
            frames.append((peer, frame))
            self.stats.lazy_announces_sent += 1

        return frames
