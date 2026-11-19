"""Anti-entropy state reconciliation engine using vector clocks and bucketed digests."""

from __future__ import annotations

import collections
import hashlib
from typing import Any, Dict, List, Optional, Set, Tuple

from .models import FrameType, GossipMessage, ProtocolFrame, VectorClock


class AntiEntropyEngine:
    """Detects and reconciles missed messages between partitioned peers."""

    def __init__(self, node_id: str) -> None:
        self.node_id = node_id
        # origin -> VectorClock
        self.vector_clock = VectorClock()
        # msg_id -> GossipMessage
        self.known_messages: Dict[str, GossipMessage] = {}
        # topic -> sorted list of msg_ids
        self.topic_indices: Dict[str, List[str]] = collections.defaultdict(list)

    def record_message(self, message: GossipMessage) -> None:
        """Record a newly seen message and update vector clock."""
        if message.message_id in self.known_messages:
            return
        self.known_messages[message.message_id] = message
        self.topic_indices[message.topic].append(message.message_id)

        # Advance local clock for this origin
        curr_seq = self.vector_clock.get(message.origin)
        if message.seq > curr_seq:
            self.vector_clock.clock[message.origin] = message.seq

    def compute_topic_digest(self, topic: str) -> str:
        """Compute SHA-256 digest of all message IDs in a topic."""
        mids = self.topic_indices.get(topic, [])
        if not mids:
            return hashlib.sha256(b"empty").hexdigest()
        combined = ":".join(sorted(mids))
        return hashlib.sha256(combined.encode("utf-8")).hexdigest()

    def create_sync_request(self, target_peer: str, topic: str = "default") -> ProtocolFrame:
        """Build ANTI_ENTROPY_REQ frame with local vector clock and topic digest."""
        digest = self.compute_topic_digest(topic)
        return ProtocolFrame(
            frame_type=FrameType.ANTI_ENTROPY_REQ,
            sender=self.node_id,
            target=target_peer,
            topic=topic,
            data={
                "vector_clock": self.vector_clock.to_dict(),
                "topic_digest": digest,
            },
        )

    def handle_sync_request(self, req: ProtocolFrame) -> ProtocolFrame:
        """Handle incoming sync request.

        If digests match, returns empty response.
        If mismatch, detects missing message IDs using vector clock and known messages.
        """
        topic = req.topic
        local_digest = self.compute_topic_digest(topic)
        remote_digest = req.data.get("topic_digest", "")

        if local_digest == remote_digest:
            return ProtocolFrame(
                frame_type=FrameType.ANTI_ENTROPY_RESP,
                sender=self.node_id,
                target=req.sender,
                topic=topic,
                data={"status": "in_sync", "missing_mids": []},
            )

        remote_clock_dict = req.data.get("vector_clock", {})
        remote_clock = VectorClock.from_dict(remote_clock_dict)

        # Find messages locally present that remote peer lacks
        offers: List[str] = []
        for mid in self.topic_indices.get(topic, []):
            msg = self.known_messages.get(mid)
            if not msg:
                continue
            remote_known_seq = remote_clock.get(msg.origin)
            if msg.seq > remote_known_seq:
                offers.append(mid)

        return ProtocolFrame(
            frame_type=FrameType.ANTI_ENTROPY_RESP,
            sender=self.node_id,
            target=req.sender,
            topic=topic,
            message_ids=offers[:100],  # cap at 100 per cycle
            data={"status": "reconciliation_needed"},
        )

    def get_messages_by_ids(self, message_ids: List[str]) -> List[GossipMessage]:
        return [self.known_messages[mid] for mid in message_ids if mid in self.known_messages]
