"""Core data structures and protocol frame definitions."""

from __future__ import annotations

import enum
import hashlib
import json
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


class FrameType(str, enum.Enum):
    HANDSHAKE_INIT = "HANDSHAKE_INIT"
    HANDSHAKE_RESP = "HANDSHAKE_RESP"
    GOSSIP_EAGER = "GOSSIP_EAGER"
    GOSSIP_LAZY = "GOSSIP_LAZY"
    GRAFT = "GRAFT"
    PRUNE = "PRUNE"
    IHAVE = "IHAVE"
    IWANT = "IWANT"
    PING = "PING"
    PONG = "PONG"
    ANTI_ENTROPY_REQ = "ANTI_ENTROPY_REQ"
    ANTI_ENTROPY_RESP = "ANTI_ENTROPY_RESP"


class PeerState(str, enum.Enum):
    CONNECTING = "CONNECTING"
    ESTABLISHED = "ESTABLISHED"
    DEGRADED = "DEGRADED"
    SUSPECT = "SUSPECT"
    BANNED = "BANNED"


@dataclass
class VectorClock:
    clock: Dict[str, int] = field(default_factory=dict)

    def increment(self, peer_id: str) -> None:
        self.clock[peer_id] = self.clock.get(peer_id, 0) + 1

    def get(self, peer_id: str) -> int:
        return self.clock.get(peer_id, 0)

    def copy(self) -> VectorClock:
        return VectorClock(clock=dict(self.clock))

    def merge(self, other: VectorClock) -> VectorClock:
        merged = dict(self.clock)
        for k, v in other.clock.items():
            merged[k] = max(merged.get(k, 0), v)
        return VectorClock(clock=merged)

    def dominates(self, other: VectorClock) -> bool:
        """True if self is >= other in all entries and > in at least one."""
        greater_or_equal = True
        strictly_greater = False
        all_keys = set(self.clock.keys()).union(other.clock.keys())
        for k in all_keys:
            v_self = self.clock.get(k, 0)
            v_other = other.clock.get(k, 0)
            if v_self < v_other:
                return False
            if v_self > v_other:
                strictly_greater = True
        return greater_or_equal and strictly_greater

    def is_concurrent(self, other: VectorClock) -> bool:
        return not self.dominates(other) and not other.dominates(self) and self.clock != other.clock

    def to_dict(self) -> Dict[str, int]:
        return dict(self.clock)

    @classmethod
    def from_dict(cls, data: Dict[str, int]) -> VectorClock:
        return cls(clock={str(k): int(v) for k, v in data.items()})


@dataclass
class PeerScore:
    peer_id: str
    delivery_count: int = 0
    duplicate_count: int = 0
    validation_failures: int = 0
    avg_latency_ms: float = 20.0
    uptime_seconds: float = 0.0
    state: PeerState = PeerState.ESTABLISHED

    def record_delivery(self, is_duplicate: bool, latency_ms: float) -> None:
        if is_duplicate:
            self.duplicate_count += 1
        else:
            self.delivery_count += 1
        self.avg_latency_ms = (self.avg_latency_ms * 0.8) + (latency_ms * 0.2)

    def record_failure(self) -> None:
        self.validation_failures += 1

    def compute_composite_score(self) -> float:
        total = self.delivery_count + self.duplicate_count
        ratio = (self.delivery_count / total) if total > 0 else 0.5
        fail_penalty = min(1.0, self.validation_failures * 0.25)
        latency_factor = max(0.0, 1.0 - min(self.avg_latency_ms, 500.0) / 500.0)
        raw_score = (ratio * 0.5) + (latency_factor * 0.5) - fail_penalty
        if self.validation_failures >= 4:
            self.state = PeerState.BANNED
            return 0.0
        score = max(0.0, min(1.0, raw_score))
        if score < 0.2:
            self.state = PeerState.BANNED
        elif score < 0.45:
            self.state = PeerState.SUSPECT
        elif score < 0.65:
            self.state = PeerState.DEGRADED
        else:
            self.state = PeerState.ESTABLISHED
        return round(score, 4)


@dataclass
class GossipMessage:
    topic: str
    payload: Any
    origin: str
    seq: int
    timestamp: float = field(default_factory=time.time)
    ttl: int = 10
    hops: int = 0
    signature: str = ""
    message_id: str = ""

    def __post_init__(self) -> None:
        if not self.message_id:
            self.message_id = self.compute_digest()

    def compute_digest(self) -> str:
        canonical = f"{self.topic}:{self.origin}:{self.seq}:{self.timestamp}"
        if isinstance(self.payload, (dict, list)):
            canonical += ":" + json.dumps(self.payload, sort_keys=True)
        else:
            canonical += f":{self.payload}"
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "topic": self.topic,
            "payload": self.payload,
            "origin": self.origin,
            "seq": self.seq,
            "timestamp": self.timestamp,
            "ttl": self.ttl,
            "hops": self.hops,
            "signature": self.signature,
            "message_id": self.message_id,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> GossipMessage:
        msg = cls(
            topic=data["topic"],
            payload=data["payload"],
            origin=data["origin"],
            seq=int(data["seq"]),
            timestamp=float(data.get("timestamp", time.time())),
            ttl=int(data.get("ttl", 10)),
            hops=int(data.get("hops", 0)),
            signature=data.get("signature", ""),
            message_id=data.get("message_id", ""),
        )
        return msg


@dataclass
class ProtocolFrame:
    frame_type: FrameType
    sender: str
    target: str = ""
    topic: str = ""
    message_ids: List[str] = field(default_factory=list)
    message: Optional[GossipMessage] = None
    data: Dict[str, Any] = field(default_factory=dict)
    nonce: int = 0

    def serialize(self) -> bytes:
        payload = {
            "type": self.frame_type.value,
            "sender": self.sender,
            "target": self.target,
            "topic": self.topic,
            "message_ids": self.message_ids,
            "message": self.message.to_dict() if self.message else None,
            "data": self.data,
            "nonce": self.nonce,
        }
        return json.dumps(payload).encode("utf-8")

    @classmethod
    def deserialize(cls, raw: bytes) -> ProtocolFrame:
        data = json.loads(raw.decode("utf-8"))
        msg = GossipMessage.from_dict(data["message"]) if data.get("message") else None
        return cls(
            frame_type=FrameType(data["type"]),
            sender=data["sender"],
            target=data.get("target", ""),
            topic=data.get("topic", ""),
            message_ids=data.get("message_ids", []),
            message=msg,
            data=data.get("data", {}),
            nonce=int(data.get("nonce", 0)),
        )
