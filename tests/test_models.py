"""Unit tests for models and data structures."""

import pytest
from agent_p2p_mesh.models import (
    FrameType,
    GossipMessage,
    PeerScore,
    PeerState,
    ProtocolFrame,
    VectorClock,
)


def test_vector_clock_basic() -> None:
    vc1 = VectorClock()
    assert vc1.get("peer-a") == 0
    vc1.increment("peer-a")
    assert vc1.get("peer-a") == 1
    vc1.increment("peer-a")
    assert vc1.get("peer-a") == 2
    vc1.increment("peer-b")
    assert vc1.get("peer-b") == 1

    vc_copy = vc1.copy()
    assert vc_copy.to_dict() == {"peer-a": 2, "peer-b": 1}
    vc_copy.increment("peer-a")
    assert vc1.get("peer-a") == 2
    assert vc_copy.get("peer-a") == 3


def test_vector_clock_merge_and_dominates() -> None:
    vc1 = VectorClock.from_dict({"a": 2, "b": 1})
    vc2 = VectorClock.from_dict({"a": 1, "b": 3, "c": 1})

    merged = vc1.merge(vc2)
    assert merged.to_dict() == {"a": 2, "b": 3, "c": 1}

    # Dominates
    vc3 = VectorClock.from_dict({"a": 3, "b": 2})
    assert vc3.dominates(vc1)
    assert not vc1.dominates(vc3)
    assert not vc1.dominates(vc1)

    # Concurrency
    assert vc1.is_concurrent(vc2)
    assert not vc3.is_concurrent(vc1)


def test_peer_score_transitions() -> None:
    score = PeerScore(peer_id="peer-123")
    assert score.state == PeerState.ESTABLISHED
    assert score.compute_composite_score() > 0.6

    # Clean deliveries
    for _ in range(5):
        score.record_delivery(is_duplicate=False, latency_ms=10.0)
    assert score.delivery_count == 5
    assert score.duplicate_count == 0
    assert score.state == PeerState.ESTABLISHED

    # Duplicate deliveries increase duplicate_count and lower score
    for _ in range(15):
        score.record_delivery(is_duplicate=True, latency_ms=250.0)
    score.compute_composite_score()
    assert score.duplicate_count == 15

    # Validation failures trigger degraded / suspect / banned
    score.record_failure()
    score.record_failure()
    s = score.compute_composite_score()
    assert s < 0.65

    score.record_failure()
    score.record_failure()  # 4 failures -> BANNED
    score.compute_composite_score()
    assert score.state == PeerState.BANNED


def test_gossip_message_digest_and_serialization() -> None:
    msg = GossipMessage(
        topic="alerts",
        payload={"alert": "cpu_spike", "value": 98.4},
        origin="node-abc",
        seq=1,
    )
    assert msg.message_id != ""
    assert msg.hops == 0
    assert msg.ttl == 10

    d = msg.to_dict()
    assert d["topic"] == "alerts"
    assert d["origin"] == "node-abc"
    assert d["seq"] == 1

    restored = GossipMessage.from_dict(d)
    assert restored.message_id == msg.message_id
    assert restored.payload == msg.payload
    assert restored.topic == msg.topic


def test_protocol_frame_serialization() -> None:
    msg = GossipMessage(
        topic="mesh-ops",
        payload="heartbeat",
        origin="node-xyz",
        seq=42,
    )
    frame = ProtocolFrame(
        frame_type=FrameType.GOSSIP_EAGER,
        sender="node-xyz",
        target="node-target",
        topic="mesh-ops",
        message=msg,
        message_ids=["mid-1", "mid-2"],
        data={"param": 123},
        nonce=7,
    )

    raw = frame.serialize()
    restored = ProtocolFrame.deserialize(raw)

    assert restored.frame_type == FrameType.GOSSIP_EAGER
    assert restored.sender == "node-xyz"
    assert restored.target == "node-target"
    assert restored.topic == "mesh-ops"
    assert restored.message_ids == ["mid-1", "mid-2"]
    assert restored.data == {"param": 123}
    assert restored.nonce == 7
    assert restored.message is not None
    assert restored.message.message_id == msg.message_id
    assert restored.message.payload == "heartbeat"
