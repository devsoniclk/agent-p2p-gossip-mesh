"""Unit tests for PlumTree epidemic broadcast tree engine."""

import time
import pytest
from agent_p2p_mesh.models import FrameType, GossipMessage, ProtocolFrame
from agent_p2p_mesh.plumtree import PlumTreeEngine


def test_plumtree_peer_management() -> None:
    tree = PlumTreeEngine(node_id="local-node")
    tree.add_peer("peer-1", topic="ops", is_eager=True)
    tree.add_peer("peer-2", topic="ops", is_eager=False)

    assert "peer-1" in tree.eager_peers["ops"]
    assert "peer-2" in tree.lazy_peers["ops"]

    # Adding self is ignored
    tree.add_peer("local-node", topic="ops")
    assert "local-node" not in tree.eager_peers["ops"]

    # Remove peer
    tree.remove_peer("peer-1", topic="ops")
    assert "peer-1" not in tree.eager_peers["ops"]


def test_plumtree_eager_push_and_cycle_pruning() -> None:
    tree = PlumTreeEngine(node_id="node-A")
    tree.add_peer("node-B", topic="general", is_eager=True)
    tree.add_peer("node-C", topic="general", is_eager=True)

    msg = GossipMessage(
        topic="general",
        payload="test-msg-1",
        origin="node-X",
        seq=1,
    )

    # First arrival: delivers and forwards to other eager peers
    frames, is_new = tree.handle_eager_push("node-B", msg)
    assert is_new is True
    assert tree.stats.messages_delivered == 1
    assert len(frames) == 1
    target, frame = frames[0]
    assert target == "node-C"
    assert frame.frame_type == FrameType.GOSSIP_EAGER
    assert frame.message is not None
    assert frame.message.hops == 1

    # Second arrival of same message from node-C: duplicate detected, emits PRUNE
    dup_frames, is_new2 = tree.handle_eager_push("node-C", msg)
    assert is_new2 is False
    assert tree.stats.duplicates_detected == 1
    assert len(dup_frames) == 1
    prune_target, prune_frame = dup_frames[0]
    assert prune_target == "node-C"
    assert prune_frame.frame_type == FrameType.PRUNE

    # node-C is now demoted to lazy peers
    assert "node-C" not in tree.eager_peers["general"]
    assert "node-C" in tree.lazy_peers["general"]


def test_plumtree_handle_prune() -> None:
    tree = PlumTreeEngine(node_id="node-A")
    tree.add_peer("node-B", topic="general", is_eager=True)
    assert "node-B" in tree.eager_peers["general"]

    tree.handle_prune("node-B", topic="general")
    assert "node-B" not in tree.eager_peers["general"]
    assert "node-B" in tree.lazy_peers["general"]
    assert tree.stats.prunes_received == 1


def test_plumtree_ihave_graft_and_repair() -> None:
    tree = PlumTreeEngine(node_id="node-A", graft_timeout=0.01)
    tree.add_peer("node-B", topic="general", is_eager=False)

    # Receive IHAVE announcement for message we don't have
    tree.handle_ihave("node-B", "general", ["missing-msg-42"], now=100.0)
    assert "missing-msg-42" in tree.missing_timers

    # Check timeouts before expiry: no graft
    grafts = tree.check_graft_timeouts(now=100.005)
    assert len(grafts) == 0

    # Check timeouts after expiry: emits GRAFT and promotes peer
    grafts = tree.check_graft_timeouts(now=100.02)
    assert len(grafts) == 1
    target, frame = grafts[0]
    assert target == "node-B"
    assert frame.frame_type == FrameType.GRAFT
    assert frame.message_ids == ["missing-msg-42"]

    # node-B is promoted to eager tree
    assert "node-B" in tree.eager_peers["general"]
    assert "node-B" not in tree.lazy_peers["general"]


def test_plumtree_handle_graft_responds_with_message() -> None:
    tree = PlumTreeEngine(node_id="node-A")
    tree.add_peer("node-B", topic="general", is_eager=False)

    msg = GossipMessage(topic="general", payload="secret-value", origin="node-X", seq=10)
    tree.mark_seen(msg)

    # node-B sends GRAFT for msg.message_id
    responses = tree.handle_graft("node-B", "general", [msg.message_id])
    assert len(responses) == 1
    target, frame = responses[0]
    assert target == "node-B"
    assert frame.frame_type == FrameType.GOSSIP_EAGER
    assert frame.message.payload == "secret-value"
    assert "node-B" in tree.eager_peers["general"]


def test_plumtree_lazy_announcements() -> None:
    tree = PlumTreeEngine(node_id="node-A")
    tree.add_peer("node-B", topic="general", is_eager=False)

    # No recent messages
    assert len(tree.generate_lazy_announcements("general")) == 0

    # Add message
    msg = GossipMessage(topic="general", payload="data", origin="node-X", seq=1)
    tree.mark_seen(msg)

    announces = tree.generate_lazy_announcements("general")
    assert len(announces) == 1
    target, frame = announces[0]
    assert target == "node-B"
    assert frame.frame_type == FrameType.IHAVE
    assert msg.message_id in frame.message_ids
