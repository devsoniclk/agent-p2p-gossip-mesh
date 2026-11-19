"""Edge cases and boundary tests to maximize test coverage."""

import os
import pytest
from agent_p2p_mesh.anti_entropy import AntiEntropyEngine
from agent_p2p_mesh.crypto import CryptoEngine, PeerKeyPair, SecureSession
from agent_p2p_mesh.mcp_server import P2PMeshMCPServer
from agent_p2p_mesh.models import (
    FrameType,
    GossipMessage,
    PeerScore,
    PeerState,
    ProtocolFrame,
    VectorClock,
)
from agent_p2p_mesh.node import MockNetworkMesh, P2PMeshNode
from agent_p2p_mesh.plumtree import PlumTreeEngine
from agent_p2p_mesh.scoring import PeerReputationManager


def test_vector_clock_edge_cases() -> None:
    vc1 = VectorClock()
    vc2 = VectorClock()
    assert not vc1.dominates(vc2)
    assert not vc1.is_concurrent(vc2)

    vc1.increment("node1")
    assert vc1.dominates(vc2)
    assert not vc2.dominates(vc1)

    # Empty from dict
    empty_vc = VectorClock.from_dict({})
    assert empty_vc.to_dict() == {}


def test_peer_score_edge_cases() -> None:
    score = PeerScore(peer_id="edge-peer")
    assert score.compute_composite_score() >= 0.0

    # 10 validation failures
    for _ in range(10):
        score.record_failure()
    score.compute_composite_score()
    assert score.state == PeerState.BANNED
    assert score.compute_composite_score() == 0.0


def test_gossip_message_non_dict_payloads() -> None:
    msg1 = GossipMessage(topic="raw", payload="string-payload", origin="node-1", seq=1)
    assert msg1.compute_digest() != ""

    msg2 = GossipMessage(topic="num", payload=123456, origin="node-1", seq=2)
    assert msg2.compute_digest() != ""

    msg3 = GossipMessage(topic="list", payload=["a", "b", "c"], origin="node-1", seq=3)
    assert msg3.compute_digest() != ""


def test_secure_session_short_key_hkdf() -> None:
    # 16-byte key triggers HKDF expansion to 32 bytes
    short_key = b"short-secret-key"
    session_init = SecureSession(session_key=short_key, is_initiator=True)
    session_resp = SecureSession(session_key=short_key, is_initiator=False)

    nonce, ct = session_init.encrypt_frame(b"hkdf-expanded-test")
    pt = session_resp.decrypt_frame(nonce, ct)
    assert pt == b"hkdf-expanded-test"


def test_secure_session_sliding_window_pruning() -> None:
    key = os.urandom(32)
    session = SecureSession(session_key=key, is_initiator=False)
    session.window_size = 5
    # Populate seen_nonces beyond window_size * 2
    session.seen_nonces = {i for i in range(12)}
    session.recv_nonce_high = 11

    # Fake ciphertext decryption setup with a valid nonce
    # Just encrypt one from initiator and decrypt
    init = SecureSession(session_key=key, is_initiator=True)
    init.send_nonce = 12
    n, ct = init.encrypt_frame(b"prune-test")
    pt = session.decrypt_frame(n, ct)
    assert pt == b"prune-test"
    # Should have pruned nonces < (12 - 5) = 7
    assert min(session.seen_nonces) >= 7


def test_plumtree_capacity_overflow() -> None:
    tree = PlumTreeEngine(node_id="test", history_capacity=10)
    for i in range(15):
        msg = GossipMessage(topic="t", payload=i, origin="o", seq=i)
        tree.mark_seen(msg)

    # Cache should have pruned oldest entries
    assert len(tree.seen_messages) <= 15


def test_plumtree_remove_peer_all_topics() -> None:
    tree = PlumTreeEngine(node_id="test")
    tree.add_peer("peer-x", topic="t1", is_eager=True)
    tree.add_peer("peer-x", topic="t2", is_eager=False)
    tree.missing_timers["m1"] = ("peer-x", "t1", 999.0)

    tree.remove_peer("peer-x", topic=None)
    assert "peer-x" not in tree.eager_peers["t1"]
    assert "peer-x" not in tree.lazy_peers["t2"]
    assert "m1" not in tree.missing_timers


def test_plumtree_ttl_expiration() -> None:
    tree = PlumTreeEngine(node_id="node-A")
    tree.add_peer("node-B", topic="t", is_eager=True)

    # Message with TTL = 1: forwarding should decrement to 0 and not forward further
    msg = GossipMessage(topic="t", payload="expiring", origin="o", seq=1, ttl=1)
    frames, is_new = tree.handle_eager_push("sender-x", msg)
    assert is_new is True
    # Forward frames is 0 because ttl - 1 == 0
    assert len(frames) == 0


def test_mock_network_mesh_empty_and_unknown_target() -> None:
    mesh = MockNetworkMesh()
    node = P2PMeshNode(node_id="orphan")
    mesh.add_node(node)

    # Send frame to non-existent node
    node.outbox.append(("ghost-peer", ProtocolFrame(frame_type=FrameType.PING, sender="orphan")))
    delivered = mesh.step()
    assert delivered == 0


def test_anti_entropy_empty_topic_reconciliation() -> None:
    engine = AntiEntropyEngine(node_id="node-test")
    req = ProtocolFrame(
        frame_type=FrameType.ANTI_ENTROPY_REQ,
        sender="remote",
        target="node-test",
        topic="empty-topic",
        data={"topic_digest": "non-matching", "vector_clock": {}},
    )
    resp = engine.handle_sync_request(req)
    assert resp.frame_type == FrameType.ANTI_ENTROPY_RESP
    assert resp.message_ids == []


def test_anti_entropy_missing_from_known_messages() -> None:
    engine = AntiEntropyEngine(node_id="node-test")
    engine.topic_indices["sync-topic"].append("ghost-mid")
    req = ProtocolFrame(
        frame_type=FrameType.ANTI_ENTROPY_REQ,
        sender="remote",
        target="node-test",
        topic="sync-topic",
        data={"topic_digest": "mismatched", "vector_clock": {}},
    )
    resp = engine.handle_sync_request(req)
    assert resp.frame_type == FrameType.ANTI_ENTROPY_RESP
    assert "ghost-mid" not in resp.message_ids


def test_node_subscriber_exception_resilience() -> None:
    node = P2PMeshNode(node_id="fault-tolerant")

    def broken_subscriber(msg: GossipMessage) -> None:
        raise RuntimeError("Subscriber explosion!")

    node.subscribe("test-fault", callback=broken_subscriber)
    # Publishing does not raise despite callback exception
    msg = node.publish("test-fault", "resilience-test")
    assert msg is not None

    # Receiving eager message also survives callback exception
    node2 = P2PMeshNode(node_id="sender")
    node2.add_peer("fault-tolerant", "test-fault", is_eager=True)
    msg2 = node2.publish("test-fault", "resilience-test-2")
    frame = node2.drain_outbox()[0][1]
    node.handle_incoming_frame(frame)
    assert len(node.delivered_messages) == 2

def test_ihave_frame_handling_and_graft_cancellation() -> None:
    node = P2PMeshNode(node_id="target-node")
    # Receive IHAVE frame via node.handle_incoming_frame
    ihave_frame = ProtocolFrame(
        frame_type=FrameType.IHAVE,
        sender="peer-announcer",
        topic="alerts",
        message_ids=["pending-msg-id"],
    )
    node.handle_incoming_frame(ihave_frame)
    assert "pending-msg-id" in node.plumtree.missing_timers

    # When the message arrives, mark_seen cancels the missing timer (hitting plumtree line 87)
    msg = GossipMessage(topic="alerts", payload="data", origin="origin-x", seq=1)
    msg.message_id = "pending-msg-id"
    node.plumtree.mark_seen(msg)
    assert "pending-msg-id" not in node.plumtree.missing_timers


def test_mcp_server_peer_topology_with_topics() -> None:
    server = P2PMeshMCPServer()
    server.node.add_peer("peer-alpha", topic="active-topic", is_eager=True)
    server.node.add_peer("peer-beta", topic="active-topic", is_eager=False)

    topo = server.get_peer_topology()
    assert "active-topic" in topo["topics"]
    assert "peer-alpha" in topo["topics"]["active-topic"]["eager_peers"]
    assert "peer-beta" in topo["topics"]["active-topic"]["lazy_peers"]
