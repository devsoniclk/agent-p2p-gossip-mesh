"""Edge case tests targeting 99%+ code coverage."""

import pytest
from agent_p2p_mesh.anti_entropy import AntiEntropyEngine
from agent_p2p_mesh.crypto import CryptoEngine, PeerKeyPair
from agent_p2p_mesh.mcp_server import P2PMeshMCPServer
from agent_p2p_mesh.models import FrameType, GossipMessage, ProtocolFrame
from agent_p2p_mesh.node import MockNetworkMesh, P2PMeshNode


def test_subscriber_callback_exception_handling():
    node = P2PMeshNode(node_id="failing-cb-node")

    def faulty_cb(msg: GossipMessage) -> None:
        raise RuntimeError("boom")

    node.subscribe("fault-topic", callback=faulty_cb)
    # publish should catch exception without crashing
    msg = node.publish("fault-topic", "payload")
    assert len(node.delivered_messages) == 1

    # incoming frame should also catch exception without crashing
    receiver = P2PMeshNode(node_id="fault-receiver")
    receiver.subscribe("fault-topic", callback=faulty_cb)
    sender = P2PMeshNode(node_id="sender-node")
    sender.add_peer(receiver.node_id, "fault-topic")
    m = sender.publish("fault-topic", "test-data")
    frame = sender.drain_outbox()[0][1]
    receiver.handle_incoming_frame(frame)
    assert len(receiver.delivered_messages) == 1


def test_anti_entropy_req_and_resp_flow():
    node_a = P2PMeshNode(node_id="node-a")
    node_b = P2PMeshNode(node_id="node-b")

    # node_a publishes a message
    msg = node_a.publish("ae-topic", "missed-data")
    node_a.drain_outbox()

    # node_b sends sync request to node_a
    req_frame = node_b.anti_entropy.create_sync_request(target_peer="node-a", topic="ae-topic")
    node_a.handle_incoming_frame(req_frame)
    resp_frames = node_a.drain_outbox()
    assert len(resp_frames) == 1
    resp_frame = resp_frames[0][1]
    assert resp_frame.frame_type == FrameType.ANTI_ENTROPY_RESP

    # node_b handles sync response and emits GRAFT / IWANT
    node_b.handle_incoming_frame(resp_frame)
    graft_frames = node_b.drain_outbox()
    assert len(graft_frames) == 1
    assert graft_frames[0][1].frame_type == FrameType.GRAFT


def test_anti_entropy_get_messages_by_ids():
    ae = AntiEntropyEngine(node_id="ae-test")
    m1 = GossipMessage(topic="t", payload=1, origin="o", seq=1)
    ae.record_message(m1)
    retrieved = ae.get_messages_by_ids([m1.message_id, "non-existent-id"])
    assert len(retrieved) == 1
    assert retrieved[0].message_id == m1.message_id


def test_crypto_engine_invalid_verifications():
    engine = CryptoEngine()
    # Empty origin
    msg_empty_origin = GossipMessage(topic="t", payload="x", origin="", seq=1)
    assert engine.verify_message(msg_empty_origin) is False

    # Invalid hex in origin
    msg_bad_hex = GossipMessage(topic="t", payload="x", origin="invalid-hex-origin", seq=1, signature="sig")
    assert engine.verify_message(msg_bad_hex) is False


def test_mcp_server_topic_filtering():
    server = P2PMeshMCPServer()
    server.publish_message(topic="topic-alpha", payload="a")
    server.publish_message(topic="topic-beta", payload="b")

    alpha_msgs = server.get_received_messages(topic="topic-alpha")
    assert len(alpha_msgs) == 1
    assert alpha_msgs[0]["topic"] == "topic-alpha"
