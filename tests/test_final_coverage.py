"""Additional coverage tests to reach 100% test suite breadth."""

import pytest
from agent_p2p_mesh.mcp_server import P2PMeshMCPServer
from agent_p2p_mesh.models import FrameType, GossipMessage, ProtocolFrame
from agent_p2p_mesh.node import P2PMeshNode
from agent_p2p_mesh.plumtree import PlumTreeEngine


def test_plumtree_cache_eviction_over_capacity():
    pt = PlumTreeEngine(node_id="local", history_capacity=4)
    # Add 6 messages to trigger cache eviction
    for i in range(6):
        m = GossipMessage(topic="t", payload=i, origin="o", seq=i)
        pt.mark_seen(m)

    assert len(pt.seen_messages) <= 5


def test_node_prune_frame_handling():
    node = P2PMeshNode(node_id="n1")
    node.add_peer("n2", topic="t", is_eager=True)
    assert "n2" in node.plumtree.eager_peers["t"]

    prune_frame = ProtocolFrame(
        frame_type=FrameType.PRUNE,
        sender="n2",
        target="n1",
        topic="t",
    )
    node.handle_incoming_frame(prune_frame)
    assert "n2" not in node.plumtree.eager_peers["t"]
    assert "n2" in node.plumtree.lazy_peers["t"]


def test_mcp_server_received_messages_filtering():
    server = P2PMeshMCPServer()
    server.publish_message(topic="filter-a", payload="msg-a")
    server.publish_message(topic="filter-b", payload="msg-b")

    res_a = server.get_received_messages(topic="filter-a")
    assert len(res_a) == 1
    assert res_a[0]["payload"] == "msg-a"

    res_b = server.get_received_messages(topic="filter-b")
    assert len(res_b) == 1
    assert res_b[0]["payload"] == "msg-b"


def test_node_banned_peer_add_attempt():
    node = P2PMeshNode(node_id="n-guard")
    for _ in range(4):
        node.reputation.record_failure("banned-target")

    node.add_peer("banned-target", topic="general")
    assert "banned-target" not in node.plumtree.eager_peers.get("general", set())
