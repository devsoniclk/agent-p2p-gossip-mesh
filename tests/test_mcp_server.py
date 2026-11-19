"""Unit tests for FastMCP server exposing P2P mesh capabilities."""

import pytest
from agent_p2p_mesh.mcp_server import P2PMeshMCPServer
from agent_p2p_mesh.node import P2PMeshNode


def test_mcp_server_status_and_publish() -> None:
    server = P2PMeshMCPServer()
    status = server.get_node_status()

    assert "node_id" in status
    assert status["seq_counter"] == 0
    assert status["total_messages_delivered"] == 0

    pub = server.publish_message(topic="swarm-ops", payload={"directive": "scan"})
    assert pub["status"] == "broadcast"
    assert pub["topic"] == "swarm-ops"
    assert pub["seq"] == 1

    new_status = server.get_node_status()
    assert new_status["seq_counter"] == 1
    assert new_status["total_messages_delivered"] == 1


def test_mcp_server_queries() -> None:
    server = P2PMeshMCPServer()
    server.publish_message(topic="topic-A", payload="msg-A1")
    server.publish_message(topic="topic-B", payload="msg-B1")
    server.publish_message(topic="topic-A", payload="msg-A2")

    all_msgs = server.get_received_messages()
    assert len(all_msgs) == 3

    topic_a_msgs = server.get_received_messages(topic="topic-A")
    assert len(topic_a_msgs) == 2

    topology = server.get_peer_topology()
    assert "node_id" in topology
    assert "topics" in topology

    reputation = server.get_reputation_scores()
    assert isinstance(reputation, list)
