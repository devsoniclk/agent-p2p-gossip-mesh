"""Unit tests for anti-entropy state reconciliation engine."""

import pytest
from agent_p2p_mesh.anti_entropy import AntiEntropyEngine
from agent_p2p_mesh.models import FrameType, GossipMessage, ProtocolFrame, VectorClock


def test_anti_entropy_record_and_digest() -> None:
    engine = AntiEntropyEngine(node_id="node-alpha")
    empty_digest = engine.compute_topic_digest("tasks")
    assert isinstance(empty_digest, str)

    msg1 = GossipMessage(topic="tasks", payload="task-1", origin="agent-A", seq=1)
    msg2 = GossipMessage(topic="tasks", payload="task-2", origin="agent-B", seq=1)

    engine.record_message(msg1)
    engine.record_message(msg2)

    assert engine.vector_clock.get("agent-A") == 1
    assert engine.vector_clock.get("agent-B") == 1
    assert len(engine.known_messages) == 2

    new_digest = engine.compute_topic_digest("tasks")
    assert new_digest != empty_digest

    # Duplicate message does not advance clock or duplicate in index
    engine.record_message(msg1)
    assert len(engine.known_messages) == 2


def test_anti_entropy_in_sync_request_handling() -> None:
    engine_alice = AntiEntropyEngine(node_id="alice")
    engine_bob = AntiEntropyEngine(node_id="bob")

    msg = GossipMessage(topic="consensus", payload="block-1", origin="validator-1", seq=1)
    engine_alice.record_message(msg)
    engine_bob.record_message(msg)

    # Alice generates sync request
    req = engine_alice.create_sync_request("bob", topic="consensus")
    assert req.frame_type == FrameType.ANTI_ENTROPY_REQ

    # Bob handles request: in sync
    resp = engine_bob.handle_sync_request(req)
    assert resp.frame_type == FrameType.ANTI_ENTROPY_RESP
    assert resp.data.get("status") == "in_sync"
    assert resp.data.get("missing_mids") == []


def test_anti_entropy_out_of_sync_reconciliation() -> None:
    engine_alice = AntiEntropyEngine(node_id="alice")
    engine_bob = AntiEntropyEngine(node_id="bob")

    # Alice has only msg1
    msg1 = GossipMessage(topic="consensus", payload="block-1", origin="validator-1", seq=1)
    engine_alice.record_message(msg1)

    # Bob has msg1 and msg2
    msg2 = GossipMessage(topic="consensus", payload="block-2", origin="validator-1", seq=2)
    engine_bob.record_message(msg1)
    engine_bob.record_message(msg2)

    # Alice requests sync from Bob
    req = engine_alice.create_sync_request("bob", topic="consensus")

    # Bob detects Alice is missing msg2
    resp = engine_bob.handle_sync_request(req)
    assert resp.frame_type == FrameType.ANTI_ENTROPY_RESP
    assert resp.data.get("status") == "reconciliation_needed"
    assert msg2.message_id in resp.message_ids

    # Bob looks up the message
    msgs = engine_bob.get_messages_by_ids(resp.message_ids)
    assert len(msgs) == 1
    assert msgs[0].message_id == msg2.message_id
