"""Unit tests for P2PMeshNode lifecycle, transport, and outbox framing."""

import pytest
from agent_p2p_mesh.models import FrameType, GossipMessage, ProtocolFrame
from agent_p2p_mesh.node import MockNetworkMesh, P2PMeshNode


def test_node_publish_and_subscribe() -> None:
    node = P2PMeshNode(node_id="test-node-1")
    received = []

    node.subscribe("events", callback=lambda msg: received.append(msg))
    node.add_peer("peer-2", topic="events", is_eager=True)

    msg = node.publish("events", {"event": "start"})

    assert len(received) == 1
    assert received[0].message_id == msg.message_id
    assert len(node.delivered_messages) == 1

    outbox = node.drain_outbox()
    assert len(outbox) == 1
    target, frame = outbox[0]
    assert target == "peer-2"
    assert frame.frame_type == FrameType.GOSSIP_EAGER
    assert frame.message.message_id == msg.message_id


def test_node_handle_eager_frame_and_verification() -> None:
    sender = P2PMeshNode(node_id="sender")
    receiver = P2PMeshNode(node_id="receiver")

    delivered_to_cb = []
    receiver.subscribe("alerts", callback=lambda m: delivered_to_cb.append(m))
    sender.add_peer("receiver", topic="alerts")

    msg = sender.publish("alerts", "critical-warning")
    sender_outbox = sender.drain_outbox()

    frame = sender_outbox[0][1]

    # Receiver handles valid frame
    receiver.handle_incoming_frame(frame)
    assert len(delivered_to_cb) == 1
    assert len(receiver.delivered_messages) == 1

    # Tampered message signature fails and is dropped
    tampered_msg = GossipMessage(
        topic="alerts",
        payload="corrupted",
        origin=msg.origin,
        seq=msg.seq,
        signature="bad-sig",
        message_id="bad-id",
    )
    tampered_frame = ProtocolFrame(
        frame_type=FrameType.GOSSIP_EAGER,
        sender="attacker",
        topic="alerts",
        message=tampered_msg,
    )
    receiver.handle_incoming_frame(tampered_frame)
    assert len(delivered_to_cb) == 1  # Unchanged


def test_node_banned_peer_frame_drop() -> None:
    node = P2PMeshNode(node_id="victim")
    # Ban attacker
    for _ in range(4):
        node.reputation.record_failure("attacker")
    assert node.reputation.is_banned("attacker")

    frame = ProtocolFrame(
        frame_type=FrameType.GOSSIP_EAGER,
        sender="attacker",
        topic="general",
    )
    out = node.handle_incoming_frame(frame)
    assert len(out) == 0


def test_node_periodic_tick() -> None:
    node = P2PMeshNode(node_id="node-1")
    node.add_peer("node-2", topic="mesh", is_eager=False)

    msg = node.publish("mesh", "tick-payload")
    node.drain_outbox()

    # Periodic tick generates lazy announcement for lazy peer
    tick_frames = node.periodic_tick()
    assert len(tick_frames) >= 1
    assert any(f.frame_type == FrameType.IHAVE for _, f in tick_frames)
