"""Integration tests for end-to-end swarm broadcast, partition recovery, and adversarial mitigation."""

import pytest
from agent_p2p_mesh.crypto import CryptoEngine
from agent_p2p_mesh.models import FrameType, GossipMessage, ProtocolFrame
from agent_p2p_mesh.node import MockNetworkMesh, P2PMeshNode


def test_swarm_epidemic_broadcast_and_pruning() -> None:
    """Verify 10-node swarm achieves 100% message delivery with PlumTree cycle pruning."""
    mesh = MockNetworkMesh()
    nodes = [P2PMeshNode(node_id=f"agent-{i:02d}") for i in range(10)]

    for n in nodes:
        mesh.add_node(n)
        n.subscribe("task-orch")

    # Connect nodes in a ring with chords
    for i in range(10):
        nxt = (i + 1) % 10
        chord = (i + 3) % 10
        nodes[i].add_peer(nodes[nxt].node_id, "task-orch")
        nodes[i].add_peer(nodes[chord].node_id, "task-orch")

    # Publish 4 messages from different nodes
    for m in range(4):
        sender = nodes[m * 2]
        sender.publish("task-orch", {"mission_id": f"mission-{m}", "value": m * 100})

    frames_processed = mesh.run_until_quiescence()
    assert frames_processed > 0

    # Verify each node received all 4 messages
    for n in nodes:
        delivered_ids = {msg.payload["mission_id"] for msg in n.delivered_messages}
        assert delivered_ids == {"mission-0", "mission-1", "mission-2", "mission-3"}

    # Verify cycles were pruned (PRUNE messages sent)
    total_prunes = sum(n.plumtree.stats.prunes_sent for n in nodes)
    assert total_prunes > 0


def test_swarm_partition_and_anti_entropy_reconciliation() -> None:
    """Verify that after network partition, anti-entropy detects and reconciles missed messages."""
    mesh = MockNetworkMesh()
    alice = P2PMeshNode(node_id="alice")
    bob = P2PMeshNode(node_id="bob")

    mesh.add_node(alice)
    mesh.add_node(bob)
    alice.subscribe("state-sync")
    bob.subscribe("state-sync")

    alice.add_peer("bob", "state-sync")
    bob.add_peer("alice", "state-sync")

    # Partition alice and bob
    mesh.partition("alice", "bob")

    # Alice publishes message while partitioned
    msg1 = alice.publish("state-sync", {"val": "partitioned-data-1"})
    mesh.run_until_quiescence()

    # Bob did not receive it due to partition
    assert len(bob.delivered_messages) == 0

    # Heal partition
    mesh.heal_partition("alice", "bob")

    # Bob initiates anti-entropy sync with Alice
    sync_req = bob.anti_entropy.create_sync_request("alice", "state-sync")
    alice_resp = alice.anti_entropy.handle_sync_request(sync_req)

    assert alice_resp.frame_type == FrameType.ANTI_ENTROPY_RESP
    assert alice_resp.data.get("status") == "reconciliation_needed"
    assert msg1.message_id in alice_resp.message_ids

    # Bob requests the missing message via GRAFT
    bob.handle_incoming_frame(alice_resp)
    # Alice handles the GRAFT and delivers msg1
    mesh.run_until_quiescence()

    # Bob now has the message delivered
    assert any(m.message_id == msg1.message_id for m in bob.delivered_messages)


def test_adversarial_peer_mitigation() -> None:
    """Verify that peers sending invalid signatures or spam get penalized and banned."""
    node = P2PMeshNode(node_id="honest-node")
    node.subscribe("secure-channel")
    node.add_peer("bad-actor", "secure-channel")

    for i in range(5):
        # Create forged message with fake signature
        fake_msg = GossipMessage(
            topic="secure-channel",
            payload=f"exploit-{i}",
            origin="bad-actor",
            seq=i,
            signature="bogus-signature",
            message_id=f"fake-id-{i}",
        )
        frame = ProtocolFrame(
            frame_type=FrameType.GOSSIP_EAGER,
            sender="bad-actor",
            topic="secure-channel",
            message=fake_msg,
        )
        node.handle_incoming_frame(frame)

    assert node.reputation.is_banned("bad-actor")
    assert len(node.delivered_messages) == 0
