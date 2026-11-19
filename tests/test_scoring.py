"""Unit tests for peer reputation manager and Sybil/spam scoring."""

import pytest
from agent_p2p_mesh.models import PeerScore, PeerState
from agent_p2p_mesh.scoring import PeerReputationManager


def test_reputation_scoring_and_ranking() -> None:
    rep = PeerReputationManager(ban_threshold=0.20, suspect_threshold=0.45)

    assert not rep.is_banned("peer-1")
    assert rep.get_score("peer-1") == 0.5  # default

    # Peer 1: Excellent deliveries
    for _ in range(10):
        rep.record_delivery("peer-1", is_duplicate=False, latency_ms=10.0)
    score1 = rep.get_score("peer-1")
    assert score1 > 0.8
    assert not rep.is_banned("peer-1")

    # Peer 2: High latency and duplicates
    for _ in range(10):
        rep.record_delivery("peer-2", is_duplicate=True, latency_ms=450.0)
    score2 = rep.get_score("peer-2")
    assert score2 < score1

    # Peer 3: Multiple validation failures trigger ban
    for _ in range(4):
        rep.record_failure("peer-3")
    assert rep.is_banned("peer-3")
    score3 = rep.get_score("peer-3")
    assert score3 < 0.2

    # Ranking
    ranked = rep.list_peers_by_rank()
    assert len(ranked) == 3
    assert ranked[0].peer_id == "peer-1"
    assert ranked[-1].peer_id == "peer-3"
