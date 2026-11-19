"""Peer reputation, latency tracking, and Sybil/spam mitigation."""

from __future__ import annotations

import time
from typing import Dict, List, Optional

from .models import PeerScore, PeerState


class PeerReputationManager:
    """Calculates dynamic peer reputation scores and detects adversarial behavior."""

    def __init__(self, ban_threshold: float = 0.20, suspect_threshold: float = 0.45) -> None:
        self.ban_threshold = ban_threshold
        self.suspect_threshold = suspect_threshold
        self.scores: Dict[str, PeerScore] = {}
        self.banned_peers: set[str] = set()

    def get_or_create(self, peer_id: str) -> PeerScore:
        if peer_id not in self.scores:
            self.scores[peer_id] = PeerScore(peer_id=peer_id)
        return self.scores[peer_id]

    def record_delivery(self, peer_id: str, is_duplicate: bool, latency_ms: float = 15.0) -> float:
        score_obj = self.get_or_create(peer_id)
        score_obj.record_delivery(is_duplicate=is_duplicate, latency_ms=latency_ms)
        score = score_obj.compute_composite_score()
        if score_obj.state == PeerState.BANNED:
            self.banned_peers.add(peer_id)
        return score

    def record_failure(self, peer_id: str) -> float:
        score_obj = self.get_or_create(peer_id)
        score_obj.record_failure()
        score = score_obj.compute_composite_score()
        if score_obj.state == PeerState.BANNED:
            self.banned_peers.add(peer_id)
        return score

    def is_banned(self, peer_id: str) -> bool:
        return peer_id in self.banned_peers

    def get_score(self, peer_id: str) -> float:
        if peer_id not in self.scores:
            return 0.5
        return self.scores[peer_id].compute_composite_score()

    def list_peers_by_rank(self) -> List[PeerScore]:
        all_scores = list(self.scores.values())
        return sorted(all_scores, key=lambda s: s.compute_composite_score(), reverse=True)
