"""Unit tests for cryptographic keys, secure sessions, and replay defense."""

import os
import pytest
from agent_p2p_mesh.crypto import CryptoEngine, PeerKeyPair, SecureSession
from agent_p2p_mesh.models import GossipMessage


def test_peer_keypair_sign_and_verify() -> None:
    kp = PeerKeyPair()
    assert len(kp.peer_id) == 64  # 32 bytes hex
    data = b"swarm-mission-consensus"

    sig = kp.sign(data)
    assert isinstance(sig, str)

    # Valid verification
    assert PeerKeyPair.verify(kp.public_bytes(), sig, data)

    # Tampered data fails
    assert not PeerKeyPair.verify(kp.public_bytes(), sig, b"tampered-mission")

    # Invalid public key bytes fail
    assert not PeerKeyPair.verify(b"\x00" * 32, sig, data)


def test_crypto_engine_sign_and_verify_message() -> None:
    crypto = CryptoEngine()
    msg = GossipMessage(
        topic="trading-signals",
        payload={"pair": "SOL/USDC", "action": "BUY", "entry": 142.5},
        origin="will-be-overwritten",
        seq=1,
    )

    crypto.sign_message(msg)
    assert msg.origin == crypto.peer_id
    assert msg.signature != ""
    assert msg.message_id != ""

    # Legitimate message verifies
    assert crypto.verify_message(msg)

    # Tampered payload fails verification
    msg_tampered = GossipMessage(
        topic=msg.topic,
        payload={"pair": "SOL/USDC", "action": "SELL", "entry": 142.5},
        origin=msg.origin,
        seq=msg.seq,
        timestamp=msg.timestamp,
        ttl=msg.ttl,
        hops=msg.hops,
        signature=msg.signature,
        message_id=msg.message_id,
    )
    assert not crypto.verify_message(msg_tampered)

    # Invalid origin hex fails
    msg_bad_origin = GossipMessage(
        topic=msg.topic,
        payload=msg.payload,
        origin="invalid_hex_string",
        seq=msg.seq,
        signature=msg.signature,
        message_id=msg.message_id,
    )
    assert not crypto.verify_message(msg_bad_origin)


def test_secure_session_encryption_and_replay_defense() -> None:
    shared_secret = os.urandom(32)
    session_alice = SecureSession(session_key=shared_secret, is_initiator=True)
    session_bob = SecureSession(session_key=shared_secret, is_initiator=False)

    plaintext = b"confidential-state-delta"
    nonce, ciphertext = session_alice.encrypt_frame(plaintext)

    # Bob successfully decrypts
    decrypted = session_bob.decrypt_frame(nonce, ciphertext)
    assert decrypted == plaintext

    # Bob detects replay attack with same nonce
    with pytest.raises(ValueError, match="Replay detected"):
        session_bob.decrypt_frame(nonce, ciphertext)

    # Multiple successive frames work
    for i in range(1, 10):
        n, ct = session_alice.encrypt_frame(f"frame-{i}".encode("utf-8"))
        dec = session_bob.decrypt_frame(n, ct)
        assert dec == f"frame-{i}".encode("utf-8")

    # Bob detects old unseen nonce outside sliding window
    session_bob.recv_nonce_high = 2000
    with pytest.raises(ValueError, match="too old outside sliding window"):
        session_bob.decrypt_frame(500, ciphertext)
