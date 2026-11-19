#!/usr/bin/env python3
"""Example: Cryptographic Identity, Noise-Style AES-GCM Framing, and Replay Defense."""

import os
from agent_p2p_mesh.crypto import CryptoEngine, PeerKeyPair, SecureSession
from agent_p2p_mesh.models import GossipMessage


def main() -> None:
    print("=== Agent P2P Gossip Mesh: Cryptographic Framing & Replay Defense ===")

    # 1. Peer Identity and Ed25519 Signatures
    node_a = CryptoEngine()
    node_b = CryptoEngine()

    print(f"Node A Identity (Ed25519 PubKey): {node_a.peer_id[:24]}...")
    print(f"Node B Identity (Ed25519 PubKey): {node_b.peer_id[:24]}...")

    msg = GossipMessage(
        topic="agent-escrow",
        payload={"transfer": 5000, "token": "USDC", "recipient": "0xSwarmTreasury"},
        origin=node_a.peer_id,
        seq=1,
    )
    node_a.sign_message(msg)
    print(f"\nSigned message digest: {msg.message_id}")
    print(f"Signature (base64): {msg.signature[:32]}...")

    # Node B verifies
    is_valid = node_b.verify_message(msg)
    print(f"Node B cryptographic verification: {'VERIFIED' if is_valid else 'FAILED'}")

    # 2. Secure Framing Session with Nonce Replay Defense
    shared_key = os.urandom(32)
    session_a = SecureSession(session_key=shared_key, is_initiator=True)
    session_b = SecureSession(session_key=shared_key, is_initiator=False)

    plaintext = b'{"command": "EXECUTE_ARBITRATION", "sla_id": "sla-99"}'
    nonce, ciphertext = session_a.encrypt_frame(plaintext)
    print(f"\nEncrypted Frame: nonce={nonce} ciphertext_bytes={len(ciphertext)}")

    decrypted = session_b.decrypt_frame(nonce, ciphertext)
    print(f"Decrypted successfully by Node B: {decrypted.decode('utf-8')}")

    # Replay Attack Demonstration
    print("\nSimulating replay attack with captured frame...")
    try:
        session_b.decrypt_frame(nonce, ciphertext)
        print("ERROR: Replay was accepted!")
    except ValueError as e:
        print(f"REPLAY ATTACK THWARTED: {e}")

    print("\nCryptographic identity and secure framing demonstrated successfully.\n")


if __name__ == "__main__":
    main()
