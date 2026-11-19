"""Cryptographic identity, secure framing, and replay defense."""

from __future__ import annotations

import base64
import os
import struct
from typing import Optional, Set, Tuple

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    PublicFormat,
)

from .models import GossipMessage


class PeerKeyPair:
    """Ed25519 identity key pair for mesh peer authentication."""

    def __init__(self, private_key: Optional[ed25519.Ed25519PrivateKey] = None) -> None:
        self.private_key = private_key or ed25519.Ed25519PrivateKey.generate()
        self.public_key = self.private_key.public_key()
        self.peer_id = self.public_bytes().hex()

    def public_bytes(self) -> bytes:
        return self.public_key.public_bytes(
            encoding=Encoding.Raw,
            format=PublicFormat.Raw,
        )

    def sign(self, data: bytes) -> str:
        sig = self.private_key.sign(data)
        return base64.b64encode(sig).decode("utf-8")

    @staticmethod
    def verify(public_bytes: bytes, signature_b64: str, data: bytes) -> bool:
        try:
            pub = ed25519.Ed25519PublicKey.from_public_bytes(public_bytes)
            sig = base64.b64decode(signature_b64.encode("utf-8"))
            pub.verify(sig, data)
            return True
        except (InvalidSignature, ValueError, Exception):
            return False


class SecureSession:
    """Authenticated encryption session between two peers with replay defense."""

    def __init__(self, session_key: bytes, is_initiator: bool = True) -> None:
        if len(session_key) != 32:
            hkdf = HKDF(
                algorithm=hashes.SHA256(),
                length=32,
                salt=b"agent-p2p-mesh-v1",
                info=b"session-key-derivation",
            )
            self.session_key = hkdf.derive(session_key)
        else:
            self.session_key = session_key

        self.cipher = AESGCM(self.session_key)
        self.is_initiator = is_initiator
        self.send_nonce = 0
        self.recv_nonce_high = -1
        self.seen_nonces: Set[int] = set()
        self.window_size = 1000

    def _make_nonce(self, counter: int, role_prefix: int) -> bytes:
        # 12-byte nonce: 4-byte role prefix + 8-byte big-endian counter
        return struct.pack(">IQ", role_prefix, counter)

    def encrypt_frame(self, plaintext: bytes) -> Tuple[int, bytes]:
        prefix = 1 if self.is_initiator else 2
        nonce_bytes = self._make_nonce(self.send_nonce, prefix)
        ciphertext = self.cipher.encrypt(nonce_bytes, plaintext, None)
        curr_nonce = self.send_nonce
        self.send_nonce += 1
        return curr_nonce, ciphertext

    def decrypt_frame(self, nonce: int, ciphertext: bytes) -> bytes:
        if nonce in self.seen_nonces:
            raise ValueError(f"Replay detected: nonce {nonce} already processed")
        if nonce < (self.recv_nonce_high - self.window_size):
            raise ValueError(f"Nonce {nonce} too old outside sliding window")

        prefix = 2 if self.is_initiator else 1
        nonce_bytes = self._make_nonce(nonce, prefix)
        plaintext = self.cipher.decrypt(nonce_bytes, ciphertext, None)

        self.seen_nonces.add(nonce)
        if nonce > self.recv_nonce_high:
            self.recv_nonce_high = nonce

        # Prune old nonces from set
        if len(self.seen_nonces) > (self.window_size * 2):
            cutoff = self.recv_nonce_high - self.window_size
            self.seen_nonces = {n for n in self.seen_nonces if n >= cutoff}

        return plaintext


class CryptoEngine:
    """Unified cryptographic verification for swarm nodes."""

    def __init__(self, keypair: Optional[PeerKeyPair] = None) -> None:
        self.keypair = keypair or PeerKeyPair()
        self.peer_id = self.keypair.peer_id

    def sign_message(self, message: GossipMessage) -> GossipMessage:
        message.origin = self.peer_id
        canonical = message.compute_digest()
        message.message_id = canonical
        message.signature = self.keypair.sign(canonical.encode("utf-8"))
        return message

    def verify_message(self, message: GossipMessage) -> bool:
        if not message.origin or not message.signature or not message.message_id:
            return False
        expected_digest = message.compute_digest()
        if expected_digest != message.message_id:
            return False
        try:
            pub_bytes = bytes.fromhex(message.origin)
            return PeerKeyPair.verify(
                pub_bytes,
                message.signature,
                expected_digest.encode("utf-8"),
            )
        except Exception:
            return False
