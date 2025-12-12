# MIT License © 2025 Motohiro Suzuki
from __future__ import annotations

import hashlib
import hmac
import struct
from dataclasses import dataclass
from typing import Tuple

from .hkdf import hkdf

try:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
except Exception as e:  # pragma: no cover
    AESGCM = None  # type: ignore


@dataclass
class EpochKeys:
    epoch: int
    aead_key: bytes  # 32 bytes


def derive_epoch_key(base_secret: bytes, session_id: str, epoch: int) -> EpochKeys:
    # salt: session_id bytes, info: fixed label + epoch
    salt = session_id.encode("utf-8")
    info = b"QSP-131-EPOCH-" + struct.pack("!H", epoch)
    key = hkdf(salt=salt, ikm=base_secret, info=info, length=32)
    return EpochKeys(epoch=epoch, aead_key=key)


def derive_nonce(aead_key: bytes, sid: int, seq: int, epoch: int) -> bytes:
    # deterministic nonce derived from key + unique tuple
    msg = struct.pack("!HIH", sid & 0xFFFF, seq & 0xFFFFFFFF, epoch & 0xFFFF)
    digest = hmac.new(aead_key, msg, hashlib.sha256).digest()
    return digest[:12]


def encrypt(aead_key: bytes, sid: int, seq: int, epoch: int, plaintext: bytes, aad: bytes) -> bytes:
    if AESGCM is None:
        raise RuntimeError("cryptography is required: pip install cryptography")
    nonce = derive_nonce(aead_key, sid, seq, epoch)
    return AESGCM(aead_key).encrypt(nonce, plaintext, aad)


def decrypt(aead_key: bytes, sid: int, seq: int, epoch: int, ciphertext: bytes, aad: bytes) -> bytes:
    if AESGCM is None:
        raise RuntimeError("cryptography is required: pip install cryptography")
    nonce = derive_nonce(aead_key, sid, seq, epoch)
    return AESGCM(aead_key).decrypt(nonce, ciphertext, aad)
