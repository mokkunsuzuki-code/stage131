# MIT License © 2025 Motohiro Suzuki
from __future__ import annotations

import hashlib
import hmac


def hkdf_extract(salt: bytes, ikm: bytes, hash_name: str = "sha256") -> bytes:
    h = getattr(hashlib, hash_name)
    return hmac.new(salt, ikm, h).digest()


def hkdf_expand(prk: bytes, info: bytes, length: int, hash_name: str = "sha256") -> bytes:
    h = getattr(hashlib, hash_name)
    hash_len = h().digest_size
    if length <= 0 or length > 255 * hash_len:
        raise ValueError("invalid length")
    t = b""
    okm = b""
    counter = 1
    while len(okm) < length:
        t = hmac.new(prk, t + info + bytes([counter]), h).digest()
        okm += t
        counter += 1
    return okm[:length]


def hkdf(salt: bytes, ikm: bytes, info: bytes, length: int, hash_name: str = "sha256") -> bytes:
    prk = hkdf_extract(salt, ikm, hash_name=hash_name)
    return hkdf_expand(prk, info, length, hash_name=hash_name)
