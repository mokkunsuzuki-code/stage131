# MIT License © 2025 Motohiro Suzuki
from __future__ import annotations

import asyncio
import struct
from dataclasses import dataclass
from enum import IntEnum
from typing import Optional

# 16 bytes fixed header
# type:1, flags:1, sid:2, seq:4, epoch:2, payload_len:4, reserved:2 = 16
_HEADER_STRUCT = struct.Struct("!BBHIHIH")


class QSPFrameType(IntEnum):
    HANDSHAKE = 1
    TEXT = 2
    ACK = 3
    NACK = 4
    REKEY = 5
    ERROR = 6
    CLOSE = 7


@dataclass(frozen=True)
class QSPFrameHeader:
    ftype: QSPFrameType
    flags: int
    sid: int
    seq: int
    epoch: int
    payload_len: int
    reserved: int = 0


@dataclass(frozen=True)
class QSPFrame:
    header: QSPFrameHeader
    payload: bytes


def encode_frame(ftype: QSPFrameType, flags: int, sid: int, seq: int, epoch: int, payload: bytes) -> bytes:
    if sid < 0 or sid > 0xFFFF:
        raise ValueError("sid must be 0..65535")
    if epoch < 0 or epoch > 0xFFFF:
        raise ValueError("epoch must be 0..65535")
    if seq < 0 or seq > 0xFFFFFFFF:
        raise ValueError("seq must be 0..2^32-1")
    if len(payload) > 0xFFFFFFFF:
        raise ValueError("payload too large")
    header = _HEADER_STRUCT.pack(int(ftype), flags & 0xFF, sid, seq, epoch, len(payload), 0)
    return header + payload


async def read_frame(reader: asyncio.StreamReader, *, max_payload: int = 1_000_000) -> Optional[QSPFrame]:
    try:
        hb = await reader.readexactly(_HEADER_STRUCT.size)
    except asyncio.IncompleteReadError:
        return None
    (ft, flags, sid, seq, epoch, plen, reserved) = _HEADER_STRUCT.unpack(hb)
    if plen > max_payload:
        # drain minimal and fail fast
        raise ValueError(f"payload too large: {plen}")
    payload = await reader.readexactly(plen) if plen else b""
    header = QSPFrameHeader(QSPFrameType(ft), flags, sid, seq, epoch, plen, reserved)
    return QSPFrame(header, payload)
