# MIT License © 2025 Motohiro Suzuki
from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from dataclasses import dataclass
from typing import Dict, Optional

from transport.message_frame import QSPFrameType, encode_frame, read_frame
from qsp_core.key_epoch import derive_epoch_key, encrypt
from qsp_core.reliability import ReliabilityManager, OutboundRecord


@dataclass
class ClientConfig:
    ack_timeout_sec: float = 0.25
    max_retry: int = 5
    rekey_after_n: int = 5


class QSPClientAsync:
    def __init__(self, host: str = "127.0.0.1", port: int = 9031, stage_tag: str = "ST131", config: Optional[ClientConfig] = None) -> None:
        self.host = host
        self.port = port
        self.stage_tag = stage_tag
        self.config = config or ClientConfig()

        self.session_id = str(uuid.uuid4())
        self.client_id = str(uuid.uuid4())
        self.base_secret = os.urandom(32)

        self.current_epoch = 1
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None

        self._next_seq: Dict[int, int] = {}
        self._rel = ReliabilityManager(ack_timeout_sec=self.config.ack_timeout_sec, max_retry=self.config.max_retry)
        self._rx_task: Optional[asyncio.Task] = None
        self._tx_retrans_task: Optional[asyncio.Task] = None

        self._sent_text_count = 0

    def _log(self, msg: str) -> None:
        print(f"[{self.stage_tag}][CLIENT][INFO] {msg}")

    def _err(self, msg: str) -> None:
        print(f"[{self.stage_tag}][CLIENT][ERROR] {msg}")

    def _ensure(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        if not self._reader or not self._writer:
            raise RuntimeError("not connected")
        return self._reader, self._writer

    def _next_seq_for(self, sid: int) -> int:
        v = self._next_seq.get(sid, 0)
        self._next_seq[sid] = v + 1
        return v

    async def connect(self) -> None:
        self._reader, self._writer = await asyncio.open_connection(self.host, self.port)
        self._log(f"Connected to {self.host}:{self.port}")

        # handshake
        hs = {
            "client_id": self.client_id,
            "session_id": self.session_id,
            "protocol": "QSP-131",
            "timestamp": time.time(),
            "base_secret_hex": self.base_secret.hex(),  # demo: shared secret
            "features": {"ack": True, "rekey": True, "multistream": True, "reorder": True},
        }
        fr = encode_frame(QSPFrameType.HANDSHAKE, 0, 0, 0, self.current_epoch, json.dumps(hs).encode("utf-8"))
        self._writer.write(fr)
        await self._writer.drain()
        self._log(f"Handshake sent: session_id={self.session_id}")

        # wait handshake ack
        ack = await read_frame(self._reader)
        if ack is None or ack.header.ftype != QSPFrameType.ACK:
            raise RuntimeError("handshake ack missing")
        self._log("Handshake ACK received")

        # start receiver + retransmission loop
        self._rx_task = asyncio.create_task(self._rx_loop())
        self._tx_retrans_task = asyncio.create_task(self._retransmit_loop())

    async def close(self) -> None:
        if self._tx_retrans_task:
            self._tx_retrans_task.cancel()
        if self._rx_task:
            self._rx_task.cancel()
        if self._writer:
            self._writer.close()
            await self._writer.wait_closed()
        self._log("Connection closed")

    async def _rx_loop(self) -> None:
        reader, _ = self._ensure()
        while True:
            fr = await read_frame(reader)
            if fr is None:
                return
            h = fr.header
            if h.ftype == QSPFrameType.ACK:
                ok = self._rel.ack(h.sid, h.seq, h.epoch)
                if ok:
                    self._log(f"ACK received sid={h.sid} seq={h.seq} epoch={h.epoch}")
                continue
            if h.ftype == QSPFrameType.NACK:
                # immediate retransmit if present
                rec = self._rel.in_flight.get((h.sid, h.seq))
                if rec and rec.epoch == h.epoch:
                    self._err(f"NACK received sid={h.sid} seq={h.seq} epoch={h.epoch} -> retransmit now")
                    _, writer = self._ensure()
                    writer.write(rec.frame_bytes)
                    await writer.drain()
                continue

    async def _retransmit_loop(self) -> None:
        _, writer = self._ensure()
        while True:
            await asyncio.sleep(0.02)
            rec = self._rel.get_for_retransmit()
            if not rec:
                continue
            self._err(f"Retransmit sid={rec.sid} seq={rec.seq} epoch={rec.epoch} retry={rec.retry}")
            writer.write(rec.frame_bytes)
            await writer.drain()

    async def maybe_rekey(self) -> None:
        # trigger rekey after N text messages
        if self._sent_text_count > 0 and (self._sent_text_count % self.config.rekey_after_n) == 0:
            await self.send_rekey(self.current_epoch + 1)

    async def send_rekey(self, next_epoch: int) -> None:
        _, writer = self._ensure()
        sid = 0
        seq = self._next_seq_for(sid)
        payload = json.dumps({"next_epoch": next_epoch}).encode("utf-8")

        fr = encode_frame(QSPFrameType.REKEY, 0, sid, seq, self.current_epoch, payload)

        # Track REKEY for ACK (epoch is current epoch)
        rec = OutboundRecord(sid=sid, seq=seq, epoch=self.current_epoch, frame_bytes=fr, sent_at=time.time(), retry=0)
        self._rel.track(rec)

        writer.write(fr)
        await writer.drain()
        self._log(f"REKEY request sent epoch={self.current_epoch} -> next_epoch={next_epoch}")

        # apply immediately after REKEY ACK is received (rx_loop will remove it from in_flight)
        # wait until acked or timeout max_retry*timeout
        deadline = time.time() + (self.config.max_retry + 1) * self.config.ack_timeout_sec
        while time.time() < deadline:
            if (sid, seq) not in self._rel.in_flight:
                self.current_epoch = next_epoch
                self._log(f"REKEY switched to epoch={self.current_epoch}")
                return
            await asyncio.sleep(0.02)
        self._err("REKEY failed (no ACK)")

    async def send_text(self, text: str, stream_id: int = 1) -> None:
        await self.maybe_rekey()

        reader, writer = self._ensure()
        sid = int(stream_id)
        seq = self._next_seq_for(sid)
        epoch = self.current_epoch

        ek = derive_epoch_key(self.base_secret, self.session_id, epoch)
        aad = f"{self.session_id}:{sid}:{seq}:{epoch}".encode("utf-8")
        ct = encrypt(ek.aead_key, sid, seq, epoch, text.encode("utf-8"), aad=aad)

        fr = encode_frame(QSPFrameType.TEXT, 0, sid, seq, epoch, ct)

        rec = OutboundRecord(sid=sid, seq=seq, epoch=epoch, frame_bytes=fr, sent_at=time.time(), retry=0)
        self._rel.track(rec)

        writer.write(fr)
        await writer.drain()
        self._sent_text_count += 1
        self._log(f"TEXT sent sid={sid} seq={seq} epoch={epoch} bytes={len(ct)}")
