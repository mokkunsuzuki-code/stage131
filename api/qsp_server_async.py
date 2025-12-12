# MIT License © 2025 Motohiro Suzuki
from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

from transport.message_frame import QSPFrameType, encode_frame, read_frame
from qsp_core.key_epoch import derive_epoch_key, decrypt
from qsp_core.reorder_buffer import ReorderBuffer


@dataclass
class SessionState:
    session_id: str
    base_secret: bytes
    current_epoch: int = 1
    # allow epoch-1 for short grace window
    old_epoch_grace_sec: float = 1.0
    rekey_applied_at: float = 0.0
    reorder: Dict[int, ReorderBuffer] = None  # sid -> ReorderBuffer

    def __post_init__(self) -> None:
        if self.reorder is None:
            self.reorder = {}


class QSPServerAsync:
    def __init__(self, host: str = "127.0.0.1", port: int = 9031, stage_tag: str = "ST131") -> None:
        self.host = host
        self.port = port
        self.stage_tag = stage_tag
        self._server: Optional[asyncio.base_events.Server] = None

    def _log(self, msg: str) -> None:
        print(f"[{self.stage_tag}][SERVER][INFO] {msg}")

    def _err(self, msg: str) -> None:
        print(f"[{self.stage_tag}][SERVER][ERROR] {msg}")

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle_client, self.host, self.port)
        sock = self._server.sockets[0].getsockname() if self._server.sockets else (self.host, self.port)
        self._log(f"Server started on {sock}")
        async with self._server:
            await self._server.serve_forever()

    def _epoch_allowed(self, st: SessionState, epoch: int) -> bool:
        if epoch == st.current_epoch:
            return True
        if epoch == st.current_epoch - 1:
            # allow only shortly after rekey
            if (time.time() - st.rekey_applied_at) <= st.old_epoch_grace_sec:
                return True
        return False

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        self._log(f"Client connected from {peer}")

        session: Optional[SessionState] = None

        try:
            # 1) handshake
            frame = await read_frame(reader)
            if frame is None or frame.header.ftype != QSPFrameType.HANDSHAKE:
                self._err("Handshake missing; closing")
                writer.close()
                await writer.wait_closed()
                return

            payload = json.loads(frame.payload.decode("utf-8"))
            session_id = payload["session_id"]
            base_secret = bytes.fromhex(payload["base_secret_hex"])
            features = payload.get("features", {})
            self._log(f"Handshake received: session_id={session_id} features={features}")

            session = SessionState(session_id=session_id, base_secret=base_secret, current_epoch=1, rekey_applied_at=time.time())

            # handshake ack (ACK frame with sid=0 seq=0 epoch=1)
            writer.write(encode_frame(QSPFrameType.ACK, 0, 0, 0, session.current_epoch, b""))
            await writer.drain()

            # 2) main loop
            while True:
                fr = await read_frame(reader)
                if fr is None:
                    self._log(f"Client disconnected normally: {peer}")
                    break

                h = fr.header

                if h.ftype == QSPFrameType.REKEY:
                    # rekey request
                    if not session or not self._epoch_allowed(session, h.epoch):
                        self._err(f"REKEY rejected (epoch={h.epoch})")
                        writer.write(encode_frame(QSPFrameType.NACK, 0, h.sid, h.seq, h.epoch, b""))
                        await writer.drain()
                        continue

                    try:
                        data = json.loads(fr.payload.decode("utf-8") or "{}")
                        next_epoch = int(data["next_epoch"])
                    except Exception:
                        self._err("REKEY bad payload")
                        writer.write(encode_frame(QSPFrameType.NACK, 0, h.sid, h.seq, h.epoch, b""))
                        await writer.drain()
                        continue

                    # ACK REKEY first
                    writer.write(encode_frame(QSPFrameType.ACK, 0, h.sid, h.seq, h.epoch, b""))
                    await writer.drain()

                    # apply new epoch
                    if next_epoch == session.current_epoch + 1:
                        session.current_epoch = next_epoch
                        session.rekey_applied_at = time.time()
                        self._log(f"REKEY applied new_epoch={session.current_epoch}")
                    else:
                        self._err(f"REKEY ignored: next_epoch={next_epoch} current={session.current_epoch}")

                    continue

                if h.ftype == QSPFrameType.TEXT:
                    if not session or not self._epoch_allowed(session, h.epoch):
                        self._err(f"TEXT rejected: epoch={h.epoch} current={session.current_epoch if session else None}")
                        writer.write(encode_frame(QSPFrameType.NACK, 0, h.sid, h.seq, h.epoch, b""))
                        await writer.drain()
                        continue

                    # decrypt
                    try:
                        ek = derive_epoch_key(session.base_secret, session.session_id, h.epoch)
                        aad = f"{session.session_id}:{h.sid}:{h.seq}:{h.epoch}".encode("utf-8")
                        pt = decrypt(ek.aead_key, h.sid, h.seq, h.epoch, fr.payload, aad=aad)
                    except Exception as e:
                        self._err(f"Decrypt failed sid={h.sid} seq={h.seq} epoch={h.epoch}: {e}")
                        writer.write(encode_frame(QSPFrameType.NACK, 0, h.sid, h.seq, h.epoch, b""))
                        await writer.drain()
                        continue

                    # ACK always for received seq (even if out-of-order)
                    writer.write(encode_frame(QSPFrameType.ACK, 0, h.sid, h.seq, h.epoch, b""))
                    await writer.drain()

                    # reorder buffer per sid
                    rb = session.reorder.get(h.sid)
                    if rb is None:
                        rb = ReorderBuffer(expected_seq=0)
                        session.reorder[h.sid] = rb

                    rb.push(h.seq, pt)
                    ready = rb.pop_ready()
                    for seq, payload in ready:
                        try:
                            txt = payload.decode("utf-8", errors="replace")
                        except Exception:
                            txt = repr(payload)
                        self._log(f"DELIVER sid={h.sid} seq={seq} epoch={h.epoch} text={txt}")

                    continue

                # ignore other types safely
                self._err(f"Unknown frame type: {h.ftype}")

        except Exception as e:
            # Important: do not crash on fuzz; close session
            self._err(f"Exception: {e}")
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass
            self._log(f"Session closed: {peer}")
