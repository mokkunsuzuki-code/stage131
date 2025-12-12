# MIT License © 2025 Motohiro Suzuki
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Dict, Tuple, Optional


@dataclass
class OutboundRecord:
    sid: int
    seq: int
    epoch: int
    frame_bytes: bytes
    sent_at: float
    retry: int = 0


class ReliabilityManager:
    def __init__(self, *, ack_timeout_sec: float = 0.25, max_retry: int = 5) -> None:
        self.ack_timeout_sec = ack_timeout_sec
        self.max_retry = max_retry
        self.in_flight: Dict[Tuple[int, int], OutboundRecord] = {}  # (sid, seq)

    def track(self, rec: OutboundRecord) -> None:
        self.in_flight[(rec.sid, rec.seq)] = rec

    def ack(self, sid: int, seq: int, epoch: int) -> bool:
        rec = self.in_flight.get((sid, seq))
        if not rec:
            return False
        # epoch must match the sent epoch (core rule)
        if rec.epoch != epoch:
            return False
        del self.in_flight[(sid, seq)]
        return True

    def get_for_retransmit(self) -> Optional[OutboundRecord]:
        now = time.time()
        for key, rec in list(self.in_flight.items()):
            if now - rec.sent_at >= self.ack_timeout_sec:
                if rec.retry >= self.max_retry:
                    # give up: drop it
                    del self.in_flight[key]
                    continue
                rec.retry += 1
                rec.sent_at = now
                return rec
        return None
