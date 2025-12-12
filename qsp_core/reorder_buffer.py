# MIT License © 2025 Motohiro Suzuki
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Tuple


@dataclass
class ReorderBuffer:
    expected_seq: int = 0
    buffer: Dict[int, bytes] = field(default_factory=dict)

    def push(self, seq: int, payload: bytes) -> None:
        if seq < self.expected_seq:
            # already delivered; ignore duplicates
            return
        self.buffer[seq] = payload

    def pop_ready(self) -> List[Tuple[int, bytes]]:
        out: List[Tuple[int, bytes]] = []
        while self.expected_seq in self.buffer:
            payload = self.buffer.pop(self.expected_seq)
            out.append((self.expected_seq, payload))
            self.expected_seq += 1
        return out
