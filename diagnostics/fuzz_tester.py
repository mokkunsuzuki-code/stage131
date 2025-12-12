# MIT License © 2025 Motohiro Suzuki
from __future__ import annotations

import asyncio
import os
import random
import struct
from typing import Optional


async def send_random_garbage(
    host: str,
    port: int,
    rounds: int = 50,
    stage_tag: str = "ST131",
    seed: Optional[int] = None,
) -> None:
    if seed is not None:
        random.seed(seed)

    reader, writer = await asyncio.open_connection(host, port)

    def log(msg: str) -> None:
        print(f"[{stage_tag}][FUZZ] {msg}")

    for i in range(rounds):
        mode = random.choice(["random_bytes", "short_header", "bad_len", "valid_header_garbage"])
        log(f"[ROUND {i:02d}] mode={mode}")

        if mode == "random_bytes":
            blob = os.urandom(random.randint(1, 200))
            writer.write(blob)

        elif mode == "short_header":
            # send fewer than header bytes
            blob = os.urandom(random.randint(1, 15))
            writer.write(blob)

        elif mode == "bad_len":
            # craft header with huge payload len; server should reject without crashing
            # type=99, flags=0, sid=1, seq=0, epoch=1, plen=0x7FFFFFFF, reserved=0
            hdr = struct.pack("!BBHIHIH", 99, 0, 1, 0, 1, 0x7FFFFFFF, 0)
            writer.write(hdr)

        else:  # valid_header_garbage
            plen = random.randint(0, 200)
            ftype = random.randint(1, 200)
            hdr = struct.pack("!BBHIHIH", ftype, 0, random.randint(0, 5), random.randint(0, 50), random.randint(1, 3), plen, 0)
            writer.write(hdr + os.urandom(plen))

        await writer.drain()
        await asyncio.sleep(0.01)

    writer.close()
    await writer.wait_closed()
    log("done")
