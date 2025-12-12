# MIT License © 2025 Motohiro Suzuki
import asyncio
import time
from api.qsp_client_async import QSPClientAsync, ClientConfig

async def main(rounds: int = 80) -> None:
    client = QSPClientAsync(
        host="127.0.0.1",
        port=9031,
        stage_tag="ST131",
        config=ClientConfig(ack_timeout_sec=0.25, max_retry=5, rekey_after_n=10),
    )
    await client.connect()

    start = time.perf_counter()

    # 4 streams interleave
    for i in range(rounds):
        sid = (i % 4) + 1
        await client.send_text(f"[Stage131 BENCH] round={i} sid={sid}", stream_id=sid)

    await asyncio.sleep(1.0)
    await client.close()

    end = time.perf_counter()
    total = end - start
    print(f"[ST131][BENCH] rounds={rounds} total_sec={total:.3f} rps={(rounds/total):.1f}")

if __name__ == "__main__":
    asyncio.run(main())
