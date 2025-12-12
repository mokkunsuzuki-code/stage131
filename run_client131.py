# MIT License © 2025 Motohiro Suzuki
import asyncio
from api.qsp_client_async import QSPClientAsync, ClientConfig

async def main() -> None:
    client = QSPClientAsync(host="127.0.0.1", port=9031, stage_tag="ST131",
                            config=ClientConfig(ack_timeout_sec=0.25, max_retry=5, rekey_after_n=3))
    await client.connect()

    # 2 stream 送信 + rekey を混ぜる
    await client.send_text("Hello sid=1 msg0", stream_id=1)
    await client.send_text("Hello sid=2 msg0", stream_id=2)
    await client.send_text("Hello sid=1 msg1", stream_id=1)
    await client.send_text("Hello sid=2 msg1", stream_id=2)
    await asyncio.sleep(1.0)

    await client.close()

if __name__ == "__main__":
    asyncio.run(main())
