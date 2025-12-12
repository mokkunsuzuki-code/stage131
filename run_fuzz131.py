# MIT License © 2025 Motohiro Suzuki
import asyncio
from diagnostics.fuzz_tester import send_random_garbage

async def main() -> None:
    await send_random_garbage(host="127.0.0.1", port=9031, rounds=60, stage_tag="ST131")

if __name__ == "__main__":
    asyncio.run(main())
