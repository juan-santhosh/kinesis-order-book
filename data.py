import asyncio
from datetime import datetime, timezone
import json

import websockets

KRAKEN_WS_V2_URL = "wss://ws.kraken.com/v2"

async def stream_kraken_book(
    symbols: list[str], depth: int = 25, snapshot: bool = True
) -> None:

    while True:
        try:
            async with websockets.connect(KRAKEN_WS_V2_URL) as websocket:
                subscription_message = {
                    "method": "subscribe",
                    "params": {
                        "channel": "book",
                        "symbol": symbols,
                        "depth": depth,
                        "snapshot": snapshot,
                    },
                }

                await websocket.send(json.dumps(subscription_message))

                async for raw_message in websocket:
                    ingestion_timestamp = datetime.now(timezone.utc).isoformat()
                    message = json.loads(raw_message)

                    channel = message.get("channel")
                    if channel == "heartbeat":
                        continue

                    if message.get("method") == "subscribe":
                        print(f"[{ingestion_timestamp}]: {message}")
                        continue

                    if channel == "book":
                        message_type = message.get("type")

                        for entry in message.get("data", []):
                            print(
                                f"[{ingestion_timestamp}] {message_type} "
                                f"{entry.get('symbol')} "
                                f"bids={len(entry.get('bids', []))} "
                                f"asks={len(entry.get('asks', []))} "
                                f"checksum={entry.get('checksum')}"
                            )

        except Exception as e:
            print(f"Error: {e}. Reconnecting in 5 seconds...")
            await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(
        stream_kraken_book(["BTC/USD", "ETH/USD"], depth=25, snapshot=True)
    )