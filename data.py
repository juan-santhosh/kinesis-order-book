import asyncio
from dataclasses import dataclass, field
import json
import time

import websockets

KRAKEN_WS_V2_URL = "wss://ws.kraken.com/v2"

@dataclass
class StreamMetrics:
    window_seconds: float = 5.0
    window_start: float = field(default_factory=time.monotonic)
    window_messages: int = 0
    window_bytes: int = 0

    total_messages: int = 0
    total_bytes: int = 0
    snapshot_count: int = 0
    last_snapshot_bytes: int = 0
    max_snapshot_bytes: int = 0

    def record_frame(
        self, raw_message: str | bytes, message_type: str | None = None
    ) -> None:
        
        if isinstance(raw_message, str):
            wire_bytes = len(raw_message.encode("utf-8"))
        else:
            wire_bytes = len(raw_message)

        self.window_messages += 1
        self.window_bytes += wire_bytes
        self.total_messages += 1
        self.total_bytes += wire_bytes

        if message_type == "snapshot":
            self.snapshot_count += 1
            self.last_snapshot_bytes = wire_bytes
            if wire_bytes > self.max_snapshot_bytes:
                self.max_snapshot_bytes = wire_bytes

    def flush_if_due(self) -> str | None:
        now = time.monotonic()
        elapsed = now - self.window_start

        if elapsed < self.window_seconds:
            return None

        messages_per_sec = self.window_messages / elapsed
        bytes_per_sec = self.window_bytes / elapsed
        kb_per_sec = bytes_per_sec / 1024.0

        summary = (
            f"rate={messages_per_sec:.1f} msg/s, {bytes_per_sec:.0f} B/s "
            f"({kb_per_sec:.2f} KiB/s) | "
            f"snapshots={self.snapshot_count} "
            f"last_snap={self.last_snapshot_bytes} B "
            f"max_snap={self.max_snapshot_bytes} B | "
            f"total={self.total_messages} msgs / {self.total_bytes} B"
        )

        self.window_start = now
        self.window_messages = 0
        self.window_bytes = 0

        return summary

async def stream_kraken_book(
    symbols: list[str], depth: int = 25, report_every_seconds: float = 5.0
) -> None:
    
    metrics = StreamMetrics(window_seconds=report_every_seconds)

    while True:
        try:
            async with websockets.connect(KRAKEN_WS_V2_URL) as websocket:
                subscription_message = {
                    "method": "subscribe",
                    "params": {
                        "channel": "book",
                        "symbol": symbols,
                        "depth": depth,
                        "snapshot": True,
                    },
                }

                await websocket.send(json.dumps(subscription_message))

                async for raw_message in websocket:
                    message = json.loads(raw_message)
                    channel = message.get("channel")

                    if channel == "heartbeat":
                        metrics.record_frame(
                            raw_message, message_type="heartbeat"
                        )
                        
                    elif channel == "book":
                        message_type = message.get("type")
                        metrics.record_frame(raw_message, message_type)

                        if message_type == "snapshot":
                            for entry in message.get("data", []):
                                if isinstance(raw_message, str):
                                    wire_bytes = len(raw_message.encode("utf-8"))
                                else:
                                    wire_bytes = len(raw_message)

                                print(
                                    f"[SNAPSHOT] {entry.get('symbol')} depth={depth} "
                                    f"raw_frame={wire_bytes} B "
                                    f"bids={len(entry.get('bids', []))} "
                                    f"asks={len(entry.get('asks', []))} "
                                    f"checksum={entry.get('checksum')}"
                                )
                    else:
                        metrics.record_frame(raw_message, message_type="control")

                    report = metrics.flush_if_due()

                    if report:
                        print(f"[METRICS] {report}")

        except Exception as e:
            print(f"Error: {e}. Reconnecting in 5 seconds...")
            await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(stream_kraken_book(["BTC/USD", "ETH/USD"], depth=1000))