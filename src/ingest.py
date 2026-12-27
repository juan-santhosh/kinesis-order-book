import argparse
import asyncio
import json
import signal
import time
import uuid
from decimal import Decimal
from typing import Any

import boto3
import websockets

from book import DEPTH, Book
from kinesis import publish

URL = "wss://ws.kraken.com/v2"
FLUSH_SECONDS = 1.0
SNAPSHOT_SECONDS = 300.0

class Session:
    def __init__(self, product: str) -> None:
        self.product = product
        self.session_id = uuid.uuid4().hex
        self.sequence_number = 0
        self.book = Book()
        self.updates: list[dict[str, Any]] = []
        self.last_snapshot_time = float("-inf")

    def record(self, type: str, data: dict[str, Any]) -> dict[str, Any]:
        self.sequence_number += 1

        return {
            "type": type,
            "product": self.product,
            "session": self.session_id,
            "sequence_number": self.sequence_number,
            "received_milliseconds": time.time_ns() // 1_000_000,
            "data": json.dumps(data, separators=(",", ":")),
        }

    def snapshot(self, current_time: float) -> dict[str, Any]:
        self.last_snapshot_time = current_time

        return self.record(
            "snapshot", 
            {
                "changes": self.book.changes(), 
                "checksum": self.book.checksum()
            }
        )

    def handle(
        self, message: dict[str, Any], current_time: float
    ) -> list[dict[str, Any]]:
        
        if message.get("success") is False:
            raise RuntimeError(message.get("error"))

        if message.get("channel") != "book":
            return []

        data = message["data"][0]

        changes = [
            (side, f"{level["price"]:f}", f"{level["qty"]:f}")
            for side, key in (("buy", "bids"), ("sell", "asks"))
            for level in data[key]
        ]

        is_snapshot = message["type"] == "snapshot"

        if is_snapshot:
            self.book = Book()

        self.book.apply(changes)

        if self.book.checksum() != data["checksum"]:
            raise ValueError("Checksum misatch")

        if is_snapshot:
            return [self.snapshot(current_time)]

        self.updates.append({
            "time": time.time_ns() // 1_000_000,
            "changes": changes, "checksum": data["checksum"]
        })

        return []

    def flush(self, current_time: float) -> list[dict[str, Any]]:
        if not self.updates:
            return []
        
        records = [
            self.record("delta", {"updates": self.updates}),
            self.record("top", self.book.top())
        ]
        
        self.updates = []

        if current_time - self.last_snapshot_time >= SNAPSHOT_SECONDS:
            records.append(self.snapshot(current_time))

        return records

async def feed(product: str, queue: asyncio.Queue[dict[str, Any]]) -> None:
    subscribe = json.dumps({
        "method": "subscribe", 
        "params": {
            "channel": "book", 
            "symbol": [product], 
            "depth": DEPTH
        }
    })

    async for websocket in websockets.connect(URL, max_size=None):
        session = Session(product)
        flush_time = time.monotonic() + FLUSH_SECONDS

        try:
            await websocket.send(subscribe)

            async for raw_message in websocket:
                message = json.loads(raw_message, parse_float=Decimal)
                current_time = time.monotonic()

                records = session.handle(message, current_time)

                if current_time >= flush_time:
                    records += session.flush(current_time)
                    flush_time = current_time + FLUSH_SECONDS

                for record in records:
                    queue.put_nowait(record)

        except websockets.ConnectionClosed:
            print("Disconnected, reconnecting")

        except ValueError as error:
            print(f"{error}, reconnecting")

            await websocket.close()
            await asyncio.sleep(1)

        finally:
            for record in session.flush(time.monotonic()):
                queue.put_nowait(record)

async def publish(
    queue: asyncio.Queue[dict[str, Any]], stream: str, client: Any
) -> None:
    
    previous: dict[str, str] = {}

    while True:
        record = await queue.get()
        extra = (
            {"SequenceNumberForOrdering": previous["number"]} 
            if previous else {}
        )

        response = await asyncio.to_thread(
            client.put_record, StreamName=stream, 
            Data=json.dumps(record).encode(),
            PartitionKey=record["product"], **extra
        )

        previous["number"] = response["SequenceNumber"]
        queue.task_done()

async def main(product: str, stream: str) -> None:
    queue = asyncio.Queue(maxsize=5000)

    producer = asyncio.create_task(feed(product, queue))

    consumer = asyncio.create_task(
        publish(queue, stream, boto3.client("kinesis"))
    )

    for stop_signal in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(
            stop_signal, producer.cancel
        )

    done, _ = await asyncio.wait(
        {producer, consumer}, return_when=asyncio.FIRST_COMPLETED
    )

    if consumer in done:
        consumer.result()

    if not producer.cancelled() and producer.done():
        producer.result()

    await asyncio.wait_for(queue.join(), timeout=20)

    consumer.cancel()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument("--stream", required=True)
    parser.add_argument("--product", default="BTC/USD")

    arguments = parser.parse_args()

    asyncio.run(main(arguments.product, arguments.stream))