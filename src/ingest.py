import argparse
import asyncio
import json
import time
import uuid
from decimal import Decimal
from typing import Any, TextIO

import boto3
import websockets

from book import DEPTH, Book
from kinesis import publish

URL = "wss://ws.kraken.com/v2"
SNAPSHOT_INTERVAL_SECONDS = 300
TOP_INTERVAL_SECONDS = 0.5

def subscribe_message(product: str) -> str:
    return json.dumps({
        "method": "subscribe", 
        "params": {
            "channel": "book", 
            "symbol": [product], 
            "depth": DEPTH
        }
    })

class Session:
    def __init__(self, product: str) -> None:
        self.product = product
        self.session_id = uuid.uuid4().hex
        self.sequence_number = 0
        self.book = Book()
        self.last_snapshot_time = self.last_top_time = float("-inf")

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

    def handle(self, message: dict[str, Any], current_time: float) -> list[dict[str, Any]]:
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

        records = []

        if not is_snapshot:
            record = self.record(
                "delta", {"changes": changes, "checksum": data["checksum"]}
            )

            records.append(record)

        time_since_snapshot = current_time - self.last_snapshot_time

        if is_snapshot or time_since_snapshot >= SNAPSHOT_INTERVAL_SECONDS:
            record = self.record(
                "snapshot", {
                    "changes": self.book.changes(), 
                    "checksum": data["checksum"]
                }
            )

            records.append(record)
            
            self.last_snapshot_time = current_time

        if current_time - self.last_top_time >= TOP_INTERVAL_SECONDS:
            records.append(self.record("top", self.book.top()))
            self.last_top_time = current_time

        return records

async def run(product: str, queue: asyncio.Queue[dict[str, Any]]) -> None:
    async for websocket in websockets.connect(URL, max_size=None):
        session = Session(product)

        try:
            await websocket.send(subscribe_message(product))

            async for raw_message in websocket:
                message = json.loads(raw_message, parse_float=Decimal)

                for record in session.handle(message, time.monotonic()):
                    await queue.put(record)

        except websockets.ConnectionClosed:
            print("Disconnected, reconnecting")

        except ValueError as error:
            print(f"{error}, reconnecting")

            await websocket.close()
            await asyncio.sleep(1)

async def write(
    queue: asyncio.Queue[dict[str, Any]], output_file: TextIO
) -> None:
    
    while True:
        output_file.write(json.dumps(await queue.get()) + "\n")

async def main(stream: str | None) -> None:
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=5000)

    with open("capture.jsonl", "a", buffering=1) as capture_file:
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(run("BTC/USD", queue))

            if stream:
                tasks.create_task(
                    publish(queue, stream, boto3.client("kinesis"))
                )
            else:
                tasks.create_task(write(queue, capture_file))

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    
    parser.add_argument(
        "--stream", help="Kinesis stream; omit to write capture.jsonl"
    )

    asyncio.run(main(parser.parse_args().stream))