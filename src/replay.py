import argparse
import json
import time
from collections.abc import Iterable
from typing import Any, Iterable

import boto3

from book import Book
from ingest import SNAPSHOT_INTERVAL_SECONDS
from kinesis import read

class Rebuilder:
    def __init__(self) -> None:
        self.book = Book()
        self.session_id = ""
        self.sequence_number = 0
        self.ready = False

    def feed(self, record: dict[str, Any]) -> None:
        session_id = record["session"]
        sequence_number = record["sequence_number"]
        
        same_session = session_id == self.session_id
        
        if same_session and sequence_number <= self.sequence_number:
            return

        if not same_session or sequence_number != self.sequence_number + 1:
            self.ready = False

        self.session_id = session_id
        self.sequence_number = sequence_number

        type, data = record["type"], json.loads(record["data"])

        if type == "snapshot":
            self.book = Book()
            self.ready = True

        if not self.ready:
            return

        if type == "top":
            matches = json.dumps(data) == json.dumps(self.book.top())
        else:
            self.book.apply(data["changes"])
            matches = self.book.checksum() == data["checksum"]

        if not matches:
            print(f"Mismatch at sequence number {self.sequence_number}")
            self.ready = False

def replay(
    records: Iterable[dict[str, Any]], speed: float, start_seconds: float
) -> None:
    
    rebuilder = Rebuilder()
    anchor = None

    for record in records:
        rebuilder.feed(record)

        record_seconds = record["received_milliseconds"] / 1000
        not_started = record_seconds < start_seconds

        if not_started or not rebuilder.ready or record["type"] != "delta":
            continue

        anchor = anchor or (time.monotonic(), record_seconds)
        due_time = anchor[0] + (record_seconds - anchor[1]) / speed

        time.sleep(max(0.0, due_time - time.monotonic()))

        top = rebuilder.book.top(1)

        print(
            f"{record_seconds:.3f} Bid {top['bids'][0]} Ask {top['asks'][0]}"
        )

def main() -> None:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--stream", help="Kinesis stream; omit to read capture.jsonl"
    )

    parser.add_argument("--minutes-ago", type=float, default=10)
    parser.add_argument("--speed", type=float, default=1.0)

    arguments = parser.parse_args()

    if arguments.stream:
        start_seconds = time.time() - arguments.minutes_ago * 60
        warmup_seconds = SNAPSHOT_INTERVAL_SECONDS + 60

        records = read(
            arguments.stream, start_seconds - warmup_seconds,
            boto3.client("kinesis")
        )

        replay(records, arguments.speed, start_seconds)
        
    else:
        with open("capture.jsonl") as capture_file:
            replay(map(json.loads, capture_file), arguments.speed, 0)

if __name__ == "__main__":
    main()