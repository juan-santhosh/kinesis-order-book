import argparse
import json
import time
from typing import Any, Iterable

from book import Book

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
    records: Iterable[dict[str, Any]], speed: float, skip_seconds: float
) -> None:
    
    rebuilder = Rebuilder()
    first_milliseconds = None
    start_time = 0.0

    for record in records:
        rebuilder.feed(record)

        if first_milliseconds is None:
            first_milliseconds = record["received_milliseconds"]

        elapsed_ms = record["received_milliseconds"] - first_milliseconds
        elapsed_seconds = elapsed_ms / 1000

        not_ready = (
            elapsed_seconds < skip_seconds 
                or not rebuilder.ready 
                or record["type"] != "delta"
        )

        if not_ready:
            continue

        duration = (elapsed_seconds - skip_seconds) / speed

        start_time = start_time or time.monotonic() - duration
        due_time = start_time + duration

        time.sleep(max(0.0, due_time - time.monotonic()))

        top = rebuilder.book.top(1)

        print(
            f"{elapsed_seconds:9.3f}s "
            f"bid {top['bids'][0]}  ask {top['asks'][0]}"
        )

def main() -> None:
    parser = argparse.ArgumentParser()

    parser.add_argument("path", nargs="?", default="capture.jsonl")
    parser.add_argument("--speed", type=float, default=1.0)
    parser.add_argument("--skip-seconds", type=float, default=0.0)

    arguments = parser.parse_args()

    with open(arguments.path) as capture_file:
        replay(
            map(json.loads, capture_file), 
            arguments.speed, 
            arguments.skip_seconds
        )

if __name__ == "__main__":
    main()