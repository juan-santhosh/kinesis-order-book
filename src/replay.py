import argparse
import json
import time
from collections.abc import Iterable, Iterator
from datetime import datetime
from typing import Any

import boto3

from book import Book, Level
from ingest import SNAPSHOT_SECONDS

class Rebuilder:
    def __init__(self) -> None:
        self.book = Book()
        self.session_id = ""
        self.sequence_number = 0
        self.ready = False

    def feed(self, record: dict[str, Any]) -> Iterator[tuple[int, int, bool]]:
        session_id = record["session"]
        sequence_number = record["sequence_number"]

        same_session = session_id == self.session_id

        if same_session and sequence_number <= self.sequence_number:
            return
        
        if not same_session or sequence_number != self.sequence_number + 1:
            self.ready = False

        self.session_id = session_id
        self.sequence_number = sequence_number

        data = json.loads(record["data"])

        if record["type"] == "snapshot":
            self.book = Book()
            self.book.apply(data["changes"])

            self.ready = self.book.checksum() == data["checksum"]

            if self.ready:
                yield record["received_milliseconds"], 0, True

        elif record["type"] == "delta" and self.ready:
            for index, update in enumerate(data["updates"]):
                self.book.apply(update["changes"])

                if self.book.checksum() != update["checksum"]:
                    self.ready = False
                    return
                
                yield update["time"], index, False

def read(
    stream: str, start_seconds: float, 
    end_seconds: float, client: Any
) -> Iterator[dict[str, Any]]:

    [shard] = client.list_shards(StreamName=stream)["Shards"]

    iterator = client.get_shard_iterator(
        StreamName=stream, ShardId=shard["ShardId"],
        ShardIteratorType="AT_TIMESTAMP", Timestamp=start_seconds
    )["ShardIterator"]

    while iterator:
        response = client.get_records(ShardIterator=iterator, Limit=100)

        for item in response["Records"]:
            if item["ApproximateArrivalTimestamp"].timestamp() > end_seconds:
                return
            
            yield json.loads(item["Data"])

        if response["MillisBehindLatest"] == 0 and time.time() > end_seconds:
            return
        
        iterator = response.get("NextShardIterator")

        time.sleep(1)

def show(milliseconds: float, top: dict[str, list[Level]]) -> None:
    moment = (
        datetime.fromtimestamp(milliseconds / 1000)
            .isoformat(timespec="milliseconds")
    )

    print(f"{moment} Bid {top['bids'][:1]} Ask {top['asks'][:1]}")

def replay(
    records: Iterable[dict[str, Any]], start_seconds: float,
    end_seconds: float, speed: float
) -> None:

    rebuilder = Rebuilder()

    start, end = start_seconds * 1000, end_seconds * 1000
    state = anchor = None

    for record in records:
        for event_time, _, _ in rebuilder.feed(record):

            if event_time <= start:
                state = rebuilder.book.top()
                continue

            if event_time > end:
                break

            if anchor is None:
                if state:
                    show(start, state)
                else:
                    print("No book at the start time, beginning at the next one")

                anchor = time.monotonic()

            due = anchor + (event_time - start) / 1000 / speed

            time.sleep(max(0.0, due - time.monotonic()))

            show(event_time, rebuilder.book.top())

        if not rebuilder.ready:
            state = None

    if anchor is None:
        if state:
            show(start, state)
        else:
            print("No data for that time")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--stream", default="market-data")

    parser.add_argument(
        "--at", required=True, type=datetime.fromisoformat,
        help="Local time, such as 2026-12-27T14:30:00"
    )

    parser.add_argument(
        "--duration", type=float, default=60, help="seconds to replay"
    )

    parser.add_argument("--speed", type=float, default=1.0)

    arguments = parser.parse_args()

    start = arguments.at.timestamp()
    end = start + arguments.duration

    records = read(
        arguments.stream, start - SNAPSHOT_SECONDS - 60,
        end + 5, boto3.client("kinesis")
    )

    replay(records, start, end, arguments.speed)

if __name__ == "__main__":
    main()