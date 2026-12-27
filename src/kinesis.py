import asyncio
import json
import time
from collections.abc import Iterator
from typing import Any

BATCH_SIZE = 50
DELAY_SECONDS = 0.5

async def publish(
    queue: asyncio.Queue[dict[str, Any]], stream: str, client: Any
) -> None:

    while True:
        records = [await queue.get()]

        while not queue.empty() and len(records) < BATCH_SIZE:
            records.append(queue.get_nowait())

        entries = [
            {
                "Data": json.dumps(record).encode(), 
                "PartitionKey": record["product"]
            }
            for record in records
        ]

        while entries:
            response = await asyncio.to_thread(
                client.put_records, StreamName=stream, Records=entries
            )

            entries = [
                entry for entry, result in zip(entries, response["Records"])
                if "ErrorCode" in result
            ]

            if entries:
                print(f"Retrying {len(entries)} records")
                await asyncio.sleep(DELAY_SECONDS)

def read(
    stream: str, start_seconds: float, client: Any
) -> Iterator[dict[str, Any]]:

    [shard] = client.list_shards(StreamName=stream)["Shards"]

    iterator = client.get_shard_iterator(
        StreamName=stream, ShardId=shard["ShardId"],
        ShardIteratorType="AT_TIMESTAMP", Timestamp=start_seconds
    )["ShardIterator"]

    while iterator:
        response = client.get_records(ShardIterator=iterator, Limit=500)

        for record in response["Records"]:
            yield json.loads(record["Data"])
            
        iterator = response.get("NextShardIterator")
        time.sleep(0.25)