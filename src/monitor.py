import json
import time
from collections import Counter
from datetime import datetime
from typing import Any

import boto3

STREAM = "market-data"
TABLE = "market-hot"
STACK = "timemachine"

def bucket_name() -> str:
    stack = (
        boto3.client("cloudformation")
            .describe_stacks(StackName=STACK)["Stacks"][0]
    )

    outputs = {
        item["OutputKey"]: item["OutputValue"] for item in stack["Outputs"]
    }

    return str(outputs["ArchiveBucketName"])

def describe_latest(table: Any) -> str:
    item = table.get_item(Key={"pk": "BTC/USD"}).get("Item")

    if not item:
        return "No item yet"
    
    age = time.time() - float(item["received_milliseconds"]) / 1000

    return (
        f"Bid {item['bids'][0][0]} Ask {item['asks'][0][0]} "
        f"(updated {age:.1f}s ago)"
    )

def describe_archive(s3: Any, bucket: str) -> str:
    pages = (
        s3.get_paginator("list_objects_v2")
            .paginate(Bucket=bucket, Prefix="raw/")
    )

    files = [file for page in pages for file in page.get("Contents", [])]

    if not files:
        return "No files yet (Firehose writes about every 5 minutes)"
    
    newest = max(file["LastModified"] for file in files).astimezone()
    size = sum(file["Size"] for file in files) / 1000

    return f"{len(files)} files, {size:.1f} kB, newest at {newest:%H:%M:%S}"

def main() -> None:
    kinesis = boto3.client("kinesis")
    s3 = boto3.client("s3")
    table = boto3.resource("dynamodb").Table(TABLE) # type: ignore
    bucket = bucket_name()

    shard = kinesis.list_shards(StreamName=STREAM)["Shards"][0]["ShardId"]

    iterator = kinesis.get_shard_iterator(
        StreamName=STREAM, ShardId=shard, ShardIteratorType="LATEST"
    )["ShardIterator"]
    
    totals: Counter[str] = Counter()

    while True:
        time.sleep(2)
        response = kinesis.get_records(ShardIterator=iterator)

        iterator = response["NextShardIterator"]
        records = response["Records"]

        totals.update(
            json.loads(record["Data"]).get("kind", "?") for record in records
        )

        size = sum(len(record["Data"]) for record in records) / 1000

        print("\033[2J\033[H", end="")

        print(
            f"Market data capture and replay {datetime.now():%H:%M:%S} "
            "(Ctrl+C to quit)\n"
        )

        print(
            f"Kinesis: {len(records)} new records, {size:.1f} kB in last 2s "
            f"since start: {dict(totals)}"
        )

        print(f"DynamoDB: {describe_latest(table)}")
        print(f"S3: {describe_archive(s3, bucket)}")

if __name__ == "__main__":
    main()