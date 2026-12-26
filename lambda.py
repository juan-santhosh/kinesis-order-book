import base64
import json
import os

import boto3
from botocore.exceptions import ClientError

TABLE_NAME = os.environ.get("HOT_STATE_TABLE_NAME", "market_book_hot_state")
dynamodb_client = boto3.client("dynamodb")

def decode_kinesis_record(record: dict) -> dict:
    payload = base64.b64decode(record["kinesis"]["data"])
    json_line = payload.decode("utf-8").strip()

    return json.loads(json_line)


def write_hot_order_book_state(tick: dict) -> None:
    instrument_identifier = tick["instrument_id"]
    partition_key_value = f"INSTRUMENT#{instrument_identifier}"
    incoming_sequence_number = int(tick["sequence_number"])

    
