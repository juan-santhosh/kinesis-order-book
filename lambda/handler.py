import base64
import json
import os
from typing import Any

import boto3
from botocore.exceptions import ClientError

NEWER = (
    "attribute_not_exists(pk) OR received_milliseconds < :received "
    "OR (received_milliseconds = :received AND sequence_number < :sequence)"
)

def save(record: dict[str, Any], table: Any) -> None:
    book = json.loads(record["data"])

    try:
        table.put_item(
            Item={
                "pk": record["product"],
                "received_milliseconds": record["received_milliseconds"],
                "sequence_number": record["sequence_number"],
                "bids": book["bids"], "asks": book["asks"]
            },
            ConditionExpression=NEWER,
            ExpressionAttributeValues={
                ":received": record["received_milliseconds"],
                ":sequence": record["sequence_number"]
            }
        )

    except ClientError as error:
        error_code = error.response["Error"]["Code"]

        if error_code != "ConditionalCheckFailedException":
            raise

def process(event: dict[str, Any], table: Any) -> dict[str, Any]:
    for item in event["Records"]:
        try:
            record = json.loads(base64.b64decode(item["kinesis"]["data"]))

            if record["kind"] == "top":
                save(record, table)

        except Exception as error:
            print(f"failed: {error}")

            return {
                "batchItemFailures": [{
                    "itemIdentifier": item["kinesis"]["sequenceNumber"]
                }]
            }
        
    return {"batchItemFailures": []}

def lambda_handler(event: dict[str, Any], context: object) -> dict[str, Any]:
    return process(
        event, 
        boto3.resource("dynamodb").Table(os.environ["TABLE"]) # type: ignore
    ) 