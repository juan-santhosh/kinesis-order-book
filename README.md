# Realtime Order Book Capture and Replay

Streams Kraken BTC/USD Level 2 order book into AWS using Kinesis Data Streams.
Keeps the latest book data available for fast lookup in DynamoDB, and archives every record to S3.
Supports data stream replay from any retained timestamp.

## Features

- Periodic snapshots and batched updates, so replay can start mid-stream.
- CRC32 checksum validation against Kraken.
- Automatic WebSocket reconnection and ordered publishing.
- Provisioned via infrastructure as code in CloudFormation, with teardown of streaming resources while keeping stored data.

## Usage

```bash
python src/ingest.py --stream market-data                                # Capture to "market-data" stream
python src/monitor.py                                                    # View live program status
python src/replay.py --at 2026-12-28T17:30:00 --duration 30 --speed 5    # Replay 30 seconds of data from given time at 5x speed
```

`--at` is local time. Replay covers the last 24 hours, while the ingester was running.

## Provision and Teardown

```bash
bash cloudformation/deploy.sh
bash cloudformation/teardown.sh
```

Removes the Kinesis and Firehose streams, keeping the DynamoDB table and S3 bucket. Retained stream records are lost.

## Planned

- Run the ingester on ECS Fargate
- Strategy backtesting on replayed data
