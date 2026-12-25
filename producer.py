import time

import boto3

from tick import MarketTick

class KinesisProducer:
    def __init__(
        self, stream_name: str, aws_region: str, local_run: bool = False
    ):
        self.stream_name = stream_name
        self.local_run = local_run

        if self.local_run:
            self.kinesis_client = None
        else:
            self.kinesis_client = boto3.client("kinesis", region_name=aws_region)

    def flush(self, market_ticks: list[MarketTick], max_retries: int = 3) -> int:
        if not market_ticks:
            return 0

        if self.kinesis_client is None:
            return len(market_ticks)

        pending_records = [tick.to_kinesis_record() for tick in market_ticks]
        sent_count = 0

        for retry in range(max_retries + 1):
            response = self.kinesis_client.put_records(
                StreamName=self.stream_name, Records=pending_records
            )

            failed_record_count = response.get("FailedRecordCount", 0)
            sent_count += len(pending_records) - failed_record_count

            if failed_record_count == 0:
                break

            pending_records = [
                record for record, result 
                in zip(pending_records, response["Records"])
                if "ErrorCode" in result
            ]

            cooldown_time = 0.05 * (2 ** retry)
            time.sleep(cooldown_time)

        return sent_count