from dataclasses import asdict, dataclass
import json

@dataclass(frozen=True)
class MarketTick:
    instrument_id: str
    event_type: str
    sequence_number: int
    exchange_timestamp: int
    received_timestamp: int
    best_bid_price: float
    best_bid_quantity: float
    best_ask_price: float
    best_ask_quantity: float
    snapshot_s3_key: str = ""

    def to_kinesis_record(self) -> dict:
        serialised_data = json.dumps(asdict(self), separators=(",", ":")) + "\n"

        return {
            "PartitionKey": self.instrument_id,
            "Data": serialised_data.encode("utf-8"),
        }