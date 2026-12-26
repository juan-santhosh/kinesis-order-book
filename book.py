import zlib
from decimal import Decimal

DEPTH = 1000

Level = tuple[str, str]
Change = tuple[str, str, str]

class Book:
    def __init__(self, depth: int = DEPTH) -> None:
        self.depth = depth
        self.bids: dict[Decimal, Level] = {}
        self.asks: dict[Decimal, Level] = {}

    def apply(self, changes: list[Change]) -> None:
        for side, price, quantity in changes:
            levels = self.bids if side == "buy" else self.asks
            price_key = Decimal(price)

            if Decimal(quantity) == 0:
                levels.pop(price_key, None)
            else:
                levels[price_key] = (price, quantity)

        self._truncate(self.bids, descending=True)
        self._truncate(self.asks, descending=False)

    def _truncate(
        self, levels: dict[Decimal, Level], descending: bool
    ) -> None:
        
        if len(levels) > self.depth:
            for price_key in sorted(levels, reverse=descending)[self.depth:]:
                del levels[price_key]

    def top(self, level_count: int = 10) -> dict[str, list[Level]]:
        bid_prices = sorted(self.bids, reverse=True)[:level_count]
        ask_prices = sorted(self.asks)[:level_count]

        return {
            "bids": [self.bids[price] for price in bid_prices],
            "asks": [self.asks[price] for price in ask_prices],
        }

    def checksum(self) -> int:
        top_levels = self.top(10)

        checksum_text = "".join(
            value.replace(".", "").lstrip("0")
            for level in top_levels["asks"] + top_levels["bids"]
            for value in level
        )

        return zlib.crc32(checksum_text.encode())

    def as_changes(self) -> list[Change]:
        bid_changes = [("buy", *level) for level in self.bids.values()]
        ask_changes = [("sell", *level) for level in self.asks.values()]

        return bid_changes + ask_changes