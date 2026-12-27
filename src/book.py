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
            decimal_price = Decimal(price)

            if Decimal(quantity) == 0:
                levels.pop(decimal_price, None)
            else:
                levels[decimal_price] = (price, quantity)

        for price_key in sorted(self.bids, reverse=True)[self.depth:]:
            del self.bids[price_key]

        for price_key in sorted(self.asks)[self.depth:]:
            del self.asks[price_key]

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

    def changes(self) -> list[Change]:
        bid_changes = [("buy", *level) for level in self.bids.values()]
        ask_changes = [("sell", *level) for level in self.asks.values()]

        return bid_changes + ask_changes