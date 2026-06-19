"""Position tracking with LONG/SHORT side support."""
import json
import logging
import os
import time

log = logging.getLogger("positions")


class PositionStore:
    def __init__(self, path: str):
        self.path = path
        self.positions: dict[str, dict] = {}
        self._load()

    def _load(self):
        if not os.path.exists(self.path):
            return
        try:
            with open(self.path, "r") as f:
                self.positions = json.load(f)
            log.info(f"Loaded {len(self.positions)} positions from {self.path}")
        except Exception as e:
            log.error(f"Failed to load positions: {e}")
            self.positions = {}

    def _save(self):
        try:
            with open(self.path, "w") as f:
                json.dump(self.positions, f, indent=2)
        except Exception as e:
            log.error(f"Failed to save positions: {e}")

    def _key(self, symbol: str, side: str) -> str:
        return f"{symbol.upper()}#{side.upper()}"

    @staticmethod
    def _normalize_symbol(symbol: str) -> str:
        s = symbol.upper()
        if not s.endswith("USDT"):
            s += "USDT"
        return s

    def add(self, symbol: str, side: str, entry_price: float) -> bool:
        symbol = self._normalize_symbol(symbol)
        side = side.upper()
        if side not in ("LONG", "SHORT"):
            return False
        key = self._key(symbol, side)
        if key in self.positions:
            return False
        self.positions[key] = {
            "symbol": symbol,
            "side": side,
            "entry_price": entry_price,
            "opened_at": time.time(),
            "warned_timeout": False,
        }
        self._save()
        return True

    def remove(self, symbol: str, side: str = None) -> int:
        symbol = self._normalize_symbol(symbol)
        removed = 0
        if side:
            key = self._key(symbol, side.upper())
            if key in self.positions:
                del self.positions[key]
                removed = 1
        else:
            for k in list(self.positions.keys()):
                if self.positions[k]["symbol"] == symbol:
                    del self.positions[k]
                    removed += 1
        if removed:
            self._save()
        return removed

    def list_all(self) -> dict[str, dict]:
        return dict(self.positions)

    def mark_warned(self, key: str):
        if key in self.positions:
            self.positions[key]["warned_timeout"] = True
            self._save()
