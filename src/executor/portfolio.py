"""Portafolio y PnL realizado/no realizado (una posicion neta por simbolo)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from src.common.contracts import normalize_symbol


@dataclass
class Position:
    units: float = 0.0
    avg_price: float = 0.0


@dataclass
class Portfolio:
    positions: dict[str, Position] = field(default_factory=dict)
    realized_by_day: dict[str, float] = field(default_factory=dict)
    commission_by_day: dict[str, float] = field(default_factory=dict)
    realized_total: float = 0.0
    commission_total: float = 0.0

    def position(self, symbol: str) -> float:
        return self.positions.get(normalize_symbol(symbol), Position()).units

    def apply_fill(
        self,
        symbol: str,
        signed_units: float,
        price: float,
        commission: float = 0.0,
        day: str | None = None,
    ) -> float:
        """Aplica un fill y devuelve el PnL realizado neto de comisiones."""
        symbol = normalize_symbol(symbol)
        if signed_units == 0:
            return 0.0
        pos = self.positions.setdefault(symbol, Position())
        old = pos.units
        realized = 0.0

        if old == 0 or (old > 0) == (signed_units > 0):
            new_units = old + signed_units
            pos.avg_price = (
                pos.avg_price * abs(old) + price * abs(signed_units)
            ) / abs(new_units)
            pos.units = new_units
        else:
            closing = min(abs(signed_units), abs(old))
            direction = 1.0 if old > 0 else -1.0
            realized = (price - pos.avg_price) * closing * direction
            new_units = old + signed_units
            if abs(signed_units) > abs(old):
                pos.avg_price = price
                pos.units = new_units
            elif abs(new_units) < 1e-9:
                pos.avg_price = 0.0
                pos.units = 0.0
            else:
                pos.units = new_units

        net = realized - commission
        self.realized_total += net
        self.commission_total += commission
        if day:
            self.realized_by_day[day] = self.realized_by_day.get(day, 0.0) + net
            self.commission_by_day[day] = self.commission_by_day.get(day, 0.0) + commission
        return net

    def unrealized(self, mids: Mapping[str, float]) -> float:
        total = 0.0
        for symbol, pos in self.positions.items():
            mid = mids.get(symbol)
            if mid is None or pos.units == 0:
                continue
            total += (mid - pos.avg_price) * pos.units
        return total

    def daily_pnl(self, day: str, mids: Mapping[str, float]) -> float:
        return self.realized_by_day.get(day, 0.0) + self.unrealized(mids)

    def snapshot(self) -> dict[str, dict[str, float]]:
        return {
            symbol: {"units": pos.units, "avg_price": pos.avg_price}
            for symbol, pos in self.positions.items()
        }
