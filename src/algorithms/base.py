"""Interfaz base de los algoritmos.

Un algoritmo recibe eventos (velas o ticks) y devuelve cero o mas senales.
Debe ser determinista y sin estado global para que el mismo codigo funcione en
vivo (runner) y en backtesting.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from src.common.contracts import Candle, Signal, Tick, normalize_symbol, pip_size


class Algorithm(ABC):
    name = "base"
    source = "velas"  # "velas" | "ticks"

    def __init__(self, algo_id: str, symbols: list[str], params: dict | None = None) -> None:
        if not str(algo_id).strip():
            raise ValueError("algo_id es obligatorio")
        self.id = str(algo_id).strip()
        self.symbols = [normalize_symbol(symbol) for symbol in symbols]
        if not self.symbols:
            raise ValueError(f"{self.id}: se requiere al menos un symbol")
        self.params = dict(params or {})

    @abstractmethod
    def on_candle(self, candle: Candle) -> list[Signal]:
        """Procesa una vela cerrada y devuelve senales."""

    def on_tick(self, tick: Tick) -> list[Signal]:
        """Procesa un tick. Los algoritmos de velas no lo usan."""
        return []

    def reset(self) -> None:  # noqa: B027 - reset opcional, no obligatorio
        """Reinicia el estado interno (util en tests)."""

    def _signal(self, symbol: str, side: str, price: float, timestamp: int) -> Signal:
        return Signal(
            id_algoritmo=self.id,
            symbol=symbol,
            signal=side,
            precio_referencia=round(float(price), 6),
            timestamp=timestamp,
        )

    def _p(self, name: str, default: float) -> float:
        value = self.params.get(name, default)
        return float(value)

    def _pi(self, name: str, default: int) -> int:
        return int(self.params.get(name, default))

    @staticmethod
    def _pip(symbol: str) -> float:
        return pip_size(symbol)

    def describe(self) -> str:
        return f"{self.id} ({self.name}, source={self.source}, symbols={','.join(self.symbols)})"
