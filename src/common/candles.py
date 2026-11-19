"""Agregacion de ticks en velas de 1 minuto.

Se usa en backtesting y tests. En produccion la hace Spark Structured Streaming
(src/spark/candles_job.py) con la misma definicion: precio = mid (bid+ask)/2.
"""

from __future__ import annotations

from collections.abc import Iterable

from src.common.contracts import Candle, Tick, normalize_symbol
from src.common.timeutil import floor_minute


class CandleBuilder:
    def __init__(self, symbol: str | None = None) -> None:
        self.symbol = normalize_symbol(symbol) if symbol else None
        self._symbol = self.symbol
        self._start: int | None = None
        self._open = 0.0
        self._high = 0.0
        self._low = 0.0
        self._close = 0.0
        self._count = 0

    def add(self, tick: Tick) -> Candle | None:
        if self.symbol is not None and tick.symbol != self.symbol:
            raise ValueError(f"tick de {tick.symbol} en builder de {self.symbol}")
        if self._symbol is None:
            self._symbol = tick.symbol
        bucket = floor_minute(tick.timestamp)
        price = tick.mid

        if self._start is None:
            self._start = bucket
            self._open = self._high = self._low = self._close = price
            self._count = 1
            return None

        if bucket < self._start:
            # Tick tardio: se descarta para no reescribir una vela ya emitida.
            return None

        if bucket > self._start:
            candle = self._build()
            self._start = bucket
            self._open = self._high = self._low = self._close = price
            self._count = 1
            return candle

        self._high = max(self._high, price)
        self._low = min(self._low, price)
        self._close = price
        self._count += 1
        return None

    def flush(self) -> Candle | None:
        if self._start is None:
            return None
        candle = self._build()
        self._start = None
        self._count = 0
        return candle

    def _build(self) -> Candle:
        assert self._start is not None
        return Candle(
            symbol=self._symbol or "",
            inicio=self._start,
            open=self._open,
            high=self._high,
            low=self._low,
            close=self._close,
            num_ticks=self._count,
        )


def aggregate_candles(ticks: Iterable[Tick], symbol: str | None = None) -> list[Candle]:
    builder = CandleBuilder(symbol)
    candles: list[Candle] = []
    for tick in ticks:
        candle = builder.add(tick)
        if candle is not None:
            candles.append(candle)
    last = builder.flush()
    if last is not None:
        candles.append(last)
    return candles
