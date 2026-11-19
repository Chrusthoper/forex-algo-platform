"""Cruce de medias moviles simples (SMA).

BUY cuando la SMA rapida cruza al alza la lenta; SELL en el cruce bajista.
Filtro opcional `min_gap_pips` para ignorar cruces de muy poca amplitud.
"""

from __future__ import annotations

from collections import defaultdict, deque

from src.algorithms.base import Algorithm
from src.algorithms.registry import register
from src.common.contracts import Candle, Signal


@register
class SmaCrossover(Algorithm):
    name = "sma_crossover"
    source = "velas"

    def __init__(self, algo_id: str, symbols: list[str], params: dict | None = None) -> None:
        super().__init__(algo_id, symbols, params)
        self.fast = self._pi("fast", 10)
        self.slow = self._pi("slow", 30)
        self.min_gap_pips = self._p("min_gap_pips", 0.0)
        self.cooldown_bars = self._pi("cooldown_bars", 0)
        if self.fast <= 0 or self.slow <= 0 or self.fast >= self.slow:
            raise ValueError(f"{self.id}: se requiere 0 < fast < slow")
        self._closes: dict[str, deque[float]] = defaultdict(lambda: deque(maxlen=self.slow))
        self._prev_diff: dict[str, float] = {}
        self._last_signal_bar: dict[str, int] = {}

    def reset(self) -> None:
        self._closes.clear()
        self._prev_diff.clear()
        self._last_signal_bar.clear()

    def on_candle(self, candle: Candle) -> list[Signal]:
        if candle.symbol not in self.symbols:
            return []
        closes = self._closes[candle.symbol]
        closes.append(candle.close)
        if len(closes) < self.slow:
            return []

        values = list(closes)
        fast = sum(values[-self.fast :]) / self.fast
        slow = sum(values) / len(values)
        diff = fast - slow
        prev = self._prev_diff.get(candle.symbol)
        self._prev_diff[candle.symbol] = diff
        if prev is None:
            return []

        bar = candle.inicio // 60_000
        last_bar = self._last_signal_bar.get(candle.symbol, -10**9)
        if bar - last_bar < self.cooldown_bars:
            return []

        gap = self.min_gap_pips * self._pip(candle.symbol)
        side = None
        if prev <= 0.0 < diff and diff >= gap:
            side = "BUY"
        elif prev >= 0.0 > diff and -diff >= gap:
            side = "SELL"
        if side is None:
            return []

        self._last_signal_bar[candle.symbol] = bar
        return [self._signal(candle.symbol, side, candle.close, candle.fin)]
