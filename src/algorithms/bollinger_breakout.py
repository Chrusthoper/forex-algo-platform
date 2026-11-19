"""Ruptura de Bandas de Bollinger.

BUY cuando el cierre supera la banda superior previa.
SELL cuando el cierre pierde la banda inferior previa.
"""

from __future__ import annotations

import statistics
from collections import defaultdict, deque

from src.algorithms.base import Algorithm
from src.algorithms.registry import register
from src.common.contracts import Candle, Signal


class _BandState:
    __slots__ = ("closes", "prev_close", "prev_upper", "prev_lower", "last_signal_bar")

    def __init__(self, window: int) -> None:
        self.closes: deque[float] = deque(maxlen=window)
        self.prev_close: float | None = None
        self.prev_upper: float | None = None
        self.prev_lower: float | None = None
        self.last_signal_bar = -10**9


@register
class BollingerBreakout(Algorithm):
    name = "bollinger_breakout"
    source = "velas"

    def __init__(self, algo_id: str, symbols: list[str], params: dict | None = None) -> None:
        super().__init__(algo_id, symbols, params)
        self.window = self._pi("window", 20)
        self.num_std = self._p("num_std", 2.0)
        self.cooldown_bars = self._pi("cooldown_bars", 0)
        if self.window < 2:
            raise ValueError(f"{self.id}: window debe ser >= 2")
        if self.num_std <= 0:
            raise ValueError(f"{self.id}: num_std debe ser > 0")
        self._state: dict[str, _BandState] = defaultdict(lambda: _BandState(self.window))

    def reset(self) -> None:
        self._state.clear()

    def on_candle(self, candle: Candle) -> list[Signal]:
        if candle.symbol not in self.symbols:
            return []
        state = self._state[candle.symbol]
        state.closes.append(candle.close)
        if len(state.closes) < self.window:
            state.prev_close = candle.close
            return []

        values = list(state.closes)
        mean = sum(values) / len(values)
        std = statistics.pstdev(values)
        upper = mean + self.num_std * std
        lower = mean - self.num_std * std

        side = None
        if state.prev_upper is not None and state.prev_close is not None:
            if state.prev_close <= state.prev_upper and candle.close > state.prev_upper:
                side = "BUY"
            elif state.prev_close >= state.prev_lower and candle.close < state.prev_lower:
                side = "SELL"

        state.prev_close = candle.close
        state.prev_upper = upper
        state.prev_lower = lower
        if side is None:
            return []

        bar = candle.inicio // 60_000
        if bar - state.last_signal_bar < self.cooldown_bars:
            return []
        state.last_signal_bar = bar
        return [self._signal(candle.symbol, side, candle.close, candle.fin)]
