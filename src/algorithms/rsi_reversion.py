"""Reversion a la media con RSI de Wilder.

BUY cuando el RSI sale de sobreventa (cruza al alza el umbral inferior).
SELL cuando sale de sobrecompra (cruza a la baja el umbral superior).
"""

from __future__ import annotations

from dataclasses import dataclass

from src.algorithms.base import Algorithm
from src.algorithms.registry import register
from src.common.contracts import Candle, Signal


@dataclass
class _RsiState:
    prev_close: float | None = None
    gain_sum: float = 0.0
    loss_sum: float = 0.0
    count: int = 0
    avg_gain: float = 0.0
    avg_loss: float = 0.0
    prev_rsi: float | None = None
    last_signal_bar: int = -10**9


@register
class RsiReversion(Algorithm):
    name = "rsi_reversion"
    source = "velas"

    def __init__(self, algo_id: str, symbols: list[str], params: dict | None = None) -> None:
        super().__init__(algo_id, symbols, params)
        self.period = self._pi("period", 14)
        self.oversold = self._p("oversold", 30.0)
        self.overbought = self._p("overbought", 70.0)
        self.cooldown_bars = self._pi("cooldown_bars", 0)
        if self.period <= 0:
            raise ValueError(f"{self.id}: period debe ser > 0")
        if not 0 < self.oversold < self.overbought < 100:
            raise ValueError(f"{self.id}: se requiere 0 < oversold < overbought < 100")
        self._state: dict[str, _RsiState] = {}

    def reset(self) -> None:
        self._state.clear()

    def on_candle(self, candle: Candle) -> list[Signal]:
        if candle.symbol not in self.symbols:
            return []
        state = self._state.setdefault(candle.symbol, _RsiState())
        close = candle.close

        if state.prev_close is None:
            state.prev_close = close
            return []
        change = close - state.prev_close
        state.prev_close = close
        gain = max(change, 0.0)
        loss = max(-change, 0.0)

        if state.count < self.period:
            state.gain_sum += gain
            state.loss_sum += loss
            state.count += 1
            if state.count < self.period:
                return []
            state.avg_gain = state.gain_sum / self.period
            state.avg_loss = state.loss_sum / self.period
        else:
            state.avg_gain = (state.avg_gain * (self.period - 1) + gain) / self.period
            state.avg_loss = (state.avg_loss * (self.period - 1) + loss) / self.period

        if state.avg_loss == 0:
            rsi = 100.0
        else:
            rs = state.avg_gain / state.avg_loss
            rsi = 100.0 - 100.0 / (1.0 + rs)

        previous_rsi = state.prev_rsi
        state.prev_rsi = rsi
        if previous_rsi is None:
            return []

        bar = candle.inicio // 60_000
        if bar - state.last_signal_bar < self.cooldown_bars:
            return []

        side = None
        if previous_rsi <= self.oversold < rsi:
            side = "BUY"
        elif previous_rsi >= self.overbought > rsi:
            side = "SELL"
        if side is None:
            return []

        state.last_signal_bar = bar
        return [self._signal(candle.symbol, side, close, candle.fin)]
