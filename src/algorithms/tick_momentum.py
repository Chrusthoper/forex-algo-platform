"""Momentum de corto plazo sobre ticks (algoritmo que consume `ticks`).

El contrato de tick no incluye tamanos, por lo que no se puede calcular un
order-flow imbalance real. Se usa el desplazamiento del mid en una ventana
movil, con filtros de spread y cooldown.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from src.algorithms.base import Algorithm
from src.algorithms.registry import register
from src.common.contracts import Signal, Tick


@dataclass
class _MomentumState:
    points: deque = field(default_factory=deque)
    last_signal_ts: int = -10**18


@register
class TickMomentum(Algorithm):
    name = "tick_momentum"
    source = "ticks"

    def __init__(self, algo_id: str, symbols: list[str], params: dict | None = None) -> None:
        super().__init__(algo_id, symbols, params)
        self.window_ticks = self._pi("window_ticks", 100)
        self.window_seconds = self._p("window_seconds", 60.0)
        self.min_ticks = self._pi("min_ticks", 20)
        self.threshold_pips = self._p("threshold_pips", 1.0)
        self.cooldown_seconds = self._p("cooldown_seconds", 60.0)
        self.max_spread_pips = self._p("max_spread_pips", 2.5)
        if self.window_ticks < 2:
            raise ValueError(f"{self.id}: window_ticks debe ser >= 2")
        self._state: dict[str, _MomentumState] = {}

    def reset(self) -> None:
        self._state.clear()

    def _get_state(self, symbol: str) -> _MomentumState:
        state = self._state.get(symbol)
        if state is None:
            state = _MomentumState(points=deque(maxlen=self.window_ticks))
            self._state[symbol] = state
        return state

    def on_candle(self, candle) -> list[Signal]:
        return []

    def on_tick(self, tick: Tick) -> list[Signal]:
        if tick.symbol not in self.symbols:
            return []
        state = self._get_state(tick.symbol)
        state.points.append((tick.timestamp, tick.mid))

        cutoff = tick.timestamp - int(self.window_seconds * 1000)
        while state.points and state.points[0][0] < cutoff:
            state.points.popleft()

        if len(state.points) < self.min_ticks:
            return []
        if tick.spread_pips > self.max_spread_pips:
            return []
        if tick.timestamp - state.last_signal_ts < int(self.cooldown_seconds * 1000):
            return []

        first_ts, first_price = state.points[0]
        if tick.timestamp <= first_ts:
            return []
        move_pips = (tick.mid - first_price) / self._pip(tick.symbol)
        side = None
        if move_pips >= self.threshold_pips - 1e-9:
            side = "BUY"
        elif move_pips <= -self.threshold_pips + 1e-9:
            side = "SELL"
        if side is None:
            return []

        state.last_signal_ts = tick.timestamp
        return [self._signal(tick.symbol, side, tick.mid, tick.timestamp)]
