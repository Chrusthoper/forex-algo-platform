"""Generador sintetico de ticks (modo demo sin credenciales de IB)."""

from __future__ import annotations

import math
import random
import threading
import time
from dataclasses import dataclass

from src.common.contracts import Tick, pip_size
from src.common.timeutil import now_ms

BASE_PRICES = {"EURUSD": 1.0850, "GBPUSD": 1.2700}
VOLATILITY = {"EURUSD": 0.000030, "GBPUSD": 0.000040}


@dataclass
class _SimState:
    price: float
    anchor: float
    ticks: int = 0


class SimulatedSource:
    """Random walk con reversion a la media y cambios de regimen suaves."""

    def __init__(
        self,
        symbols: list[str],
        rate_hz: float = 2.0,
        seed: int | None = 42,
    ) -> None:
        self.symbols = symbols
        self.rate_hz = max(0.1, rate_hz)
        self.random = random.Random(seed)
        self.state = {
            symbol: _SimState(
                price=BASE_PRICES.get(symbol, 1.0),
                anchor=BASE_PRICES.get(symbol, 1.0),
            )
            for symbol in symbols
        }

    def next_tick(self, symbol: str) -> Tick:
        state = self.state[symbol]
        dt = 1.0 / self.rate_hz
        sigma = VOLATILITY.get(symbol, 0.00003)
        state.price += (
            0.05 * (state.anchor - state.price) * dt
            + sigma * math.sqrt(dt) * self.random.gauss(0.0, 1.0)
        )
        state.anchor += 0.00002 * math.sqrt(dt) * self.random.gauss(0.0, 1.0)
        state.ticks += 1
        if state.ticks % 400 == 0:
            state.anchor += self.random.gauss(0.0, 15 * pip_size(symbol))

        spread = (0.7 + self.random.random() * 0.5) * pip_size(symbol)
        bid = round(state.price - spread / 2.0, 5)
        ask = round(state.price + spread / 2.0, 5)
        if ask <= bid:
            ask = round(bid + pip_size(symbol) * 0.1, 5)
        return Tick(symbol=symbol, bid=bid, ask=ask, timestamp=now_ms())

    def run(self, publish, stop: threading.Event) -> None:
        interval = 1.0 / self.rate_hz
        while not stop.is_set():
            started = time.monotonic()
            for symbol in self.symbols:
                publish(self.next_tick(symbol))
            elapsed = time.monotonic() - started
            stop.wait(max(0.0, interval - elapsed))
