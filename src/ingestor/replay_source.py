"""Reproduccion de un CSV historico de ticks contra Kafka."""

from __future__ import annotations

import logging
import threading

import pandas as pd

from src.common.contracts import Tick

logger = logging.getLogger(__name__)


class ReplaySource:
    def __init__(
        self,
        path: str,
        symbols: list[str] | None = None,
        speed: float = 60.0,
        loop: bool = False,
    ) -> None:
        self.path = path
        self.symbols = set(symbols or [])
        self.speed = speed
        self.loop = loop

    def _load(self) -> list[Tick]:
        frame = pd.read_csv(self.path)
        required = {"symbol", "bid", "ask", "timestamp"}
        missing = required - set(frame.columns)
        if missing:
            raise ValueError(f"{self.path}: faltan columnas {sorted(missing)}")
        if self.symbols:
            frame = frame[frame["symbol"].str.upper().isin(self.symbols)]
        frame = frame.sort_values("timestamp")
        ticks: list[Tick] = []
        for row in frame.itertuples(index=False):
            ticks.append(
                Tick(
                    symbol=row.symbol,
                    bid=float(row.bid),
                    ask=float(row.ask),
                    timestamp=int(row.timestamp),
                )
            )
        logger.info("replay: %s ticks cargados de %s", len(ticks), self.path)
        return ticks

    def run(self, publish, stop: threading.Event) -> None:
        while not stop.is_set():
            ticks = self._load()
            previous = None
            for tick in ticks:
                if stop.is_set():
                    return
                if previous is not None and self.speed > 0:
                    delta = max(0, tick.timestamp - previous) / 1000.0 / self.speed
                    if delta > 0:
                        stop.wait(min(delta, 5.0))
                publish(tick)
                previous = tick.timestamp
            if not self.loop:
                return
            logger.info("replay completado; reiniciando por --loop")
            stop.wait(1.0)
