"""Cache de mercado para el ejecutor: consume `ticks` en un hilo aparte."""

from __future__ import annotations

import logging
import threading
import uuid
from dataclasses import dataclass

from src.common.config import env
from src.common.contracts import Tick, pip_size
from src.common.kafka_io import JsonConsumer
from src.common.timeutil import now_ms

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MarketSnapshot:
    symbol: str
    bid: float
    ask: float
    ts: int

    @property
    def mid(self) -> float:
        return (self.bid + self.ask) / 2.0

    @property
    def spread_pips(self) -> float:
        return (self.ask - self.bid) / pip_size(self.symbol)

    def age_ms(self, now: int | None = None) -> int:
        return (now or now_ms()) - self.ts


class MarketDataCache:
    def __init__(self, bootstrap: str, symbols: list[str]) -> None:
        self.symbols = set(symbols)
        self._lock = threading.Lock()
        self._data: dict[str, MarketSnapshot] = {}
        self._stop = threading.Event()
        # Grupo unico: cada instancia del ejecutor necesita ver TODOS los ticks.
        group = f"executor-md-{uuid.uuid4().hex[:8]}"
        self._consumer = JsonConsumer(
            bootstrap,
            group,
            ["ticks"],
            auto_offset_reset=env("MD_OFFSET_RESET", "latest"),
        )
        self._thread = threading.Thread(target=self._run, name="market-cache", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                message = self._consumer.poll(0.5)
            except Exception:
                logger.exception("error leyendo ticks para cache de mercado")
                continue
            if message is None:
                continue
            try:
                tick = Tick.from_dict(message.value)
            except ValueError as exc:
                logger.warning("tick invalido en cache: %s", exc)
                continue
            if tick.symbol not in self.symbols:
                continue
            with self._lock:
                self._data[tick.symbol] = MarketSnapshot(
                    tick.symbol, tick.bid, tick.ask, tick.timestamp
                )

    def snapshot(self, symbol: str) -> MarketSnapshot | None:
        with self._lock:
            return self._data.get(symbol)

    def mids(self) -> dict[str, float]:
        with self._lock:
            return {symbol: snap.mid for symbol, snap in self._data.items()}

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=3)
        self._consumer.close()
