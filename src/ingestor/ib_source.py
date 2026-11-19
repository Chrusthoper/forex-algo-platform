"""Ingesta de precios desde TWS / IB Gateway (cuenta paper)."""

from __future__ import annotations

import logging
import math
import threading

from src.common.contracts import Tick
from src.common.timeutil import now_ms
from src.ingestor.broker_guard import assert_paper

logger = logging.getLogger(__name__)


class IBMarketDataSource:
    def __init__(
        self,
        symbols: list[str],
        host: str,
        port: int,
        client_id: int,
        market_data_type: int = 3,
        throttle_ms: int = 200,
        account_mode: str = "paper",
    ) -> None:
        assert_paper(port, account_mode)
        self.symbols = symbols
        self.host = host
        self.port = port
        self.client_id = client_id
        self.market_data_type = market_data_type
        self.throttle_ms = throttle_ms
        self._ib = None
        self._last_pub: dict[str, int] = {}
        self._publish = None

    def _connect(self) -> None:
        try:
            from ib_async import IB, Forex
        except ImportError:  # pragma: no cover
            from ib_insync import IB, Forex  # type: ignore

        self._ib = IB()
        self._ib.errorEvent += self._on_error
        self._ib.connect(self.host, self.port, clientId=self.client_id, timeout=20)
        self._ib.reqMarketDataType(self.market_data_type)
        accounts = list(self._ib.managedAccounts())
        logger.info(
            "IB conectado host=%s port=%s cuentas=%s market_data_type=%s",
            self.host,
            self.port,
            accounts,
            self.market_data_type,
        )
        for symbol in self.symbols:
            contract = Forex(symbol)
            qualified = self._ib.qualifyContracts(contract)
            if not qualified:
                logger.error("no se pudo calificar el contrato %s", symbol)
                continue
            ticker = self._ib.reqMktData(qualified[0], "", False, False)
            ticker.updateEvent += self._make_handler(symbol)
            logger.info("suscripcion IB activa: %s", symbol)

    def _make_handler(self, symbol: str):
        def handler(ticker) -> None:
            self._on_ticker(symbol, ticker)

        return handler

    def _on_ticker(self, symbol: str, ticker) -> None:
        bid = float(ticker.bid) if ticker.bid is not None else float("nan")
        ask = float(ticker.ask) if ticker.ask is not None else float("nan")
        if not (math.isfinite(bid) and math.isfinite(ask)) or bid <= 0 or ask <= 0:
            return
        if ask < bid:
            return
        now = now_ms()
        if now - self._last_pub.get(symbol, 0) < self.throttle_ms:
            return
        self._last_pub[symbol] = now
        if self._publish is not None:
            self._publish(Tick(symbol=symbol, bid=bid, ask=ask, timestamp=now))

    def run(self, publish, stop: threading.Event) -> None:
        self._publish = publish
        backoff = 5.0
        while not stop.is_set():
            try:
                if self._ib is None or not self._ib.isConnected():
                    self._connect()
                    backoff = 5.0
                self._ib.sleep(0.5)
            except Exception as exc:
                logger.error("fallo de conexion IB: %s (reintento en %.0fs)", exc, backoff)
                try:
                    if self._ib is not None:
                        self._ib.disconnect()
                except Exception:
                    pass
                self._ib = None
                stop.wait(backoff)
                backoff = min(backoff * 2, 60.0)
        if self._ib is not None and self._ib.isConnected():
            self._ib.disconnect()

    def _on_error(self, req_id: int, error_code: int, error_string: str, *args) -> None:
        if error_code not in (2104, 2106, 2158):
            logger.warning("IB error %s: %s", error_code, error_string)
