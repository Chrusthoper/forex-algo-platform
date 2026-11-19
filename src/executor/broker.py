"""Brokers de ejecucion: paper interno e Interactive Brokers (cuenta demo)."""

from __future__ import annotations

import logging
import queue
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

from src.common.contracts import normalize_symbol, pip_size
from src.common.timeutil import now_ms
from src.executor.market import MarketSnapshot

logger = logging.getLogger(__name__)

LIVE_PORTS = {4001, 4003, 7496}


class BrokerError(RuntimeError):
    pass


@dataclass(frozen=True)
class OrderRequest:
    symbol: str
    side: str
    units: float
    algo: str
    signal_id: str


@dataclass(frozen=True)
class OrderResult:
    order_id: str
    status: str
    filled_units: float = 0.0
    avg_price: float | None = None
    commission: float = 0.0
    message: str = ""
    fill_ts: int | None = None


@dataclass(frozen=True)
class Fill:
    order_id: str
    symbol: str
    side: str
    units: float
    price: float
    commission: float
    timestamp: int
    exec_id: str
    algo: str = ""
    signal_id: str = ""


class Broker(ABC):
    name = "base"

    @abstractmethod
    def connect(self) -> None: ...

    @abstractmethod
    def close(self) -> None: ...

    def initial_positions(self) -> dict[str, dict[str, float]]:
        return {}

    @abstractmethod
    def place_order(self, request: OrderRequest, market: MarketSnapshot) -> OrderResult: ...

    def drain_fills(self) -> list[Fill]:
        return []

    def open_orders(self) -> int:
        return 0


class PaperBroker(Broker):
    """Simula fills inmediatos contra el bid/ask del flujo de ticks."""

    name = "paper"

    def __init__(
        self,
        slippage_pips: float = 0.2,
        commission_per_million: float = 20.0,
        stale_ms: int = 15_000,
    ) -> None:
        self.slippage_pips = slippage_pips
        self.commission_per_million = commission_per_million
        self.stale_ms = stale_ms

    def connect(self) -> None:
        logger.info("PaperBroker conectado (simulacion interna, sin IB)")

    def close(self) -> None:
        pass

    def place_order(self, request: OrderRequest, market: MarketSnapshot) -> OrderResult:
        if market is None or market.age_ms() > self.stale_ms:
            raise BrokerError("market data no disponible o stale")
        pip = pip_size(request.symbol)
        slip = self.slippage_pips * pip
        if request.side == "BUY":
            price = market.ask + slip
        else:
            price = market.bid - slip
        commission = abs(request.units) * price / 1_000_000.0 * self.commission_per_million
        order_id = f"paper-{uuid.uuid4().hex[:12]}"
        return OrderResult(
            order_id=order_id,
            status="FILLED",
            filled_units=request.units,
            avg_price=price,
            commission=commission,
            message="paper fill",
            fill_ts=now_ms(),
        )


class IBBroker(Broker):
    """Ordenes de mercado contra TWS / IB Gateway en modo paper.

    Guardas: rechaza puertos de produccion y exige IB_ACCOUNT_MODE=paper.
    """

    name = "ib"

    def __init__(
        self,
        host: str,
        port: int,
        client_id: int,
        market_data_type: int = 3,
        account_mode: str = "paper",
    ) -> None:
        if account_mode.lower() != "paper":
            raise BrokerError("IB_ACCOUNT_MODE debe ser 'paper'; no se permite produccion")
        if int(port) in LIVE_PORTS:
            raise BrokerError(f"puerto IB de produccion bloqueado: {port} (usa 4002/7497/4004)")
        self.host = host
        self.port = int(port)
        self.client_id = int(client_id)
        self.market_data_type = int(market_data_type)
        self._ib: Any = None
        self._contracts: dict[str, Any] = {}
        self._fills: queue.Queue[Fill] = queue.Queue()
        self._pending: dict[str, str] = {}

    def connect(self) -> None:
        try:
            from ib_async import IB, Forex
        except ImportError:  # pragma: no cover - fallback para instalaciones antiguas
            from ib_insync import IB, Forex  # type: ignore

        self._ib = IB()
        self._ib.errorEvent += self._on_error
        self._ib.disconnectedEvent += self._on_disconnected
        self._ib.execDetailsEvent += self._on_exec_details
        self._ib.connect(self.host, self.port, clientId=self.client_id, timeout=20)
        self._ib.reqMarketDataType(self.market_data_type)
        accounts = list(self._ib.managedAccounts())
        logger.info("IB conectado host=%s port=%s cuentas=%s", self.host, self.port, accounts)
        if accounts and not any(a.upper().startswith(("DU", "DF")) for a in accounts):
            logger.warning(
                "las cuentas %s no parecen paper (DU/DF); verifica que el puerto %s sea demo",
                accounts,
                self.port,
            )
        for symbol in ("EURUSD", "GBPUSD"):
            contract = Forex(symbol)
            qualified = self._ib.qualifyContracts(contract)
            if qualified:
                self._contracts[symbol] = qualified[0]
        logger.info("contratos IB listos: %s", sorted(self._contracts))

    def close(self) -> None:
        if self._ib is not None and self._ib.isConnected():
            self._ib.disconnect()

    def initial_positions(self) -> dict[str, dict[str, float]]:
        if self._ib is None:
            return {}
        result: dict[str, dict[str, float]] = {}
        for pos in self._ib.positions():
            contract = pos.contract
            if getattr(contract, "secType", "") != "CASH":
                continue
            symbol = f"{contract.symbol}{contract.currency}"
            try:
                symbol = normalize_symbol(symbol)
            except ValueError:
                continue
            result[symbol] = {"units": float(pos.position), "avg_price": float(pos.avgCost)}
        return result

    def place_order(self, request: OrderRequest, market: MarketSnapshot) -> OrderResult:
        if self._ib is None or not self._ib.isConnected():
            raise BrokerError("IB no conectado")
        contract = self._contracts.get(request.symbol)
        if contract is None:
            raise BrokerError(f"contrato IB no disponible: {request.symbol}")
        try:
            from ib_async import MarketOrder
        except ImportError:  # pragma: no cover
            from ib_insync import MarketOrder  # type: ignore

        order = MarketOrder(request.side, int(request.units))
        order.tif = "DAY"
        trade = self._ib.placeOrder(contract, order)
        self._ib.sleep(0.2)
        order_id = str(trade.order.orderId)
        self._pending[order_id] = request.algo
        status = str(trade.orderStatus.status or "Submitted")
        return OrderResult(
            order_id=order_id,
            status="SUBMITTED",
            filled_units=0.0,
            avg_price=None,
            message=f"IB status={status}",
        )

    def drain_fills(self) -> list[Fill]:
        fills: list[Fill] = []
        while True:
            try:
                fills.append(self._fills.get_nowait())
            except queue.Empty:
                break
        return fills

    def open_orders(self) -> int:
        if self._ib is None:
            return 0
        pending = {"PendingSubmit", "ApiPending", "PreSubmitted", "Submitted"}
        return sum(1 for trade in self._ib.trades() if trade.orderStatus.status in pending)

    # ------------------------------------------------------------------ events
    def _on_exec_details(self, trade: Any, fill: Any) -> None:
        try:
            contract = fill.contract
            symbol = normalize_symbol(f"{contract.symbol}{contract.currency}")
            side = "BUY" if str(fill.execution.side).upper() == "BOT" else "SELL"
            timestamp = int(fill.time.timestamp() * 1000) if fill.time else now_ms()
            order_id = str(fill.execution.orderId)
            self._fills.put(
                Fill(
                    order_id=order_id,
                    symbol=symbol,
                    side=side,
                    units=abs(float(fill.execution.shares)),
                    price=float(fill.execution.price),
                    commission=0.0,
                    timestamp=timestamp,
                    exec_id=str(fill.execution.execId),
                    algo=self._pending.get(order_id, ""),
                )
            )
            logger.info(
                "fill IB %s %s %s @ %s", symbol, side, fill.execution.shares, fill.execution.price
            )
        except Exception:
            logger.exception("no se pudo procesar execDetails de IB")

    def _on_error(self, req_id: int, error_code: int, error_string: str, *args: Any) -> None:
        # 2104/2106/2158 son mensajes informativos de conectividad.
        if error_code not in (2104, 2106, 2158):
            logger.warning("IB error %s: %s", error_code, error_string)

    def _on_disconnected(self) -> None:
        logger.error("IB desconectado")


def build_broker(config: dict[str, Any], broker_name: str, order_units: float) -> Broker:
    if broker_name == "paper":
        paper = config.get("paper", {})
        return PaperBroker(
            slippage_pips=float(paper.get("slippage_pips", 0.2)),
            commission_per_million=float(paper.get("commission_per_million", 20.0)),
            stale_ms=int(config.get("limits", {}).get("max_tick_age_ms", 15_000)),
        )
    if broker_name == "ib":
        ib_cfg = config.get("ib", {})
        return IBBroker(
            host=str(ib_cfg.get("host", "127.0.0.1")),
            port=int(ib_cfg.get("port", 4002)),
            client_id=int(ib_cfg.get("client_id", 11)),
            market_data_type=int(ib_cfg.get("market_data_type", 3)),
            account_mode=str(ib_cfg.get("account_mode", "paper")),
        )
    raise BrokerError(f"broker desconocido: {broker_name} (paper|ib)")
