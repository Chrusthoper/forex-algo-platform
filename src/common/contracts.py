"""Contratos de eventos de la plataforma.

Formato canonico (epoch milliseconds UTC):

    ticks   {symbol, bid, ask, timestamp}
    velas   {symbol, inicio, open, high, low, close, num_ticks}
    signals {id_algoritmo, symbol, signal, precio_referencia, timestamp}

`symbol` siempre en formato EURUSD (6 letras, mayusculas, sin barra).
Los campos extra se ignoran al deserializar para permitir evolucion backwards
compatible. Cualquier cambio incompatible requiere una nueva version de topico.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass
from typing import Any

from src.common.timeutil import parse_timestamp

SYMBOL_RE = re.compile(r"^[A-Z]{6}$")
SIGNAL_SIDES = ("BUY", "SELL")
TOPIC_TICKS = "ticks"
TOPIC_CANDLES = "velas"
TOPIC_SIGNALS = "signals"
TOPIC_ORDERS = "orders"


def normalize_symbol(raw: Any) -> str:
    """Normaliza EUR/USD, eur-usd, ' eurusd ' -> EURUSD."""
    if raw is None:
        raise ValueError("symbol es obligatorio")
    value = str(raw).strip().upper()
    for char in ("/", "-", "_", " ", "\t"):
        value = value.replace(char, "")
    if not SYMBOL_RE.match(value):
        raise ValueError(f"symbol invalido: {raw!r} (se espera formato EURUSD)")
    return value


def _as_float(raw: Any, field: str) -> float:
    if isinstance(raw, bool):
        raise ValueError(f"{field} debe ser numerico")
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} debe ser numerico: {raw!r}") from exc
    if value != value or value in (float("inf"), float("-inf")):
        raise ValueError(f"{field} no puede ser NaN/Inf")
    return value


def pip_size(symbol: str) -> float:
    """Tamano de pip. JPY cotiza con 2 decimales; el resto con 4."""
    symbol = normalize_symbol(symbol)
    return 0.01 if symbol.endswith("JPY") else 0.0001


def signal_key(signal: Signal) -> str:
    """Clave determinista para deduplicar senales (el contrato no trae id)."""
    raw = (
        f"{signal.id_algoritmo}|{signal.symbol}|{signal.signal}|"
        f"{signal.timestamp}|{signal.precio_referencia:.8f}"
    )
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:24]


class JsonEvent:
    """Mixin de serializacion JSON compacta."""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), separators=(",", ":"), ensure_ascii=False)

    @classmethod
    def from_json(cls, payload: bytes | str):
        raw = payload.decode("utf-8") if isinstance(payload, bytes) else payload
        return cls.from_dict(json.loads(raw))


@dataclass(frozen=True, slots=True)
class Tick(JsonEvent):
    symbol: str
    bid: float
    ask: float
    timestamp: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", normalize_symbol(self.symbol))
        bid = _as_float(self.bid, "bid")
        ask = _as_float(self.ask, "ask")
        if bid <= 0 or ask <= 0:
            raise ValueError("bid/ask deben ser > 0")
        if ask + 1e-12 < bid:
            raise ValueError(f"ask ({ask}) < bid ({bid})")
        object.__setattr__(self, "bid", bid)
        object.__setattr__(self, "ask", ask)
        object.__setattr__(self, "timestamp", parse_timestamp(self.timestamp))

    @property
    def mid(self) -> float:
        return (self.bid + self.ask) / 2.0

    @property
    def spread_pips(self) -> float:
        return (self.ask - self.bid) / pip_size(self.symbol)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Tick:
        return cls(
            symbol=data["symbol"],
            bid=data["bid"],
            ask=data["ask"],
            timestamp=data["timestamp"],
        )


@dataclass(frozen=True, slots=True)
class Candle(JsonEvent):
    symbol: str
    inicio: int
    open: float
    high: float
    low: float
    close: float
    num_ticks: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", normalize_symbol(self.symbol))
        for field in ("open", "high", "low", "close"):
            value = _as_float(getattr(self, field), field)
            if value <= 0:
                raise ValueError(f"{field} debe ser > 0")
            object.__setattr__(self, field, value)
        ticks = int(self.num_ticks)
        if ticks < 1:
            raise ValueError("num_ticks debe ser >= 1")
        object.__setattr__(self, "num_ticks", ticks)
        object.__setattr__(self, "inicio", parse_timestamp(self.inicio))
        tol = 1e-9
        if self.high + tol < max(self.open, self.close, self.low):
            raise ValueError("high inconsistente con open/close/low")
        if self.low - tol > min(self.open, self.close, self.high):
            raise ValueError("low inconsistente con open/close/high")

    @property
    def fin(self) -> int:
        """Timestamp de cierre de la vela (inicio + 60s)."""
        return self.inicio + 60_000

    @property
    def mid(self) -> float:
        return self.close

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Candle:
        return cls(
            symbol=data["symbol"],
            inicio=data.get("inicio", data.get("timestamp")),
            open=data["open"],
            high=data["high"],
            low=data["low"],
            close=data["close"],
            num_ticks=data.get("num_ticks", 1),
        )


@dataclass(frozen=True, slots=True)
class Signal(JsonEvent):
    id_algoritmo: str
    symbol: str
    signal: str
    precio_referencia: float
    timestamp: int

    def __post_init__(self) -> None:
        algo = str(self.id_algoritmo).strip()
        if not algo:
            raise ValueError("id_algoritmo es obligatorio")
        object.__setattr__(self, "id_algoritmo", algo)
        object.__setattr__(self, "symbol", normalize_symbol(self.symbol))
        side = str(self.signal).strip().upper()
        if side not in SIGNAL_SIDES:
            raise ValueError(f"signal invalido: {self.signal!r} (BUY/SELL)")
        object.__setattr__(self, "signal", side)
        price = _as_float(self.precio_referencia, "precio_referencia")
        if price <= 0:
            raise ValueError("precio_referencia debe ser > 0")
        object.__setattr__(self, "precio_referencia", price)
        object.__setattr__(self, "timestamp", parse_timestamp(self.timestamp))

    @property
    def side(self) -> str:
        return self.signal

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Signal:
        return cls(
            id_algoritmo=data["id_algoritmo"],
            symbol=data["symbol"],
            signal=data["signal"],
            precio_referencia=data["precio_referencia"],
            timestamp=data["timestamp"],
        )


@dataclass(frozen=True, slots=True)
class OrderEvent(JsonEvent):
    """Evento de auditoria publicado en `orders` (extension del contrato base)."""

    order_id: str
    signal_id: str
    id_algoritmo: str
    symbol: str
    side: str
    quantity: float
    status: str
    fill_price: float | None
    timestamp: int
    message: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", normalize_symbol(self.symbol))
        side = str(self.side).strip().upper()
        if side not in SIGNAL_SIDES:
            raise ValueError(f"side invalido: {self.side!r}")
        object.__setattr__(self, "side", side)
        object.__setattr__(self, "quantity", _as_float(self.quantity, "quantity"))
        if self.fill_price is not None:
            object.__setattr__(self, "fill_price", _as_float(self.fill_price, "fill_price"))
        object.__setattr__(self, "timestamp", parse_timestamp(self.timestamp))

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> OrderEvent:
        return cls(
            order_id=data["order_id"],
            signal_id=data.get("signal_id", ""),
            id_algoritmo=data.get("id_algoritmo", ""),
            symbol=data["symbol"],
            side=data["side"],
            quantity=data.get("quantity", 0),
            status=data.get("status", "UNKNOWN"),
            fill_price=data.get("fill_price"),
            timestamp=data["timestamp"],
            message=data.get("message", ""),
        )


def parse_event(topic: str, data: dict[str, Any]) -> Tick | Candle | Signal | OrderEvent:
    if topic == TOPIC_TICKS:
        return Tick.from_dict(data)
    if topic == TOPIC_CANDLES:
        return Candle.from_dict(data)
    if topic == TOPIC_SIGNALS:
        return Signal.from_dict(data)
    if topic == TOPIC_ORDERS:
        return OrderEvent.from_dict(data)
    raise ValueError(f"topico desconocido: {topic}")


def parse_json(payload: bytes | str) -> dict[str, Any]:
    raw = payload.decode("utf-8") if isinstance(payload, bytes) else payload
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("el evento debe ser un objeto JSON")
    return data
