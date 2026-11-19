"""Controles de riesgo previos al envio de ordenes.

El RiskManager es puro (sin I/O) para poder testearlo y reutilizarlo.
Todas las comprobaciones devuelven una razon legible cuando rechazan.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

from src.common.contracts import Signal, normalize_symbol, pip_size
from src.common.timeutil import trading_window
from src.executor.market import MarketSnapshot


@dataclass(frozen=True)
class RiskLimits:
    allowed_symbols: tuple[str, ...] = ("EURUSD", "GBPUSD")
    max_position_units: float = 50_000.0
    max_order_units: float = 100_000.0
    max_notional_usd: float = 150_000.0
    max_orders_per_minute: int = 6
    cooldown_seconds: float = 30.0
    max_price_deviation_pips: float = 15.0
    max_spread_pips: float = 3.0
    max_daily_loss_usd: float = 1_000.0
    max_signals_per_day_per_algo: int = 100
    max_open_orders: int = 5
    max_tick_age_ms: int = 15_000
    min_units: float = 1_000.0
    enforce_market_hours: bool = False
    trading_hours_utc: tuple[str, str] = ("00:00", "23:59")

    @classmethod
    def from_config(cls, cfg: dict[str, Any], symbols: list[str]) -> RiskLimits:
        hours = cfg.get("trading_hours_utc", ["00:00", "23:59"])
        return cls(
            allowed_symbols=tuple(normalize_symbol(s) for s in symbols),
            max_position_units=float(cfg.get("max_position_units", 50_000)),
            max_order_units=float(cfg.get("max_order_units", 100_000)),
            max_notional_usd=float(cfg.get("max_notional_usd", 150_000)),
            max_orders_per_minute=int(cfg.get("max_orders_per_minute", 6)),
            cooldown_seconds=float(cfg.get("cooldown_seconds", 30)),
            max_price_deviation_pips=float(cfg.get("max_price_deviation_pips", 15)),
            max_spread_pips=float(cfg.get("max_spread_pips", 3)),
            max_daily_loss_usd=float(cfg.get("max_daily_loss_usd", 1_000)),
            max_signals_per_day_per_algo=int(cfg.get("max_signals_per_day_per_algo", 100)),
            max_open_orders=int(cfg.get("max_open_orders", 5)),
            max_tick_age_ms=int(cfg.get("max_tick_age_ms", 15_000)),
            min_units=float(cfg.get("min_units", 1_000)),
            enforce_market_hours=bool(cfg.get("enforce_market_hours", False)),
            trading_hours_utc=(str(hours[0]), str(hours[1])),
        )


@dataclass(frozen=True)
class RiskContext:
    now_ms: int
    market: MarketSnapshot | None
    position_units: float
    orders_last_minute: int
    signals_today: int
    daily_pnl: float
    duplicate: bool
    last_order_ts: int | None = None
    open_orders: int = 0


@dataclass(frozen=True)
class RiskDecision:
    allowed: bool
    reason: str
    target_units: float = 0.0
    delta_units: float = 0.0
    price: float = 0.0

    @classmethod
    def reject(cls, reason: str) -> RiskDecision:
        return cls(False, reason)

    @classmethod
    def approve(cls, target: float, delta: float, price: float) -> RiskDecision:
        return cls(True, "ok", target, delta, price)


class RiskManager:
    def __init__(
        self,
        limits: RiskLimits,
        units_by_algo: dict[str, float] | None = None,
        default_units: float = 25_000.0,
        lot_step: float = 1_000.0,
    ) -> None:
        self.limits = limits
        self.units_by_algo = units_by_algo or {}
        self.default_units = default_units
        self.lot_step = lot_step

    def evaluate(self, signal: Signal, ctx: RiskContext) -> RiskDecision:
        limits = self.limits
        symbol = signal.symbol
        if symbol not in limits.allowed_symbols:
            return RiskDecision.reject(f"symbol_not_allowed:{symbol}")
        if limits.enforce_market_hours and not trading_window(
            ctx.now_ms, *limits.trading_hours_utc
        ):
            return RiskDecision.reject("market_closed")
        if ctx.duplicate:
            return RiskDecision.reject("duplicate_signal")

        market = ctx.market
        if market is None:
            return RiskDecision.reject("no_market_data")
        age = ctx.now_ms - market.ts
        if age > limits.max_tick_age_ms:
            return RiskDecision.reject(f"stale_market_data:{age}ms")
        if market.spread_pips > limits.max_spread_pips:
            return RiskDecision.reject(
                f"spread_too_wide:{market.spread_pips:.2f}>{limits.max_spread_pips:.2f}"
            )

        pip = pip_size(symbol)
        deviation = abs(signal.precio_referencia - market.mid) / pip
        if deviation > limits.max_price_deviation_pips:
            return RiskDecision.reject(
                f"price_deviation:{deviation:.2f}>{limits.max_price_deviation_pips:.2f}"
            )

        if ctx.open_orders >= limits.max_open_orders:
            return RiskDecision.reject(f"too_many_open_orders:{ctx.open_orders}")
        if ctx.orders_last_minute >= limits.max_orders_per_minute:
            return RiskDecision.reject(f"rate_limit:{ctx.orders_last_minute}/min")
        if ctx.last_order_ts is not None:
            elapsed = ctx.now_ms - ctx.last_order_ts
            if elapsed < limits.cooldown_seconds * 1000:
                return RiskDecision.reject(f"cooldown:{elapsed}ms")
        if ctx.daily_pnl <= -limits.max_daily_loss_usd:
            return RiskDecision.reject(f"daily_loss_limit:{ctx.daily_pnl:.2f}")
        if ctx.signals_today >= limits.max_signals_per_day_per_algo:
            return RiskDecision.reject(f"algo_daily_limit:{ctx.signals_today}")

        units = float(self.units_by_algo.get(signal.id_algoritmo, self.default_units))
        units = max(self.lot_step, round(units / self.lot_step) * self.lot_step)
        target = units if signal.signal == "BUY" else -units
        target = max(-limits.max_position_units, min(limits.max_position_units, target))

        delta = target - ctx.position_units
        if abs(delta) < limits.min_units:
            return RiskDecision.reject("no_position_change")

        # Limite de notional y de tamano de orden (sin abrir mas de lo permitido).
        max_units_notional = limits.max_notional_usd / market.mid
        max_delta = min(limits.max_order_units, max_units_notional)
        if abs(delta) > max_delta:
            delta = math.copysign(
                max(self.lot_step, math.floor(max_delta / self.lot_step) * self.lot_step),
                delta,
            )
        delta = math.copysign(
            max(self.lot_step, round(abs(delta) / self.lot_step) * self.lot_step), delta
        )
        if abs(delta) < limits.min_units:
            return RiskDecision.reject("order_below_min_units")

        return RiskDecision.approve(target, delta, market.mid)
