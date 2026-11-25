"""Motor de backtesting event-driven, sin lookahead.

Las senales de una vela se ejecutan en la apertura de la vela siguiente.
Los precios de las velas son mid; se aplican spread y slippage configurables.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from src.algorithms.base import Algorithm
from src.common.contracts import Candle, Signal, normalize_symbol, pip_size

logger = logging.getLogger(__name__)


@dataclass
class ExecutionConfig:
    initial_cash: float = 100_000.0
    units: float = 25_000.0
    spread_pips: float = 0.8
    slippage_pips: float = 0.2
    commission_per_million: float = 20.0
    max_position_units: float = 50_000.0
    stop_loss_pips: float = 0.0
    take_profit_pips: float = 0.0
    risk_free_rate: float = 0.0
    min_profit_factor: float = 1.5

    @classmethod
    def from_dict(cls, cfg: dict) -> ExecutionConfig:
        return cls(
            initial_cash=float(cfg.get("initial_cash", 100_000)),
            units=float(cfg.get("units", 25_000)),
            spread_pips=float(cfg.get("spread_pips", 0.8)),
            slippage_pips=float(cfg.get("slippage_pips", 0.2)),
            commission_per_million=float(cfg.get("commission_per_million", 20.0)),
            max_position_units=float(cfg.get("max_position_units", 50_000)),
            stop_loss_pips=float(cfg.get("stop_loss_pips", 0.0)),
            take_profit_pips=float(cfg.get("take_profit_pips", 0.0)),
            risk_free_rate=float(cfg.get("risk_free_rate", 0.0)),
            min_profit_factor=float(cfg.get("min_profit_factor", 1.5)),
        )


@dataclass
class Trade:
    symbol: str
    side: str
    units: float
    entry_ts: int
    entry_price: float
    exit_ts: int
    exit_price: float
    pnl: float
    commission: float
    reason: str
    bars_held: int


@dataclass
class BacktestResult:
    algo_id: str
    symbol: str
    metrics: dict = field(default_factory=dict)
    trades: list[Trade] = field(default_factory=list)
    equity: list[tuple[int, float]] = field(default_factory=list)
    config: ExecutionConfig = field(default_factory=ExecutionConfig)


class BacktestEngine:
    def __init__(
        self,
        algo: Algorithm,
        symbol: str,
        candles: list[Candle],
        config: ExecutionConfig,
        warmup: list[Candle] | None = None,
    ) -> None:
        if not candles:
            raise ValueError("no hay velas para el backtest")
        self.algo = algo
        self.symbol = normalize_symbol(symbol)
        self.candles = candles
        self.config = config
        self.warmup = warmup or []
        self.units = min(abs(config.units), abs(config.max_position_units))
        self.pip = pip_size(self.symbol)

        self.cash = config.initial_cash
        self.position = 0.0
        self.avg_entry = 0.0
        self.entry_ts = 0
        self.entry_bar = -1
        self.entry_commission = 0.0
        self.trades: list[Trade] = []
        self.equity: list[tuple[int, float]] = []
        self.exposure_bars = 0

    # ------------------------------------------------------------------ public
    def run(self) -> BacktestResult:
        # Warmup: el algoritmo ve historia previa, pero no se opera con ella.
        for candle in self.warmup:
            if candle.symbol == self.symbol:
                self.algo.on_candle(candle)

        pending: Signal | None = None
        for index, candle in enumerate(self.candles):
            if candle.symbol != self.symbol:
                continue

            if pending is not None:
                target = self.units if pending.signal == "BUY" else -self.units
                self._rebalance(target, candle.open, candle.inicio, "signal", index)
                pending = None

            if self.position != 0 and self.entry_bar >= 0 and index > self.entry_bar:
                self._check_stops(candle, index)

            if self.position != 0:
                self.exposure_bars += 1
            self.equity.append((candle.inicio, self.cash + self.position * candle.close))

            for signal in self.algo.on_candle(candle):
                if signal.symbol == self.symbol:
                    pending = signal

        if self.position != 0:
            last = self.candles[-1]
            self._rebalance(0.0, last.close, last.fin, "end", len(self.candles) - 1)
            if self.equity:
                self.equity[-1] = (self.equity[-1][0], self.cash)

        from src.backtest.metrics import compute_metrics

        metrics = compute_metrics(
            self.equity,
            self.trades,
            self.config.initial_cash,
            len(self.candles),
            self.exposure_bars,
            benchmark_return_pct=(self.candles[-1].close / self.candles[0].close - 1.0) * 100.0,
            risk_free_rate=self.config.risk_free_rate,
            min_profit_factor=self.config.min_profit_factor,
        )
        return BacktestResult(
            algo_id=self.algo.id,
            symbol=self.symbol,
            metrics=metrics,
            trades=self.trades,
            equity=self.equity,
            config=self.config,
        )

    # ------------------------------------------------------------------ fills
    def _rebalance(self, target: float, price: float, ts: int, reason: str, bar: int) -> None:
        if abs(target - self.position) < 1e-9:
            return
        if self.position != 0:
            self._close(price, ts, reason, bar, apply_spread=True)
        if target != 0:
            self._open(target, price, ts, bar)

    def _open(self, signed_units: float, price: float, ts: int, bar: int) -> None:
        sign = 1.0 if signed_units > 0 else -1.0
        fill = price + sign * (self.config.spread_pips / 2.0 + self.config.slippage_pips) * self.pip
        qty = abs(signed_units)
        commission = qty * fill / 1_000_000.0 * self.config.commission_per_million
        self.cash -= sign * qty * fill + commission
        self.position = signed_units
        self.avg_entry = fill
        self.entry_ts = ts
        self.entry_bar = bar
        self.entry_commission = commission

    def _close(
        self,
        price: float,
        ts: int,
        reason: str,
        bar: int,
        apply_spread: bool = True,
    ) -> None:
        if self.position == 0:
            return
        sign = 1.0 if self.position > 0 else -1.0
        cost = self.config.slippage_pips
        if apply_spread:
            cost += self.config.spread_pips / 2.0
        fill = price - sign * cost * self.pip
        qty = abs(self.position)
        commission = qty * fill / 1_000_000.0 * self.config.commission_per_million
        self.cash += sign * qty * fill - commission
        pnl = (fill - self.avg_entry) * qty * sign - self.entry_commission - commission
        self.trades.append(
            Trade(
                symbol=self.symbol,
                side="BUY" if self.position > 0 else "SELL",
                units=qty,
                entry_ts=self.entry_ts,
                entry_price=self.avg_entry,
                exit_ts=ts,
                exit_price=fill,
                pnl=pnl,
                commission=self.entry_commission + commission,
                reason=reason,
                bars_held=max(0, bar - self.entry_bar),
            )
        )
        self.position = 0.0
        self.avg_entry = 0.0
        self.entry_bar = -1
        self.entry_commission = 0.0

    def _check_stops(self, candle: Candle, bar: int) -> None:
        cfg = self.config
        if self.position > 0:
            if cfg.stop_loss_pips > 0:
                stop = self.avg_entry - cfg.stop_loss_pips * self.pip
                if candle.low <= stop:
                    self._close(min(stop, candle.open), candle.inicio, "stop_loss", bar, False)
                    return
            if cfg.take_profit_pips > 0:
                target = self.avg_entry + cfg.take_profit_pips * self.pip
                if candle.high >= target:
                    self._close(max(target, candle.open), candle.inicio, "take_profit", bar, False)
        else:
            if cfg.stop_loss_pips > 0:
                stop = self.avg_entry + cfg.stop_loss_pips * self.pip
                if candle.high >= stop:
                    self._close(max(stop, candle.open), candle.inicio, "stop_loss", bar, False)
                    return
            if cfg.take_profit_pips > 0:
                target = self.avg_entry - cfg.take_profit_pips * self.pip
                if candle.low <= target:
                    self._close(min(target, candle.open), candle.inicio, "take_profit", bar, False)
