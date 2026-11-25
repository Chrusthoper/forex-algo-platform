"""Métricas de rendimiento a partir de la curva de equity y los trades.

Se implementan exactamente las métricas pedidas en el documento de
backtesting:

* **Win rate**: porcentaje de operaciones ganadoras.
* **Profit factor**: ganancias brutas / pérdidas brutas. Se marca como no
  atractivo por debajo de 1,5 (umbral configurable).
* **Maximum drawdown**: máxima caída desde un máximo de capital.
* **Expectancy**: ``P(win) * ganancia_media - P(loss) * |pérdida_media|``.
* **Sharpe ratio**: exceso de rendimiento sobre la tasa libre de riesgo,
  dividido por la volatilidad, anualizado a partir de retornos diarios.

Todas las métricas se calculan sobre la curva de equity marcada a mercado y
sobre operaciones cerradas; nunca usan información futura.
"""

from __future__ import annotations

import math

import pandas as pd

from src.backtest.engine import Trade
from src.common.contracts import pip_size

TRADING_DAYS = 252
DEFAULT_MIN_PROFIT_FACTOR = 1.5


def _pips(trade: Trade) -> float:
    pip = pip_size(trade.symbol)
    if trade.side == "BUY":
        return (trade.exit_price - trade.entry_price) / pip
    return (trade.entry_price - trade.exit_price) / pip


def compute_metrics(
    equity: list[tuple[int, float]],
    trades: list[Trade],
    initial_cash: float,
    bars: int,
    exposure_bars: int,
    benchmark_return_pct: float | None = None,
    risk_free_rate: float = 0.0,
    min_profit_factor: float = DEFAULT_MIN_PROFIT_FACTOR,
) -> dict:
    """Calcula el bloque completo de métricas.

    ``risk_free_rate`` es anual y en tanto por uno (0.04 = 4%).
    """
    if not equity:
        return {"net_pnl": 0.0, "total_return_pct": 0.0, "trades": 0}

    frame = pd.DataFrame(equity, columns=["ts", "equity"])
    frame["dt"] = pd.to_datetime(frame["ts"], unit="ms", utc=True)
    frame = frame.drop_duplicates(subset="dt", keep="last").set_index("dt")

    end_equity = float(frame["equity"].iloc[-1])
    net_pnl = end_equity - initial_cash
    total_return = net_pnl / initial_cash if initial_cash else 0.0

    running_max = frame["equity"].cummax()
    drawdown = frame["equity"] / running_max - 1.0
    max_drawdown = float(drawdown.min()) if len(drawdown) else 0.0
    max_drawdown_abs = float((frame["equity"] - running_max).min()) if len(frame) else 0.0

    daily = frame["equity"].resample("1D").last().dropna()
    daily_returns = daily.pct_change().dropna()
    daily_rf = risk_free_rate / TRADING_DAYS
    sharpe = None
    sortino = None
    if len(daily_returns) > 1 and daily_returns.std() > 0:
        excess = daily_returns - daily_rf
        sharpe = float(excess.mean() / daily_returns.std() * math.sqrt(TRADING_DAYS))
        downside = excess[excess < 0]
        if len(downside) > 0 and downside.std() > 0:
            sortino = float(excess.mean() / downside.std() * math.sqrt(TRADING_DAYS))

    pnls = [trade.pnl for trade in trades]
    wins = [pnl for pnl in pnls if pnl > 0]
    losses = [pnl for pnl in pnls if pnl < 0]
    breakeven = len(pnls) - len(wins) - len(losses)
    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))
    fees = sum(trade.commission for trade in trades)

    win_rate = len(wins) / len(pnls) if pnls else 0.0
    loss_rate = len(losses) / len(pnls) if pnls else 0.0
    avg_win = sum(wins) / len(wins) if wins else 0.0
    avg_loss = sum(losses) / len(losses) if losses else 0.0
    # Expectancy del documento: P(win)*avg_win - P(loss)*|avg_loss|.
    expectancy = win_rate * avg_win - loss_rate * abs(avg_loss)
    profit_factor = gross_profit / gross_loss if gross_loss else None
    # Sin pérdidas el ratio es infinito; se marca aparte para no perder la
    # información al serializar (JSON no tiene inf) y para que el optimizador
    # no lo puntúe como 0.
    profit_factor_infinite = gross_loss == 0 and gross_profit > 0

    trade_pips = [_pips(trade) for trade in trades]
    win_pips = [value for value in trade_pips if value > 0]
    loss_pips = [value for value in trade_pips if value < 0]

    days = max(1, len(daily_returns) + 1)
    annualized_return = (1.0 + total_return) ** (TRADING_DAYS / days) - 1.0 if total_return > -1 else -1.0
    calmar = (
        annualized_return / abs(max_drawdown)
        if max_drawdown < 0
        else None
    )

    return {
        "net_pnl": round(net_pnl, 2),
        "total_return_pct": round(total_return * 100, 4),
        "annualized_return_pct": round(annualized_return * 100, 4),
        "benchmark_buy_hold_pct": (
            None if benchmark_return_pct is None else round(benchmark_return_pct, 4)
        ),
        "end_equity": round(end_equity, 2),
        "max_drawdown_pct": round(max_drawdown * 100, 4),
        "max_drawdown_abs": round(max_drawdown_abs, 2),
        "calmar": None if calmar is None else round(calmar, 3),
        "sharpe": None if sharpe is None else round(sharpe, 3),
        "sortino": None if sortino is None else round(sortino, 3),
        "risk_free_rate_annual": risk_free_rate,
        "daily_returns": int(len(daily_returns)),
        "trades": len(trades),
        "wins": len(wins),
        "losses": len(losses),
        "breakeven": breakeven,
        "win_rate_pct": round(win_rate * 100, 2),
        "loss_rate_pct": round(loss_rate * 100, 2),
        "profit_factor": None if profit_factor is None else round(profit_factor, 3),
        "profit_factor_infinite": profit_factor_infinite,
        "profit_factor_threshold": min_profit_factor,
        "profit_factor_pass": (
            True
            if profit_factor_infinite
            else None
            if profit_factor is None
            else bool(profit_factor >= min_profit_factor)
        ),
        "gross_profit": round(gross_profit, 2),
        "gross_loss": round(gross_loss, 2),
        "avg_trade": round(sum(pnls) / len(pnls), 2) if pnls else 0.0,
        "avg_win": round(avg_win, 2),
        "avg_loss": round(avg_loss, 2),
        "expectancy": round(expectancy, 2),
        "expectancy_pips": round(sum(trade_pips) / len(trade_pips), 2) if trade_pips else 0.0,
        "avg_win_pips": round(sum(win_pips) / len(win_pips), 2) if win_pips else 0.0,
        "avg_loss_pips": round(sum(loss_pips) / len(loss_pips), 2) if loss_pips else 0.0,
        "fees": round(fees, 2),
        "bars": bars,
        "exposure_pct": round(100.0 * exposure_bars / bars, 2) if bars else 0.0,
        "avg_bars_held": round(sum(t.bars_held for t in trades) / len(trades), 1) if trades else 0.0,
    }
