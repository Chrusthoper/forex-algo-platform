"""Metricas de rendimiento a partir de la curva de equity y los trades."""

from __future__ import annotations

import math

import pandas as pd

from src.backtest.engine import Trade


def compute_metrics(
    equity: list[tuple[int, float]],
    trades: list[Trade],
    initial_cash: float,
    bars: int,
    exposure_bars: int,
    benchmark_return_pct: float | None = None,
) -> dict:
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

    daily = frame["equity"].resample("1D").last().dropna()
    daily_returns = daily.pct_change().dropna()
    sharpe = None
    sortino = None
    if len(daily_returns) > 1 and daily_returns.std() > 0:
        sharpe = float(daily_returns.mean() / daily_returns.std() * math.sqrt(252))
        downside = daily_returns[daily_returns < 0]
        if len(downside) > 0 and downside.std() > 0:
            sortino = float(daily_returns.mean() / downside.std() * math.sqrt(252))

    pnls = [trade.pnl for trade in trades]
    wins = [pnl for pnl in pnls if pnl > 0]
    losses = [pnl for pnl in pnls if pnl < 0]
    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))
    fees = sum(trade.commission for trade in trades)

    return {
        "net_pnl": round(net_pnl, 2),
        "total_return_pct": round(total_return * 100, 4),
        "benchmark_buy_hold_pct": (
            None if benchmark_return_pct is None else round(benchmark_return_pct, 4)
        ),
        "end_equity": round(end_equity, 2),
        "max_drawdown_pct": round(max_drawdown * 100, 4),
        "sharpe": None if sharpe is None else round(sharpe, 3),
        "sortino": None if sortino is None else round(sortino, 3),
        "trades": len(trades),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_pct": round(100.0 * len(wins) / len(pnls), 2) if pnls else 0.0,
        "profit_factor": round(gross_profit / gross_loss, 3) if gross_loss else None,
        "gross_profit": round(gross_profit, 2),
        "gross_loss": round(gross_loss, 2),
        "avg_trade": round(sum(pnls) / len(pnls), 2) if pnls else 0.0,
        "avg_win": round(sum(wins) / len(wins), 2) if wins else 0.0,
        "avg_loss": round(sum(losses) / len(losses), 2) if losses else 0.0,
        "expectancy": round(sum(pnls) / len(pnls), 2) if pnls else 0.0,
        "fees": round(fees, 2),
        "bars": bars,
        "exposure_pct": round(100.0 * exposure_bars / bars, 2) if bars else 0.0,
        "avg_bars_held": round(sum(t.bars_held for t in trades) / len(trades), 1) if trades else 0.0,
    }
