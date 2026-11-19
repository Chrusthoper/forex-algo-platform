"""Generacion de informes de backtesting (JSON, CSV, Markdown y grafico)."""

from __future__ import annotations

import json
import logging
from dataclasses import asdict
from pathlib import Path

import pandas as pd

from src.backtest.engine import BacktestResult
from src.common.timeutil import ms_to_iso

logger = logging.getLogger(__name__)


def write_results(result: BacktestResult, out_dir: str | Path, make_chart: bool = True) -> Path:
    directory = Path(out_dir)
    directory.mkdir(parents=True, exist_ok=True)

    (directory / "metrics.json").write_text(
        json.dumps(result.metrics, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    trades = pd.DataFrame(
        [
            {
                **asdict(trade),
                "entry_time": ms_to_iso(trade.entry_ts),
                "exit_time": ms_to_iso(trade.exit_ts),
            }
            for trade in result.trades
        ]
    )
    trades.to_csv(directory / "trades.csv", index=False)

    equity = pd.DataFrame(result.equity, columns=["timestamp", "equity"])
    equity["time"] = equity["timestamp"].map(ms_to_iso)
    equity.to_csv(directory / "equity.csv", index=False)

    _write_markdown(result, directory, trades)
    if make_chart:
        _write_chart(result, directory)
    return directory


def _write_markdown(result: BacktestResult, directory: Path, trades: pd.DataFrame) -> None:
    cfg = result.config
    lines = [
        f"# Backtest {result.algo_id} / {result.symbol}",
        "",
        "## Configuracion de ejecucion",
        "",
        "| Parametro | Valor |",
        "|---|---|",
        f"| Capital inicial | {cfg.initial_cash:,.0f} |",
        f"| Unidades | {cfg.units:,.0f} |",
        f"| Spread (pips) | {cfg.spread_pips} |",
        f"| Slippage (pips) | {cfg.slippage_pips} |",
        f"| Comision (por millon) | {cfg.commission_per_million} |",
        f"| Stop loss (pips) | {cfg.stop_loss_pips} |",
        f"| Take profit (pips) | {cfg.take_profit_pips} |",
        "",
        "## Metricas",
        "",
        "| Metrica | Valor |",
        "|---|---|",
    ]
    for key, value in result.metrics.items():
        lines.append(f"| {key} | {value} |")
    lines += ["", "## Trades", ""]
    if trades.empty:
        lines.append("Sin trades.")
    else:
        lines.append(f"Total: {len(trades)}. Primeros 10:")
        lines.append("")
        lines.append("```")
        lines.append(trades.head(10).to_string(index=False))
        lines.append("```")
    lines.append("")
    lines.append("> Backtest sobre datos historicos/sinteticos. No garantiza resultados futuros.")
    (directory / "report.md").write_text("\n".join(lines), encoding="utf-8")


def _write_chart(result: BacktestResult, directory: Path) -> None:
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:  # pragma: no cover
        logger.warning("matplotlib no disponible; se omite el grafico")
        return
    if not result.equity:
        return
    frame = pd.DataFrame(result.equity, columns=["ts", "equity"])
    frame["dt"] = pd.to_datetime(frame["ts"], unit="ms", utc=True)
    drawdown = frame["equity"] / frame["equity"].cummax() - 1.0

    fig, axes = plt.subplots(2, 1, figsize=(11, 7), sharex=True)
    axes[0].plot(frame["dt"], frame["equity"], color="#1f77b4", linewidth=1.2)
    axes[0].set_title(f"Equity - {result.algo_id} / {result.symbol}")
    axes[0].set_ylabel("Equity")
    axes[0].grid(alpha=0.3)
    axes[1].fill_between(frame["dt"], drawdown * 100, 0, color="#d62728", alpha=0.4)
    axes[1].set_ylabel("Drawdown (%)")
    axes[1].grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(directory / "equity.png", dpi=120)
    plt.close(fig)
