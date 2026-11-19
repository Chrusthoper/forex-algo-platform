"""CLI de backtesting."""

from __future__ import annotations

import argparse
import json
import logging
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from src.algorithms import build_algorithm
from src.backtest.data import prepare_candles
from src.backtest.engine import BacktestEngine, ExecutionConfig
from src.backtest.report import write_results
from src.common.config import env_float, load_config
from src.common.logging_setup import setup_logging

logger = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backtesting de algoritmos FX")
    parser.add_argument("--config", default="config/backtest.yaml")
    parser.add_argument("--data", default=None)
    parser.add_argument("--format", choices=["candles", "ticks"], default=None)
    parser.add_argument("--symbol", default=None)
    parser.add_argument("--algo", action="append", default=None, help="id (repetible)")
    parser.add_argument("--out", default=None)
    parser.add_argument("--no-chart", action="store_true")
    args = parser.parse_args(argv)

    setup_logging("backtest")
    config = load_config(args.config)
    data_cfg = config.get("data", {})
    data_path = args.data or data_cfg.get("path", "data/sample_candles.csv")
    data_format = args.format or data_cfg.get("format", "candles")
    symbol = args.symbol or data_cfg.get("symbol", "EURUSD")

    entries = config.get("algorithms", [])
    if args.algo:
        wanted = set(args.algo)
        entries = [entry for entry in entries if entry.get("id") in wanted]
        missing = wanted - {entry.get("id") for entry in entries}
        if missing:
            raise SystemExit(f"algoritmos no encontrados: {sorted(missing)}")
    if not entries:
        raise SystemExit("no hay algoritmos para ejecutar")

    execution_cfg = dict(config.get("execution", {}))
    execution_cfg["initial_cash"] = env_float(
        "BACKTEST_INITIAL_CASH", float(execution_cfg.get("initial_cash", 100_000))
    )
    execution_cfg["units"] = env_float(
        "BACKTEST_UNITS", float(execution_cfg.get("units", 25_000))
    )
    execution = ExecutionConfig.from_dict(execution_cfg)

    candles = prepare_candles(data_path, data_format, symbol)
    if not candles:
        raise SystemExit(f"no se generaron velas desde {data_path}")

    run_id = datetime.now(tz=UTC).strftime("%Y%m%dT%H%M%SZ")
    out_root = Path(args.out or config.get("output_dir", "results/backtest")) / run_id
    summary_rows = []
    candles_cache: dict[str, list] = {symbol: candles}

    for entry in entries:
        entry_symbol = entry.get("symbol", symbol)
        if entry_symbol not in candles_cache:
            candles_cache[entry_symbol] = prepare_candles(data_path, data_format, entry_symbol)
        algo_candles = candles_cache[entry_symbol]
        entry = {**entry, "symbols": entry.get("symbols") or [entry_symbol]}
        algo = build_algorithm(entry)
        logger.info(
            "backtest algo=%s symbol=%s velas=%s", algo.id, entry_symbol, len(algo_candles)
        )
        engine = BacktestEngine(algo, entry_symbol, algo_candles, execution)
        result = engine.run()
        directory = write_results(
            result,
            out_root / f"{algo.id}_{entry_symbol}",
            make_chart=not args.no_chart,
        )
        row = {
            "algo": algo.id,
            "symbol": entry_symbol,
            **result.metrics,
        }
        summary_rows.append(row)
        logger.info(
            "resultado %s: pnl=%.2f ret=%.2f%% trades=%s sharpe=%s",
            algo.id,
            result.metrics.get("net_pnl", 0.0),
            result.metrics.get("total_return_pct", 0.0),
            result.metrics.get("trades", 0),
            result.metrics.get("sharpe"),
        )
        logger.info("informe: %s", directory)

    summary = pd.DataFrame(summary_rows)
    out_root.mkdir(parents=True, exist_ok=True)
    summary.to_csv(out_root / "summary.csv", index=False)
    columns = ["algo", "symbol", "net_pnl", "total_return_pct", "max_drawdown_pct", "sharpe", "trades", "win_rate_pct", "profit_factor"]
    available = [column for column in columns if column in summary.columns]
    print()
    print(summary[available].to_string(index=False))
    print()
    (out_root / "summary.json").write_text(
        json.dumps(summary_rows, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (out_root / "summary.md").write_text(
        "# Resumen de backtesting\n\n```\n"
        + summary[available].to_string(index=False)
        + "\n```\n",
        encoding="utf-8",
    )
    print(f"Resultados en: {out_root}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
