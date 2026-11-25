"""CLI de backtesting sobre datos reales, con calidad y walk-forward."""

from __future__ import annotations

import argparse
import json
import logging
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from src.algorithms import build_algorithm
from src.backtest.data import CandleDataset, prepare_candles
from src.backtest.engine import BacktestEngine, ExecutionConfig
from src.backtest.quality import assert_quality
from src.backtest.report import write_results
from src.backtest.walkforward import run_walkforward, write_walkforward
from src.common.config import env_float, load_config
from src.common.logging_setup import setup_logging

logger = logging.getLogger(__name__)

SUMMARY_COLUMNS = [
    "algo",
    "symbol",
    "mode",
    "net_pnl",
    "total_return_pct",
    "max_drawdown_pct",
    "sharpe",
    "trades",
    "win_rate_pct",
    "profit_factor",
    "profit_factor_pass",
    "expectancy",
    "expectancy_pips",
]


def _execution_config(config: dict) -> ExecutionConfig:
    execution_cfg = dict(config.get("execution", {}))
    execution_cfg["initial_cash"] = env_float(
        "BACKTEST_INITIAL_CASH", float(execution_cfg.get("initial_cash", 100_000))
    )
    execution_cfg["units"] = env_float(
        "BACKTEST_UNITS", float(execution_cfg.get("units", 25_000))
    )
    execution_cfg["risk_free_rate"] = env_float(
        "BACKTEST_RISK_FREE_RATE", float(execution_cfg.get("risk_free_rate", 0.04))
    )
    return ExecutionConfig.from_dict(execution_cfg)


def _price_offset(data_cfg: dict, execution: ExecutionConfig) -> float:
    """Las velas de Dukascopy son BID; se reconstruye el mid sumando spread/2."""
    basis = str(data_cfg.get("price_basis", "mid")).lower()
    if basis == "bid":
        return execution.spread_pips / 2.0
    return 0.0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backtesting de algoritmos FX")
    parser.add_argument("--config", default="config/backtest.yaml")
    parser.add_argument("--data", default=None, help="CSV o plantilla con {symbol}")
    parser.add_argument("--format", choices=["candles", "ticks"], default=None)
    parser.add_argument("--symbol", default=None)
    parser.add_argument("--algo", action="append", default=None, help="id (repetible)")
    parser.add_argument("--out", default=None)
    parser.add_argument("--no-chart", action="store_true")
    parser.add_argument(
        "--walk-forward",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="fuerza o desactiva el walk-forward (por defecto, config)",
    )
    parser.add_argument(
        "--strict-quality",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="aborta si el informe de calidad contiene errores (por defecto, sí)",
    )
    args = parser.parse_args(argv)

    setup_logging("backtest")
    config = load_config(args.config)
    data_cfg = config.get("data", {})
    data_path = args.data or data_cfg.get("path", "data/sample_candles.csv")
    data_format = args.format or data_cfg.get("format", "candles")
    symbol = args.symbol or data_cfg.get("symbol", "EURUSD")
    strict_quality = (
        bool(data_cfg.get("strict_quality", True))
        if args.strict_quality is None
        else args.strict_quality
    )

    entries = config.get("algorithms", [])
    if args.algo:
        wanted = set(args.algo)
        entries = [entry for entry in entries if entry.get("id") in wanted]
        missing = wanted - {entry.get("id") for entry in entries}
        if missing:
            raise SystemExit(f"algoritmos no encontrados: {sorted(missing)}")
    if not entries:
        raise SystemExit("no hay algoritmos para ejecutar")

    execution = _execution_config(config)
    offset_pips = _price_offset(data_cfg, execution)

    wf_cfg = dict(config.get("walkforward", {}))
    walk_forward = bool(wf_cfg.get("enabled", False)) if args.walk_forward is None else args.walk_forward

    run_id = datetime.now(tz=UTC).strftime("%Y%m%dT%H%M%SZ")
    out_root = Path(args.out or config.get("output_dir", "results/backtest")) / run_id
    out_root.mkdir(parents=True, exist_ok=True)

    datasets: dict[str, CandleDataset] = {}
    quality_rows = []
    summary_rows = []

    for entry in entries:
        entry_symbol = entry.get("symbol", symbol)
        if entry_symbol not in datasets:
            dataset = prepare_candles(
                data_path, data_format, entry_symbol, price_offset_pips=offset_pips
            )
            logger.info("%s", dataset.report.summary())
            quality_rows.append(dataset.report.to_dict())
            if strict_quality:
                assert_quality(dataset.report, context=f"{dataset.path} ({entry_symbol})")
            elif not dataset.report.ok:
                logger.warning(
                    "se continúa con errores de calidad porque --no-strict-quality: %s",
                    [issue.code for issue in dataset.report.errors],
                )
            datasets[entry_symbol] = dataset

        dataset = datasets[entry_symbol]
        algo_candles = dataset.candles
        entry = {**entry, "symbols": entry.get("symbols") or [entry_symbol]}
        algo = build_algorithm(entry)

        if walk_forward:
            wf_result = run_walkforward(entry, entry_symbol, algo_candles, execution, wf_cfg)
            directory = write_walkforward(
                wf_result, out_root / "walkforward" / f"{algo.id}_{entry_symbol}"
            )
            summary_rows.append(
                {
                    "algo": algo.id,
                    "symbol": entry_symbol,
                    "mode": "walkforward",
                    "data_rows": dataset.report.rows,
                    **wf_result.metrics,
                    "positive_folds_pct": _stability_value(wf_result, "positive_folds_pct"),
                }
            )
            logger.info(
                "walk-forward %s/%s: pnl=%.2f pf=%s trades=%s folds_positivos=%s%%",
                algo.id,
                entry_symbol,
                wf_result.metrics.get("net_pnl", 0.0),
                wf_result.metrics.get("profit_factor"),
                wf_result.metrics.get("trades"),
                _stability_value(wf_result, "positive_folds_pct"),
            )
            logger.info("informe: %s", directory)
            continue

        logger.info(
            "backtest algo=%s symbol=%s velas=%s", algo.id, entry_symbol, len(algo_candles)
        )
        result = BacktestEngine(algo, entry_symbol, algo_candles, execution).run()
        directory = write_results(
            result,
            out_root / f"{algo.id}_{entry_symbol}",
            make_chart=not args.no_chart,
        )
        summary_rows.append(
            {
                "algo": algo.id,
                "symbol": entry_symbol,
                "mode": "holdout",
                "data_rows": dataset.report.rows,
                **result.metrics,
            }
        )
        logger.info(
            "resultado %s: pnl=%.2f ret=%.2f%% trades=%s pf=%s sharpe=%s",
            algo.id,
            result.metrics.get("net_pnl", 0.0),
            result.metrics.get("total_return_pct", 0.0),
            result.metrics.get("trades", 0),
            result.metrics.get("profit_factor"),
            result.metrics.get("sharpe"),
        )
        logger.info("informe: %s", directory)

    (out_root / "data_quality.json").write_text(
        json.dumps({"datasets": quality_rows}, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    summary = pd.DataFrame(summary_rows)
    summary.to_csv(out_root / "summary.csv", index=False)
    available = [column for column in SUMMARY_COLUMNS if column in summary.columns]
    print()
    print(summary[available].to_string(index=False))
    print()
    (out_root / "summary.json").write_text(
        json.dumps(summary_rows, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (out_root / "summary.md").write_text(
        "# Resumen de backtesting\n\n"
        f"Datos: `{data_path}` ({data_format}, offset={offset_pips:+.2f} pips, "
        f"tasa libre de riesgo={execution.risk_free_rate:.2%}).\n\n```\n"
        + summary[available].to_string(index=False)
        + "\n```\n\n"
        "> Resultado histórico, no garantía de resultados futuros. "
        "El modo `walkforward` agrega solo tramos out-of-sample.\n",
        encoding="utf-8",
    )
    print(f"Resultados en: {out_root}")
    return 0


def _stability_value(result, key: str):
    from src.backtest.walkforward import stability

    return stability(result.folds).get(key)


if __name__ == "__main__":
    raise SystemExit(main())
