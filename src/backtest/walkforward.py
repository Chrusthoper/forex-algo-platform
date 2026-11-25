"""Walk-forward analysis.

El documento de backtesting advierte de overfitting y data snooping: probar
muchas combinaciones sobre los mismos datos acaba encontrando patrones por
casualidad. El walk-forward reduce ese riesgo optimizando en una ventana
*in-sample* y evaluando **solo** en la ventana siguiente, fuera de muestra.

Esquema:

    |---- train ----|-- test --|
              |---- train ----|-- test --|
                        |---- train ----|-- test --|

Cada fold reoptimiza los parámetros con una rejilla fija y pequeña, y el
resultado agregado que se reporta es la suma de los tramos out-of-sample. La
rejilla se declara en `config/backtest.yaml` (`walkforward.param_grid`), no se
genera a partir de los resultados.
"""

from __future__ import annotations

import itertools
import json
import logging
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd

from src.algorithms import build_algorithm
from src.backtest.engine import BacktestEngine, ExecutionConfig, Trade
from src.backtest.metrics import compute_metrics
from src.common.contracts import Candle

logger = logging.getLogger(__name__)

MAX_COMBINATIONS = 250


@dataclass
class Fold:
    index: int
    train_start: int
    train_end: int
    test_start: int
    test_end: int
    params: dict[str, Any] = field(default_factory=dict)
    train_metrics: dict[str, Any] = field(default_factory=dict)
    test_metrics: dict[str, Any] = field(default_factory=dict)
    trades: list[Trade] = field(default_factory=list)
    combinations: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "fold": self.index,
            "train_start": self.train_start,
            "train_end": self.train_end,
            "test_start": self.test_start,
            "test_end": self.test_end,
            "params": self.params,
            "combinations": self.combinations,
            "train": self.train_metrics,
            "test": self.test_metrics,
        }


@dataclass
class WalkForwardResult:
    algo_id: str
    symbol: str
    folds: list[Fold]
    metrics: dict[str, Any]
    objective: str
    grid_size: int
    config: ExecutionConfig

    def to_dict(self) -> dict[str, Any]:
        return {
            "algo": self.algo_id,
            "symbol": self.symbol,
            "objective": self.objective,
            "grid_size": self.grid_size,
            "folds": [fold.to_dict() for fold in self.folds],
            "out_of_sample": self.metrics,
            "stability": stability(self.folds),
        }


def make_windows(
    bars: int,
    train_bars: int,
    test_bars: int,
    step_bars: int | None = None,
) -> list[tuple[int, int, int, int]]:
    """Devuelve tuplas (train_start, train_end, test_start, test_end)."""
    if train_bars <= 0 or test_bars <= 0:
        raise ValueError("train_bars y test_bars deben ser > 0")
    step = step_bars or test_bars
    if step <= 0:
        raise ValueError("step_bars debe ser > 0")
    windows = []
    start = 0
    while start + train_bars + test_bars <= bars:
        train_start = start
        train_end = start + train_bars
        test_start = train_end
        test_end = min(train_end + test_bars, bars)
        if test_end - test_start < test_bars:
            break
        windows.append((train_start, train_end, test_start, test_end))
        start += step
    return windows


def expand_grid(base: dict[str, Any], grid: dict[str, Any]) -> list[dict[str, Any]]:
    """Producto cartesiano de la rejilla, manteniendo los parámetros base."""
    if not grid:
        return [dict(base)]
    keys = list(grid)
    values = [grid[key] if isinstance(grid[key], list) else [grid[key]] for key in keys]
    combos = []
    for combination in itertools.product(*values):
        params = dict(base)
        params.update(dict(zip(keys, combination, strict=True)))
        combos.append(params)
    if len(combos) > MAX_COMBINATIONS:
        raise ValueError(
            f"rejilla demasiado grande ({len(combos)} combinaciones, "
            f"máximo {MAX_COMBINATIONS}); reduce el walk-forward"
        )
    return combos


def _score(metrics: dict[str, Any], objective: str) -> float:
    if objective == "profit_factor":
        if metrics.get("profit_factor_infinite"):
            return 1e9
        value = metrics.get("profit_factor")
        return float(value) if value is not None else 0.0
    if objective == "sharpe":
        value = metrics.get("sharpe")
        return float(value) if value is not None else -10.0
    if objective == "expectancy":
        return float(metrics.get("expectancy", 0.0))
    return float(metrics.get("net_pnl", 0.0))


def _choose_best(
    candidates: list[tuple[float, dict[str, Any], dict[str, Any]]],
    min_trades: int,
) -> tuple[float, dict[str, Any], dict[str, Any]] | None:
    """Elige el mejor candidato; relaja `min_trades` si ninguno cumple."""
    for threshold in (min_trades, 1):
        eligible = [item for item in candidates if item[2].get("trades", 0) >= threshold]
        if eligible:
            return max(eligible, key=lambda item: (item[0], item[2].get("net_pnl", 0.0)))
    return None


def run_walkforward(
    entry: dict[str, Any],
    symbol: str,
    candles: list[Candle],
    execution: ExecutionConfig,
    wf_cfg: dict[str, Any],
) -> WalkForwardResult:
    """Ejecuta el walk-forward de un algoritmo sobre un símbolo."""
    train_bars = int(wf_cfg.get("train_bars", 10_080))
    test_bars = int(wf_cfg.get("test_bars", 2_880))
    step_bars = int(wf_cfg.get("step_bars", test_bars))
    warmup_bars = int(wf_cfg.get("warmup_bars", 300))
    min_trades = int(wf_cfg.get("min_trades", 3))
    objective = str(wf_cfg.get("objective", "profit_factor"))
    grids = wf_cfg.get("param_grid") or {}
    grid = grids.get(entry.get("type"), {}) if isinstance(grids, dict) else {}
    base_params = dict(entry.get("params") or {})
    combos = expand_grid(base_params, grid)
    if len(candles) < train_bars + test_bars:
        raise ValueError(
            f"{entry.get('id')}/{symbol}: se necesitan al menos "
            f"{train_bars + test_bars} velas para walk-forward y hay {len(candles)}"
        )

    windows = make_windows(len(candles), train_bars, test_bars, step_bars)
    if not windows:
        raise ValueError(f"{entry.get('id')}/{symbol}: no se generó ninguna ventana")

    folds: list[Fold] = []
    for index, (train_start, train_end, test_start, test_end) in enumerate(windows):
        train = candles[train_start:train_end]
        test = candles[test_start:test_end]
        warmup = candles[max(0, test_start - warmup_bars) : test_start]

        candidates: list[tuple[float, dict[str, Any], dict[str, Any]]] = []
        for params in combos:
            candidate_entry = {**entry, "params": params, "symbols": [symbol]}
            algo = build_algorithm(candidate_entry)
            result = BacktestEngine(algo, symbol, train, execution).run()
            candidates.append((_score(result.metrics, objective), params, result.metrics))

        best = _choose_best(candidates, min_trades)
        if best is None:
            logger.warning("fold %s sin candidatos con trades; se usan parámetros base", index)
            best = (_score({}, objective), base_params, {})
        _score_value, best_params, best_train = best

        test_entry = {**entry, "params": best_params, "symbols": [symbol]}
        algo = build_algorithm(test_entry)
        test_result = BacktestEngine(algo, symbol, test, execution, warmup=warmup).run()

        fold = Fold(
            index=index,
            train_start=train_start,
            train_end=train_end,
            test_start=test_start,
            test_end=test_end,
            params=best_params,
            train_metrics=best_train,
            test_metrics=test_result.metrics,
            trades=test_result.trades,
            combinations=len(combos),
        )
        folds.append(fold)
        logger.info(
            "fold %s/%s params=%s test_pnl=%.2f test_trades=%s",
            index + 1,
            len(windows),
            best_params,
            test_result.metrics.get("net_pnl", 0.0),
            test_result.metrics.get("trades", 0),
        )

    metrics = aggregate_oos(folds, candles, execution)
    return WalkForwardResult(
        algo_id=str(entry.get("id")),
        symbol=symbol,
        folds=folds,
        metrics=metrics,
        objective=objective,
        grid_size=len(combos),
        config=execution,
    )


def aggregate_oos(
    folds: list[Fold],
    candles: list[Candle],
    execution: ExecutionConfig,
) -> dict[str, Any]:
    """Métricas agregadas de todos los tramos out-of-sample."""
    trades: list[Trade] = []
    for fold in folds:
        trades.extend(fold.trades)
    if not folds:
        return {}

    equity: list[tuple[int, float]] = []
    cash = execution.initial_cash
    for fold in folds:
        test_candles = candles[fold.test_start : fold.test_end]
        start_ts = test_candles[0].inicio if test_candles else 0
        equity.append((start_ts, cash))
        for trade in sorted(fold.trades, key=lambda item: item.exit_ts):
            cash += trade.pnl
            equity.append((trade.exit_ts, cash))
        if test_candles:
            equity.append((test_candles[-1].fin, cash))
    equity.sort(key=lambda item: item[0])

    bars = sum(fold.test_end - fold.test_start for fold in folds)
    exposure = sum(trade.bars_held for trade in trades)
    benchmark = None
    if candles:
        benchmark = (candles[-1].close / candles[0].close - 1.0) * 100.0
    return compute_metrics(
        equity,
        trades,
        execution.initial_cash,
        bars,
        exposure,
        benchmark_return_pct=benchmark,
        risk_free_rate=execution.risk_free_rate,
        min_profit_factor=execution.min_profit_factor,
    )


def stability(folds: list[Fold]) -> dict[str, Any]:
    """Consistencia entre folds: no basta con que el agregado sea bueno."""
    if not folds:
        return {}
    test_pnls = [fold.test_metrics.get("net_pnl", 0.0) for fold in folds]
    test_pfs = [fold.test_metrics.get("profit_factor") for fold in folds]
    positive = sum(1 for value in test_pnls if value > 0)
    pf_ok = sum(
        1
        for fold in folds
        if fold.test_metrics.get("profit_factor_infinite")
        or (
            fold.test_metrics.get("profit_factor") is not None
            and fold.test_metrics.get("profit_factor") >= 1.5
        )
    )
    train_pfs = [
        fold.train_metrics.get("profit_factor")
        for fold in folds
        if fold.train_metrics.get("profit_factor") is not None
    ]
    test_pfs_valid = [value for value in test_pfs if value is not None]
    return {
        "folds": len(folds),
        "positive_folds": positive,
        "positive_folds_pct": round(100.0 * positive / len(folds), 2),
        "folds_profit_factor_ge_1_5": pf_ok,
        "avg_train_profit_factor": (
            round(sum(train_pfs) / len(train_pfs), 3) if train_pfs else None
        ),
        "avg_test_profit_factor": (
            round(sum(test_pfs_valid) / len(test_pfs_valid), 3) if test_pfs_valid else None
        ),
        "worst_fold_pnl": round(min(test_pnls), 2),
        "best_fold_pnl": round(max(test_pnls), 2),
    }


def write_walkforward(result: WalkForwardResult, out_dir: str | Path) -> Path:
    directory = Path(out_dir)
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "walkforward.json").write_text(
        json.dumps(result.to_dict(), indent=2, ensure_ascii=False), encoding="utf-8"
    )
    rows = []
    for fold in result.folds:
        rows.append(
            {
                "fold": fold.index,
                "train_start": fold.train_start,
                "test_start": fold.test_start,
                "params": json.dumps(fold.params, ensure_ascii=False),
                "train_pnl": fold.train_metrics.get("net_pnl"),
                "train_pf": fold.train_metrics.get("profit_factor"),
                "test_pnl": fold.test_metrics.get("net_pnl"),
                "test_pf": fold.test_metrics.get("profit_factor"),
                "test_trades": fold.test_metrics.get("trades"),
                "test_sharpe": fold.test_metrics.get("sharpe"),
            }
        )
    pd.DataFrame(rows).to_csv(directory / "folds.csv", index=False)
    trades = pd.DataFrame(
        [
            {
                "fold": fold.index,
                **trade.__dict__,
            }
            for fold in result.folds
            for trade in fold.trades
        ]
    )
    trades.to_csv(directory / "trades.csv", index=False)

    metrics = result.metrics
    lines = [
        f"# Walk-forward {result.algo_id} / {result.symbol}",
        "",
        f"Objetivo de optimización: `{result.objective}` · "
        f"{result.grid_size} combinaciones por fold · "
        f"{len(result.folds)} folds.",
        "",
        "## Out-of-sample agregado",
        "",
        "| Métrica | Valor |",
        "|---|---|",
    ]
    for key in (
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
    ):
        lines.append(f"| {key} | {metrics.get(key)} |")
    lines += ["", "## Estabilidad", "", "| Métrica | Valor |", "|---|---|"]
    for key, value in stability(result.folds).items():
        lines.append(f"| {key} | {value} |")
    lines += ["", "## Folds", "", "| Fold | Test PnL | Test PF | Trades |", "|---|---|---|---|"]
    for fold in result.folds:
        lines.append(
            f"| {fold.index} | {fold.test_metrics.get('net_pnl')} | "
            f"{fold.test_metrics.get('profit_factor')} | "
            f"{fold.test_metrics.get('trades')} |"
        )
    lines += [
        "",
        "> El resultado honesto es el agregado out-of-sample. Los parámetros se",
        "> reoptimizan en cada ventana; no se reutilizan en el futuro.",
        "",
    ]
    (directory / "walkforward.md").write_text("\n".join(lines), encoding="utf-8")
    return directory


def iter_entries(entries: list[dict], wanted: set[str] | None) -> Iterator[dict]:
    for entry in entries:
        if wanted and entry.get("id") not in wanted:
            continue
        yield entry
