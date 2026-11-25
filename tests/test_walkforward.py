"""Tests del walk-forward y de las métricas exigidas."""

from __future__ import annotations

import pytest

from src.backtest.engine import ExecutionConfig, Trade
from src.backtest.metrics import compute_metrics
from src.backtest.walkforward import (
    _score,
    expand_grid,
    make_windows,
    run_walkforward,
    stability,
)
from src.common.contracts import Candle

MIN = 60_000
START = 1_700_000_040_000


def make_candles(count: int = 600) -> list[Candle]:
    candles = []
    price = 1.0800
    for index in range(count):
        # Tendencia con retrocesos para que SMA genere cruces.
        if index % 120 < 60:
            price += 0.00004
        else:
            price -= 0.00003
        candles.append(
            Candle(
                "EURUSD",
                START + index * MIN,
                price,
                price + 0.00015,
                price - 0.00015,
                price,
                20,
            )
        )
    return candles


def test_make_windows_are_contiguous_and_non_overlapping():
    windows = make_windows(1000, train_bars=400, test_bars=200, step_bars=200)
    assert len(windows) == 3
    for _train_start, train_end, test_start, test_end in windows:
        assert train_end == test_start
        assert test_end - test_start == 200
    assert windows[0][0] == 0
    assert windows[1][0] == 200


def test_expand_grid_is_deterministic_and_bounded():
    combos = expand_grid({"fast": 10}, {"fast": [5, 10], "slow": [20, 30]})
    assert len(combos) == 4
    assert {combo["fast"] for combo in combos} == {5, 10}
    with pytest.raises(ValueError):
        expand_grid({}, {"x": list(range(300))})


def test_walkforward_produces_out_of_sample_folds():
    execution = ExecutionConfig(
        initial_cash=100_000,
        units=25_000,
        spread_pips=0.8,
        slippage_pips=0.2,
        commission_per_million=20,
        risk_free_rate=0.04,
    )
    entry = {
        "id": "sma_wf",
        "type": "sma_crossover",
        "params": {"fast": 3, "slow": 8, "min_gap_pips": 0.1},
    }
    wf_cfg = {
        "train_bars": 240,
        "test_bars": 120,
        "step_bars": 120,
        "warmup_bars": 40,
        "min_trades": 1,
        "objective": "profit_factor",
        "param_grid": {"sma_crossover": {"fast": [2, 3], "slow": [8, 10]}},
    }
    result = run_walkforward(entry, "EURUSD", make_candles(), execution, wf_cfg)
    assert result.grid_size == 4
    assert len(result.folds) >= 2
    assert all(fold.test_end > fold.test_start for fold in result.folds)
    assert "net_pnl" in result.metrics
    assert result.metrics["risk_free_rate_annual"] == 0.04
    info = stability(result.folds)
    assert info["folds"] == len(result.folds)
    assert 0 <= info["positive_folds"] <= len(result.folds)


def test_metrics_expectancy_profit_factor_and_sharpe():
    day = 86_400_000
    equity = [
        (START + index * day, 100_000 + index * 100)
        for index in range(6)
    ]
    trades = [
        Trade("EURUSD", "BUY", 10_000, START, 1.0800, START + day, 1.0810, 100.0, 2.0, "signal", 10),
        Trade("EURUSD", "SELL", 10_000, START, 1.0800, START + day, 1.0810, -50.0, 2.0, "signal", 10),
        Trade("EURUSD", "BUY", 10_000, START, 1.0800, START + day, 1.0810, 300.0, 2.0, "signal", 10),
        Trade("EURUSD", "SELL", 10_000, START, 1.0800, START + day, 1.0810, -100.0, 2.0, "signal", 10),
    ]
    metrics = compute_metrics(
        equity,
        trades,
        100_000,
        bars=6,
        exposure_bars=4,
        risk_free_rate=0.04,
        min_profit_factor=1.5,
    )
    assert metrics["win_rate_pct"] == 50.0
    assert metrics["profit_factor"] == pytest.approx(400 / 150, abs=0.001)
    assert metrics["profit_factor_pass"] is True
    # P(win)*avg_win - P(loss)*|avg_loss| = 0.5*200 - 0.5*75
    assert metrics["expectancy"] == 62.5
    assert metrics["expectancy_pips"] == pytest.approx(
        (10 + 10 - 10 - 10) / 4, abs=0.01
    )
    assert metrics["sharpe"] is not None
    assert metrics["max_drawdown_pct"] <= 0


def test_profit_factor_infinite_without_losses():
    day = 86_400_000
    equity = [(START + index * day, 100_000 + index * 100) for index in range(4)]
    trades = [
        Trade("EURUSD", "BUY", 10_000, START, 1.0800, START + day, 1.0810, 120.0, 2.0, "s", 10),
        Trade("EURUSD", "BUY", 10_000, START, 1.0800, START + day, 1.0810, 80.0, 2.0, "s", 10),
    ]
    metrics = compute_metrics(equity, trades, 100_000, bars=4, exposure_bars=2)
    assert metrics["profit_factor"] is None
    assert metrics["profit_factor_infinite"] is True
    # Sin pérdidas no puede suspender el umbral: el ratio es infinito.
    assert metrics["profit_factor_pass"] is True
    assert _score(metrics, "profit_factor") > 1e8


def test_profit_factor_zero_without_trades_is_not_infinite():
    metrics = compute_metrics([(START, 100_000)], [], 100_000, 1, 0)
    assert metrics["profit_factor"] is None
    assert metrics["profit_factor_infinite"] is False
    assert metrics["profit_factor_pass"] is None
    assert _score(metrics, "profit_factor") == 0.0
