import json

from src.algorithms.sma_crossover import SmaCrossover
from src.backtest.engine import BacktestEngine, ExecutionConfig
from src.backtest.metrics import compute_metrics
from src.backtest.report import write_results
from src.common.contracts import Candle

MIN = 60_000
START = 1_700_000_040_000


def make_candles(closes: list[float]) -> list[Candle]:
    candles = []
    for index, close in enumerate(closes):
        candles.append(
            Candle(
                "EURUSD",
                START + index * MIN,
                close,
                close + 0.0002,
                close - 0.0002,
                close,
                20,
            )
        )
    return candles


def trending_closes() -> list[float]:
    flat = [1.0800] * 20
    up = [1.0800 + index * 0.0001 for index in range(1, 81)]
    down = [1.0880 - index * 0.0001 for index in range(1, 81)]
    return flat + up + down


def test_backtest_generates_trades_and_metrics():
    algo = SmaCrossover("sma_bt", ["EURUSD"], {"fast": 3, "slow": 5})
    config = ExecutionConfig(
        initial_cash=100_000,
        units=25_000,
        spread_pips=0.8,
        slippage_pips=0.2,
        commission_per_million=20,
    )
    result = BacktestEngine(algo, "EURUSD", make_candles(trending_closes()), config).run()
    assert result.metrics["trades"] >= 2
    assert result.metrics["net_pnl"] > 0
    assert result.metrics["end_equity"] > 100_000
    assert result.equity
    assert all(trade.commission > 0 for trade in result.trades)


def test_metrics_with_flat_equity():
    metrics = compute_metrics([(START, 100_000), (START + MIN, 100_000)], [], 100_000, 2, 0)
    assert metrics["net_pnl"] == 0
    assert metrics["trades"] == 0
    assert metrics["max_drawdown_pct"] == 0


def test_report_files(tmp_path):
    algo = SmaCrossover("sma_bt", ["EURUSD"], {"fast": 3, "slow": 5})
    config = ExecutionConfig()
    result = BacktestEngine(algo, "EURUSD", make_candles(trending_closes()), config).run()
    directory = write_results(result, tmp_path, make_chart=False)
    assert (directory / "metrics.json").exists()
    assert (directory / "trades.csv").exists()
    assert (directory / "equity.csv").exists()
    assert (directory / "report.md").exists()
    payload = json.loads((directory / "metrics.json").read_text())
    assert "net_pnl" in payload
