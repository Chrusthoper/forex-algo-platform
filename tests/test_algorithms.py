from src.algorithms.bollinger_breakout import BollingerBreakout
from src.algorithms.rsi_reversion import RsiReversion
from src.algorithms.sma_crossover import SmaCrossover
from src.algorithms.tick_momentum import TickMomentum
from src.common.contracts import Candle, Tick

MIN = 60_000
START = 1_700_000_040_000


def candle(index: int, close: float) -> Candle:
    return Candle(
        "EURUSD",
        START + index * MIN,
        close,
        close + 0.0001,
        close - 0.0001,
        close,
        10,
    )


def test_sma_crossover_buy():
    algo = SmaCrossover("sma", ["EURUSD"], {"fast": 2, "slow": 3})
    signals = []
    for index, close in enumerate([1.0, 1.0, 1.0, 1.01]):
        signals.extend(algo.on_candle(candle(index, close)))
    assert len(signals) == 1
    assert signals[0].signal == "BUY"
    assert signals[0].id_algoritmo == "sma"


def test_sma_crossover_sell():
    algo = SmaCrossover("sma", ["EURUSD"], {"fast": 2, "slow": 3})
    signals = []
    for index, close in enumerate([1.0, 1.0, 1.0, 0.99]):
        signals.extend(algo.on_candle(candle(index, close)))
    assert len(signals) == 1
    assert signals[0].signal == "SELL"


def test_rsi_cross_above_oversold():
    algo = RsiReversion("rsi", ["EURUSD"], {"period": 2, "oversold": 30, "overbought": 70})
    signals = []
    for index, close in enumerate([1.0, 0.99, 0.98, 0.99]):
        signals.extend(algo.on_candle(candle(index, close)))
    assert len(signals) == 1
    assert signals[0].signal == "BUY"


def test_bollinger_breakout():
    algo = BollingerBreakout("boll", ["EURUSD"], {"window": 3, "num_std": 1.0})
    signals = []
    for index, close in enumerate([1.0, 1.0, 1.0, 1.01]):
        signals.extend(algo.on_candle(candle(index, close)))
    assert len(signals) == 1
    assert signals[0].signal == "BUY"


def test_tick_momentum_buy():
    algo = TickMomentum(
        "mom",
        ["EURUSD"],
        {"window_ticks": 5, "min_ticks": 3, "threshold_pips": 1.0, "max_spread_pips": 2.5},
    )
    prices = [1.0850, 1.08505, 1.08510]
    signals = []
    for index, mid in enumerate(prices):
        tick = Tick("EURUSD", mid - 0.00005, mid + 0.00005, START + index * 1000)
        signals.extend(algo.on_tick(tick))
    assert len(signals) == 1
    assert signals[0].signal == "BUY"


def test_tick_momentum_respects_spread():
    algo = TickMomentum(
        "mom",
        ["EURUSD"],
        {"window_ticks": 5, "min_ticks": 3, "threshold_pips": 1.0, "max_spread_pips": 2.0},
    )
    signals = []
    for index, mid in enumerate([1.0850, 1.08505, 1.08510]):
        tick = Tick("EURUSD", mid - 0.0003, mid + 0.0003, START + index * 1000)
        signals.extend(algo.on_tick(tick))
    assert signals == []
