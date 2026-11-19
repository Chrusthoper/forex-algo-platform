from src.common.candles import CandleBuilder, aggregate_candles
from src.common.contracts import Tick

MIN = 60_000
BASE = 1_700_000_040_000  # alineado al minuto


def tick(offset_ms: int, mid: float, symbol: str = "EURUSD") -> Tick:
    return Tick(symbol, mid - 0.00005, mid + 0.00005, BASE + offset_ms)


def test_aggregate_two_candles():
    candles = aggregate_candles(
        [
            tick(0, 1.0800),
            tick(30_000, 1.0802),
            tick(59_999, 1.0799),
            tick(60_000, 1.0805),
        ]
    )
    assert len(candles) == 2
    first = candles[0]
    assert first.inicio == BASE
    assert first.open == 1.0800
    assert first.high == 1.0802
    assert first.low == 1.0799
    assert first.close == 1.0799
    assert first.num_ticks == 3
    assert candles[1].open == 1.0805


def test_late_tick_is_ignored():
    builder = CandleBuilder("EURUSD")
    assert builder.add(tick(0, 1.08)) is None
    candle = builder.add(tick(60_000, 1.081))
    assert candle is not None
    assert builder.add(tick(30_000, 1.09)) is None
    flushed = builder.flush()
    assert flushed is not None
    assert flushed.num_ticks == 1


def test_flush_empty_returns_none():
    assert CandleBuilder("EURUSD").flush() is None


def test_symbol_mismatch():
    builder = CandleBuilder("EURUSD")
    try:
        builder.add(tick(0, 1.08, symbol="GBPUSD"))
    except ValueError:
        return
    raise AssertionError("se esperaba ValueError")
