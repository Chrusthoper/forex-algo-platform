import json

import pytest

from src.common.contracts import (
    Candle,
    Signal,
    Tick,
    normalize_symbol,
    parse_event,
    signal_key,
)
from src.common.timeutil import iso_to_ms, ms_to_iso, parse_timestamp


def test_normalize_symbol_variants():
    assert normalize_symbol(" eur/usd ") == "EURUSD"
    assert normalize_symbol("gbp-usd") == "GBPUSD"
    assert normalize_symbol("eur_usd") == "EURUSD"
    with pytest.raises(ValueError):
        normalize_symbol("EURO")


def test_tick_roundtrip_and_mid():
    tick = Tick(symbol="eur/usd", bid=1.0849, ask=1.0851, timestamp=1_700_000_000_000)
    assert tick.symbol == "EURUSD"
    assert tick.mid == pytest.approx(1.0850)
    assert tick.spread_pips == pytest.approx(2.0)
    assert Tick.from_json(tick.to_json()) == tick
    payload = json.loads(tick.to_json())
    assert set(payload) == {"symbol", "bid", "ask", "timestamp"}


def test_tick_rejects_crossed_market():
    with pytest.raises(ValueError):
        Tick(symbol="EURUSD", bid=1.09, ask=1.08, timestamp=1_700_000_000_000)


def test_candle_validation_and_fin():
    candle = Candle("EURUSD", 1_700_000_040_000, 1.08, 1.081, 1.079, 1.0805, 12)
    assert candle.fin == candle.inicio + 60_000
    with pytest.raises(ValueError):
        Candle("EURUSD", 1_700_000_040_000, 1.08, 1.07, 1.075, 1.0805, 12)


def test_signal_contract_and_key():
    signal = Signal("sma_1", "eurusd", "buy", 1.085, 1_700_000_000_000)
    assert signal.signal == "BUY"
    assert signal_key(signal) == signal_key(Signal.from_json(signal.to_json()))
    with pytest.raises(ValueError):
        Signal("sma_1", "EURUSD", "HOLD", 1.085, 1_700_000_000_000)


def test_parse_event_dispatch():
    tick = Tick("EURUSD", 1.08, 1.081, 1_700_000_000_000)
    parsed = parse_event("ticks", tick.to_dict())
    assert isinstance(parsed, Tick)


def test_timestamp_parsing():
    assert parse_timestamp(1_700_000_000) == 1_700_000_000_000
    iso = ms_to_iso(1_700_000_000_000)
    assert iso.endswith("Z")
    assert iso_to_ms(iso) == 1_700_000_000_000
    assert parse_timestamp(iso) == 1_700_000_000_000
    with pytest.raises(ValueError):
        parse_timestamp("no-es-fecha")
