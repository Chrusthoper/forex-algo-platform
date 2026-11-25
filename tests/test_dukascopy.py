"""Tests de decodificación de ficheros .bi5 de Dukascopy (sin red)."""

from __future__ import annotations

import lzma
import struct
from datetime import UTC, datetime

from src.ingestor.dukascopy import (
    CANDLE_RECORD,
    RECORD,
    candle_url,
    decode_candles,
    decode_ticks,
    point_scale,
)

DAY = datetime(2026, 10, 24, tzinfo=UTC)
HOUR = datetime(2026, 10, 24, 10, tzinfo=UTC)


def test_point_scale():
    assert point_scale("EURUSD") == 1e5
    assert point_scale("usdjpy") == 1e3


def test_candle_url_month_is_zero_indexed():
    url = candle_url("eurusd", DAY)
    assert "/EURUSD/2026/09/24/BID_candles_min_1.bi5" in url


def test_decode_candles_ohlc_order():
    raw = b"".join(
        [
            CANDLE_RECORD.pack(0, 109_078, 109_085, 109_072, 109_087, 231.0),
            CANDLE_RECORD.pack(60, 109_084, 109_071, 109_065, 109_084, 109.0),
        ]
    )
    candles = decode_candles(lzma.compress(raw), "EURUSD", DAY)
    assert len(candles) == 2
    first = candles[0]
    assert first.open == 1.09078
    assert first.close == 1.09085
    assert first.low == 1.09072
    assert first.high == 1.09087
    assert first.inicio == int(DAY.timestamp() * 1000)
    assert candles[1].inicio == first.inicio + 60_000
    assert first.num_ticks == 231


def test_decode_candles_skips_incoherent_rows():
    raw = CANDLE_RECORD.pack(0, 109_078, 109_085, 109_090, 109_087, 10.0)
    assert decode_candles(lzma.compress(raw), "EURUSD", DAY) == []


def test_decode_ticks_bid_ask():
    raw = RECORD.pack(125, 108_512, 108_500, 1.0, 2.0)
    ticks = decode_ticks(lzma.compress(raw), "EURUSD", HOUR)
    assert len(ticks) == 1
    tick = ticks[0]
    assert tick.bid == 1.085
    assert tick.ask == 1.08512
    assert tick.timestamp == int(HOUR.timestamp() * 1000) + 125


def test_decode_ticks_skips_crossed_market():
    raw = struct.pack(">IIIff", 0, 108_500, 108_510, 1.0, 1.0)
    assert decode_ticks(lzma.compress(raw), "EURUSD", HOUR) == []
