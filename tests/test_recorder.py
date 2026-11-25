"""Tests del recorder Parquet (sin Kafka)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from src.tools.recorder import RecordBuffer

START = 1_700_000_040_000


def test_record_buffer_partitions_and_writes_parquet(tmp_path: Path):
    buffer = RecordBuffer(tmp_path, max_rows=10)
    buffer.add(
        "ticks",
        {"symbol": "EURUSD", "bid": 1.08, "ask": 1.0801, "timestamp": START},
        partition=0,
        offset=10,
    )
    buffer.add(
        "velas",
        {
            "symbol": "EURUSD",
            "inicio": START,
            "open": 1.08,
            "high": 1.0802,
            "low": 1.0798,
            "close": 1.0801,
            "num_ticks": 12,
        },
        partition=1,
        offset=3,
    )
    assert buffer.pending == 2
    written = buffer.flush()
    assert len(written) == 2
    assert buffer.pending == 0

    ticks_file = next(tmp_path.glob("topic=ticks/symbol=EURUSD/date=*/*.parquet"))
    frame = pd.read_parquet(ticks_file)
    assert len(frame) == 1
    assert frame.iloc[0]["bid"] == 1.08
    assert frame.iloc[0]["kafka_offset"] == 10
    assert "ingested_at" in frame.columns

    candles_file = next(tmp_path.glob("topic=velas/symbol=EURUSD/date=*/*.parquet"))
    assert len(pd.read_parquet(candles_file)) == 1


def test_record_buffer_does_not_duplicate_same_offset_block(tmp_path: Path):
    event = {"symbol": "EURUSD", "bid": 1.08, "ask": 1.0801, "timestamp": START}
    first = RecordBuffer(tmp_path)
    first.add("ticks", event, partition=0, offset=5)
    assert len(first.flush()) == 1

    second = RecordBuffer(tmp_path)
    second.add("ticks", event, partition=0, offset=5)
    assert second.flush() == []


def test_record_buffer_ignores_unknown_topics_and_bad_events(tmp_path: Path):
    buffer = RecordBuffer(tmp_path)
    buffer.add("orders", {"symbol": "EURUSD"}, offset=1)
    buffer.add("ticks", {"symbol": "EURUSD"}, offset=2)
    assert buffer.pending == 0
    assert buffer.flush() == []
