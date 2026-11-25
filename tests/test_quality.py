"""Tests del control de calidad de datos."""

from __future__ import annotations

from pathlib import Path

from src.backtest.data import load_candles, prepare_candles, resolve_path
from src.backtest.quality import check_candles, check_ticks
from src.common.contracts import Candle, Tick

MIN = 60_000
START = 1_700_000_040_000  # martes 2023-11-14 22:14 UTC (mercado abierto)


def candle(index: int, close: float = 1.0800, flat: bool = False) -> Candle:
    high = close if flat else close + 0.0002
    low = close if flat else close - 0.0002
    return Candle("EURUSD", START + index * MIN, close, high, low, close, 10)


def test_valid_candles_pass():
    report = check_candles([candle(index) for index in range(30)], "EURUSD")
    assert report.ok
    assert report.rows == 30
    assert report.stats["coverage_ratio"] == 1.0


def test_duplicates_and_unordered_are_errors():
    candles = [candle(0), candle(2), candle(1), candle(2)]
    report = check_candles(candles, "EURUSD")
    codes = {issue.code for issue in report.errors}
    assert "duplicate_timestamps" in codes
    assert "unordered" in codes
    assert not report.ok


def test_unexpected_gap_is_reported():
    candles = [candle(0), candle(1), candle(11)]
    report = check_candles(candles, "EURUSD", max_gap_minutes=5)
    issue = next(issue for issue in report.issues if issue.code == "unexpected_gaps")
    assert issue.count == 1
    assert report.stats["unexpected_missing_minutes"] == 9


def test_flat_candles_warn_but_do_not_abort():
    report = check_candles([candle(index, flat=True) for index in range(20)], "EURUSD")
    assert report.ok
    assert report.stats["flat_ratio"] == 1.0
    assert report.stats["longest_flat_run"] == 20
    assert any(issue.code == "frozen_prices" for issue in report.warnings)


def test_ticks_detect_duplicates_and_spread():
    tick = Tick("EURUSD", 1.0800, 1.0801, START)
    ticks = [tick, tick, Tick("EURUSD", 1.0801, 1.0802, START + 1000)]
    report = check_ticks(ticks, "EURUSD")
    assert report.ok  # duplicado exacto es aviso, no error
    assert report.stats["spread_pips_median"] == 1.0
    assert any(issue.code == "duplicate_ticks" for issue in report.warnings)


def test_loader_reports_invalid_ohlc_rows(tmp_path: Path):
    path = tmp_path / "bad.csv"
    path.write_text(
        "symbol,inicio,open,high,low,close,num_ticks\n"
        f"EURUSD,{START},1.0800,1.0801,1.0799,1.0800,10\n"
        f"EURUSD,{START + MIN},1.0800,1.0790,1.0795,1.0800,10\n",
        encoding="utf-8",
    )
    candles = load_candles(str(path), "EURUSD")
    assert len(candles) == 1


def test_loader_applies_price_basis_offset(tmp_path: Path):
    path = tmp_path / "ok.csv"
    path.write_text(
        "symbol,inicio,open,high,low,close,num_ticks\n"
        f"EURUSD,{START},1.0800,1.0802,1.0798,1.0801,10\n",
        encoding="utf-8",
    )
    dataset = prepare_candles(str(path), "candles", "EURUSD", price_offset_pips=0.4)
    assert round(dataset.candles[0].open, 5) == 1.08004
    assert dataset.price_offset_pips == 0.4
    assert dataset.report.ok


def test_symbol_path_template(tmp_path: Path):
    assert resolve_path(str(tmp_path / "{symbol}_1m.csv"), "eurusd").endswith("EURUSD_1m.csv")
    assert resolve_path("data/fijo.csv", "EURUSD") == "data/fijo.csv"


def test_loader_normalizes_iso_and_seconds(tmp_path: Path):
    path = tmp_path / "iso.csv"
    path.write_text(
        "symbol,inicio,open,high,low,close,num_ticks\n"
        "EURUSD,2023-11-14T22:14:00Z,1.0800,1.0802,1.0798,1.0801,10\n"
        f"EURUSD,{START // 1000 + 60},1.0801,1.0803,1.0799,1.0802,10\n",
        encoding="utf-8",
    )
    candles = load_candles(str(path), "EURUSD")
    assert len(candles) == 2
    assert candles[0].inicio == START
    assert candles[1].inicio == START + MIN
