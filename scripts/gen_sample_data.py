#!/usr/bin/env python3
"""Genera datos sinteticos reproducibles para demo y backtesting.

Salidas (por defecto en data/):
  - sample_candles.csv: velas de 1 minuto para EURUSD y GBPUSD
  - sample_ticks.csv:   ticks (bid/ask) de los ultimos dias

Los CSV estan en .gitignore: se regeneran con `make data`.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

BASE_PRICES = {"EURUSD": 1.0850, "GBPUSD": 1.2700}
BASE_VOL = {"EURUSD": 0.00012, "GBPUSD": 0.00015}
PIP = {"EURUSD": 0.0001, "GBPUSD": 0.0001}


def generate_candles(symbol: str, days: int, seed: int) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    end = pd.Timestamp.now(tz="UTC").floor("min")
    start = end - pd.Timedelta(days=days)
    timestamps = pd.bdate_range(start=start, end=end, freq="min", tz="UTC")
    n = len(timestamps)
    if n < 100:
        raise RuntimeError("rango demasiado corto para generar velas")

    base = BASE_PRICES.get(symbol, 1.0)
    vol = BASE_VOL.get(symbol, 0.00012) * (1.0 + 0.6 * np.sin(np.arange(n) / 3000.0))
    regimes = rng.normal(0.0, 0.00001, n // 240 + 1)
    drift = np.repeat(regimes, 240)[:n]

    price = np.empty(n)
    price[0] = base
    for index in range(1, n):
        price[index] = (
            price[index - 1]
            + 0.0002 * (base - price[index - 1])
            + drift[index]
            + vol[index] * rng.normal()
        )

    open_ = np.concatenate([[base], price[:-1]])
    close = price
    high = np.maximum(open_, close) + np.abs(rng.normal(0.0, vol * 0.7))
    low = np.minimum(open_, close) - np.abs(rng.normal(0.0, vol * 0.7))
    low = np.maximum(low, 0.0001)

    frame = pd.DataFrame(
        {
            "symbol": symbol,
            "inicio": (timestamps.astype("int64") // 1_000_000).astype("int64"),
            "open": np.round(open_, 5),
            "high": np.round(high, 5),
            "low": np.round(low, 5),
            "close": np.round(close, 5),
            "num_ticks": rng.integers(15, 90, n),
        }
    )
    # Consistencia OHLC tras el redondeo.
    frame["high"] = frame[["open", "high", "low", "close"]].max(axis=1)
    frame["low"] = frame[["open", "high", "low", "close"]].min(axis=1)
    return frame


def generate_ticks(candles: pd.DataFrame, symbol: str, tick_days: int, hz: float, seed: int) -> pd.DataFrame:
    rng = np.random.default_rng(seed + 7)
    last = candles["inicio"].max()
    cutoff = last - int(tick_days * 86_400_000)
    frame = candles[candles["inicio"] >= cutoff].reset_index(drop=True)
    if frame.empty:
        return pd.DataFrame(columns=["symbol", "bid", "ask", "timestamp"])

    per_minute = max(1, int(60 * hz))
    frac = (np.arange(per_minute) + 0.5) / per_minute
    open_ = frame["open"].to_numpy()[:, None]
    close = frame["close"].to_numpy()[:, None]
    minute_vol = (frame["high"] - frame["low"]).to_numpy()[:, None] * 0.25
    mid = open_ + (close - open_) * frac[None, :] + rng.normal(0.0, minute_vol, (len(frame), per_minute))

    spread = (0.6 + rng.random((len(frame), per_minute)) * 0.6) * PIP.get(symbol, 0.0001)
    bid = mid - spread / 2.0
    ask = mid + spread / 2.0
    inicio = frame["inicio"].to_numpy()[:, None]
    offsets = (np.arange(per_minute) * (1000.0 / hz)).astype("int64")[None, :]
    timestamps = inicio + offsets

    return pd.DataFrame(
        {
            "symbol": symbol,
            "bid": np.round(bid.ravel(), 5),
            "ask": np.round(ask.ravel(), 5),
            "timestamp": timestamps.ravel(),
        }
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Genera datos sinteticos FX")
    parser.add_argument("--out-dir", default="data")
    parser.add_argument("--symbols", default="EURUSD,GBPUSD")
    parser.add_argument("--days", type=int, default=60)
    parser.add_argument("--tick-days", type=int, default=2)
    parser.add_argument("--tick-hz", type=float, default=0.5)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]

    candle_frames = []
    tick_frames = []
    for index, symbol in enumerate(symbols):
        candles = generate_candles(symbol, args.days, args.seed + index)
        candle_frames.append(candles)
        print(f"{symbol}: {len(candles)} velas")
        if args.tick_days > 0:
            ticks = generate_ticks(candles, symbol, args.tick_days, args.tick_hz, args.seed + index)
            tick_frames.append(ticks)
            print(f"{symbol}: {len(ticks)} ticks")

    candles_all = pd.concat(candle_frames, ignore_index=True).sort_values(["symbol", "inicio"])
    candles_path = out / "sample_candles.csv"
    candles_all.to_csv(candles_path, index=False)
    print(f"escrito {candles_path} ({len(candles_all)} filas)")

    if tick_frames:
        ticks_all = pd.concat(tick_frames, ignore_index=True).sort_values("timestamp")
        ticks_path = out / "sample_ticks.csv"
        ticks_all.to_csv(ticks_path, index=False)
        print(f"escrito {ticks_path} ({len(ticks_all)} filas)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
