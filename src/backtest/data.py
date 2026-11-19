"""Carga de datos historicos para backtesting."""

from __future__ import annotations

import logging

import pandas as pd

from src.common.candles import aggregate_candles
from src.common.contracts import Candle, Tick, normalize_symbol

logger = logging.getLogger(__name__)


def load_ticks(path: str, symbol: str | None = None) -> list[Tick]:
    frame = pd.read_csv(path)
    required = {"symbol", "bid", "ask", "timestamp"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"{path}: faltan columnas {sorted(missing)}")
    frame["symbol"] = frame["symbol"].astype(str).str.upper().str.replace("/", "", regex=False)
    if symbol:
        frame = frame[frame["symbol"] == normalize_symbol(symbol)]
    if frame.empty:
        raise ValueError(f"{path}: no hay ticks para symbol={symbol}")
    frame = frame.sort_values("timestamp")
    ticks = [
        Tick(
            symbol=row.symbol,
            bid=float(row.bid),
            ask=float(row.ask),
            timestamp=int(row.timestamp),
        )
        for row in frame.itertuples(index=False)
    ]
    logger.info("cargados %s ticks de %s (%s)", len(ticks), path, symbol or "todos")
    return ticks


def load_candles(path: str, symbol: str | None = None) -> list[Candle]:
    frame = pd.read_csv(path)
    required = {"symbol", "open", "high", "low", "close"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"{path}: faltan columnas {sorted(missing)}")
    time_column = "inicio" if "inicio" in frame.columns else "timestamp"
    if time_column not in frame.columns:
        raise ValueError(f"{path}: falta columna inicio/timestamp")
    frame["symbol"] = frame["symbol"].astype(str).str.upper().str.replace("/", "", regex=False)
    if symbol:
        frame = frame[frame["symbol"] == normalize_symbol(symbol)]
    if frame.empty:
        raise ValueError(f"{path}: no hay velas para symbol={symbol}")
    frame = frame.sort_values(time_column)
    candles = [
        Candle(
            symbol=row.symbol,
            inicio=int(getattr(row, time_column)),
            open=float(row.open),
            high=float(row.high),
            low=float(row.low),
            close=float(row.close),
            num_ticks=int(getattr(row, "num_ticks", 1)),
        )
        for row in frame.itertuples(index=False)
    ]
    logger.info("cargadas %s velas de %s (%s)", len(candles), path, symbol or "todos")
    return candles


def prepare_candles(path: str, data_format: str, symbol: str) -> list[Candle]:
    if data_format == "ticks":
        return aggregate_candles(load_ticks(path, symbol), symbol)
    if data_format == "candles":
        return load_candles(path, symbol)
    raise ValueError(f"formato desconocido: {data_format} (candles|ticks)")
