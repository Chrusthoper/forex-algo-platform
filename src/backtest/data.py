"""Carga de datos históricos para backtesting, con control de calidad.

Acepta CSV de velas o de ticks. La ruta puede contener ``{symbol}`` para usar un
fichero por símbolo, por ejemplo::

    data/real/candles/{symbol}_1m.csv

Todas las rutas y timestamps son UTC (epoch ms en los CSV).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

import pandas as pd

from src.backtest.quality import QualityReport, check_candles, check_ticks
from src.common.candles import aggregate_candles
from src.common.contracts import Candle, Tick, normalize_symbol, pip_size
from src.common.timeutil import parse_timestamp

logger = logging.getLogger(__name__)


@dataclass
class CandleDataset:
    """Velas listas para el motor + informe de calidad del dato original."""

    candles: list[Candle]
    report: QualityReport
    path: str
    symbol: str
    price_offset_pips: float = 0.0
    extra: dict = field(default_factory=dict)


def resolve_path(path: str, symbol: str) -> str:
    """Expande ``{symbol}`` en la ruta; deja la ruta intacta si no lo contiene."""
    if "{symbol}" not in path:
        return path
    return path.format(symbol=normalize_symbol(symbol))


def _read_frame(path: str, required: set[str]) -> pd.DataFrame:
    try:
        frame = pd.read_csv(path)
    except FileNotFoundError as exc:
        raise FileNotFoundError(
            f"{path}: no existe. Genera datos reales con `make data-real` "
            "o sintéticos con `make data`."
        ) from exc
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"{path}: faltan columnas {sorted(missing)}")
    return frame


def load_ticks(
    path: str,
    symbol: str | None = None,
    report: QualityReport | None = None,
) -> list[Tick]:
    frame = _read_frame(path, {"symbol", "bid", "ask", "timestamp"})
    frame["symbol"] = frame["symbol"].astype(str).str.upper().str.replace("/", "", regex=False)
    if symbol:
        frame = frame[frame["symbol"] == normalize_symbol(symbol)]
    if frame.empty:
        raise ValueError(f"{path}: no hay ticks para symbol={symbol}")

    ticks: list[Tick] = []
    invalid = 0
    first_error: str | None = None
    for row in frame.itertuples(index=False):
        try:
            ticks.append(
                Tick(
                    symbol=row.symbol,
                    bid=float(row.bid),
                    ask=float(row.ask),
                    timestamp=parse_timestamp(row.timestamp),
                )
            )
        except (ValueError, TypeError) as exc:
            invalid += 1
            first_error = first_error or str(exc)

    target = report if report is not None else QualityReport("ticks", symbol or "ALL")
    if invalid:
        target.add(
            "error",
            "invalid_tick_rows",
            f"filas de tick inválidas: {first_error}",
            invalid,
        )
    target.rows += len(ticks)
    if ticks:
        target.first = ticks[0].timestamp if target.first is None else target.first
        target.last = ticks[-1].timestamp
    logger.info("cargados %s ticks de %s (%s)", len(ticks), path, symbol or "todos")
    return ticks


def load_candles(
    path: str,
    symbol: str | None = None,
    price_offset_pips: float = 0.0,
    report: QualityReport | None = None,
) -> list[Candle]:
    frame = _read_frame(path, {"symbol", "open", "high", "low", "close"})
    time_column = "inicio" if "inicio" in frame.columns else "timestamp"
    if time_column not in frame.columns:
        raise ValueError(f"{path}: falta columna inicio/timestamp")
    frame["symbol"] = frame["symbol"].astype(str).str.upper().str.replace("/", "", regex=False)
    if symbol:
        frame = frame[frame["symbol"] == normalize_symbol(symbol)]
    if frame.empty:
        raise ValueError(f"{path}: no hay velas para symbol={symbol}")

    raw: list[Candle] = []
    invalid = 0
    first_error: str | None = None
    for row in frame.itertuples(index=False):
        try:
            raw.append(
                Candle(
                    symbol=row.symbol,
                    inicio=parse_timestamp(getattr(row, time_column)),
                    open=float(row.open),
                    high=float(row.high),
                    low=float(row.low),
                    close=float(row.close),
                    num_ticks=int(getattr(row, "num_ticks", 1)),
                )
            )
        except (ValueError, TypeError) as exc:
            invalid += 1
            first_error = first_error or str(exc)

    target = report if report is not None else QualityReport("candles", symbol or "ALL")
    if invalid:
        target.add(
            "error",
            "invalid_candle_rows",
            f"filas de vela inválidas: {first_error}",
            invalid,
        )

    # Se valida el orden original antes de ordenar (el contrato exige orden estricto).
    quality = check_candles(raw, normalize_symbol(symbol or (raw[0].symbol if raw else "ALL")))
    for issue in quality.issues:
        target.add(issue.level, issue.code, issue.message, issue.count)
    target.rows += quality.rows
    target.first = quality.first
    target.last = quality.last
    target.stats.update(quality.stats)

    ordered = sorted(raw, key=lambda candle: candle.inicio)
    if price_offset_pips:
        offset = price_offset_pips * pip_size(ordered[0].symbol) if ordered else 0.0
        if offset:
            ordered = [
                Candle(
                    symbol=candle.symbol,
                    inicio=candle.inicio,
                    open=candle.open + offset,
                    high=candle.high + offset,
                    low=candle.low + offset,
                    close=candle.close + offset,
                    num_ticks=candle.num_ticks,
                )
                for candle in ordered
            ]
    logger.info(
        "cargadas %s velas de %s (%s, offset=%.2f pips)",
        len(ordered),
        path,
        symbol or "todos",
        price_offset_pips,
    )
    return ordered


def prepare_candles(
    path: str,
    data_format: str,
    symbol: str,
    price_offset_pips: float = 0.0,
) -> CandleDataset:
    """Carga un dataset y devuelve velas + informe de calidad."""
    symbol = normalize_symbol(symbol)
    resolved = resolve_path(path, symbol)
    report = QualityReport("candles", symbol)

    if data_format == "ticks":
        ticks = load_ticks(resolved, symbol, report)
        tick_report = check_ticks(ticks, symbol)
        for issue in tick_report.issues:
            report.add(issue.level, issue.code, issue.message, issue.count)
        report.stats.update(tick_report.stats)
        report.kind = "ticks"
        candles = aggregate_candles(ticks, symbol)
        candle_report = check_candles(candles, symbol)
        for issue in candle_report.issues:
            report.add(issue.level, issue.code, issue.message, issue.count)
        report.stats.update(
            {f"candle_{key}": value for key, value in candle_report.stats.items()}
        )
    elif data_format == "candles":
        candles = load_candles(resolved, symbol, price_offset_pips, report)
    else:
        raise ValueError(f"formato desconocido: {data_format} (candles|ticks)")

    return CandleDataset(
        candles=candles,
        report=report,
        path=resolved,
        symbol=symbol,
        price_offset_pips=price_offset_pips,
    )
