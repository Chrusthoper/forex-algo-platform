#!/usr/bin/env python3
"""Descarga datos reales de Dukascopy y genera los CSV del backtest.

Modos:

    candles  velas BID de 1 minuto (un fichero por día; rápido y suficiente
             para backtesting de periodos largos)
    ticks    ticks bid/ask reales de las últimas horas (replay y simulación
             exacta de stop-loss/take-profit y spread)
    both     ambas cosas (recomendado para la entrega)

Salidas (por defecto en data/real/):

    candles/EURUSD_1m.csv        velas reales de 1 minuto
    candles/GBPUSD_1m.csv
    ticks/EURUSD_recent.csv      ticks reales recientes (replay)
    ticks/GBPUSD_recent.csv
    ticks_recent.csv             ambos símbolos, ordenados por timestamp
    metadata.json                rango, conteos, spread y calidad del dato

Los CSV están en .gitignore: se regeneran con `make data-real`.

Ejemplos:

    python scripts/fetch_real_data.py --mode both --days 30 --replay-hours 24
    python scripts/fetch_real_data.py --mode candles --days 60 --workers 2
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd

from src.backtest.quality import check_candles, check_ticks
from src.common.candles import CandleBuilder
from src.common.contracts import Candle, Tick
from src.ingestor.dukascopy import download_candles, download_range


def iso_utc(value: str) -> datetime:
    text = value.strip().replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def candles_to_frame(candles: list[Candle]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "symbol": candle.symbol,
                "inicio": candle.inicio,
                "open": candle.open,
                "high": candle.high,
                "low": candle.low,
                "close": candle.close,
                "num_ticks": candle.num_ticks,
            }
            for candle in candles
        ]
    )


def ticks_to_frame(ticks: list[Tick]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "symbol": tick.symbol,
                "bid": tick.bid,
                "ask": tick.ask,
                "timestamp": tick.timestamp,
            }
            for tick in ticks
        ]
    )


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Descarga datos reales de Dukascopy")
    parser.add_argument("--mode", choices=["candles", "ticks", "both"], default="both")
    parser.add_argument("--symbols", default="EURUSD,GBPUSD")
    parser.add_argument("--days", type=int, default=15, help="días de velas hacia atrás")
    parser.add_argument("--end", default=None, help="fin ISO-8601 (por defecto ayer UTC)")
    parser.add_argument("--replay-hours", type=int, default=6, help="horas de ticks")
    parser.add_argument("--out", default="data/real")
    parser.add_argument("--cache", default=None, help="caché .bi5 (por defecto OUT/raw)")
    parser.add_argument("--workers", type=int, default=2, help="descargas concurrentes")
    parser.add_argument("--timeout", type=float, default=120.0, help="timeout por petición")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="sale con código 1 si la calidad contiene errores",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    now = datetime.now(tz=UTC)
    end = iso_utc(args.end) if args.end else (now - timedelta(days=1)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    candles_start = (end - timedelta(days=args.days - 1)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    ticks_end = iso_utc(args.end) if args.end else now
    ticks_start = ticks_end - timedelta(hours=args.replay_hours)

    out = Path(args.out)
    (out / "candles").mkdir(parents=True, exist_ok=True)
    (out / "ticks").mkdir(parents=True, exist_ok=True)
    cache = Path(args.cache) if args.cache else out / "raw"

    print(f"modo: {args.mode}")
    print(f"velas: {candles_start.isoformat()} -> {end.isoformat()} (UTC)")
    print(f"ticks: {ticks_start.isoformat()} -> {ticks_end.isoformat()} (UTC)")
    print(f"símbolos: {symbols} | caché: {cache}")

    metadata_path = out / "metadata.json"
    previous: dict = {}
    if metadata_path.exists():
        try:
            previous = json.loads(metadata_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            previous = {}
    previous_symbols = previous.get("symbols", {}) if isinstance(previous, dict) else {}
    previous_quality = []
    if isinstance(previous, dict):
        previous_quality = previous.get("quality", {}).get("datasets", [])

    metadata: dict = {
        "source": "Dukascopy datafeed (datos reales)",
        "generated_at": now.isoformat(),
        "mode": args.mode,
        "candles_range": {
            "start": candles_start.isoformat(),
            "end": end.isoformat(),
        },
        "ticks_range": {
            "start": ticks_start.isoformat(),
            "end": ticks_end.isoformat(),
        },
        "price_basis": "bid (velas) / bid-ask (ticks)",
        "timezone": "UTC",
        "symbols": {},
    }

    quality_reports = []
    all_recent: list[Tick] = []

    for symbol in symbols:
        # Conserva lo descargado en ejecuciones anteriores (p.ej. velas al
        # ejecutar solo el modo ticks).
        info: dict = dict(previous_symbols.get(symbol, {}))

        if args.mode in {"candles", "both"}:
            print(f"\n[{symbol}] descargando velas de 1 minuto...", flush=True)
            def progress(day, rows, symbol=symbol):
                print(f"  {symbol} {day:%Y-%m-%d}: {len(rows):4d} velas", flush=True)
            candles = download_candles(
                symbol,
                candles_start,
                end,
                cache_dir=cache / "candles",
                workers=args.workers,
                timeout=args.timeout,
                progress=progress,
            )
            report = check_candles(candles, symbol)
            candles_path = out / "candles" / f"{symbol}_1m.csv"
            if candles:
                candles_to_frame(candles).to_csv(candles_path, index=False)
            quality_reports.append(report)
            info["candles"] = {
                "rows": len(candles),
                "first": report.first,
                "last": report.last,
                "csv": str(candles_path),
                "quality": report.to_dict(),
            }
            print(
                f"[{symbol}] {len(candles)} velas reales -> {candles_path} "
                f"({report.summary()})",
                flush=True,
            )

        if args.mode in {"ticks", "both"}:
            print(f"\n[{symbol}] descargando ticks bid/ask...", flush=True)
            hours_with_data = 0
            total = [0]

            def _progress(hour, ticks, symbol=symbol, total=total):
                nonlocal hours_with_data
                if ticks:
                    hours_with_data += 1
                total[0] += len(ticks)
                print(
                    f"  {symbol} {hour:%Y-%m-%d %H}h: {len(ticks):5d} ticks | "
                    f"acumulado {total[0]}",
                    flush=True,
                )

            recent = download_range(
                symbol,
                ticks_start,
                ticks_end,
                cache_dir=cache / "ticks",
                workers=args.workers,
                timeout=args.timeout,
                progress=_progress,
            )
            builder = CandleBuilder(symbol)
            tick_candles: list[Candle] = []
            for tick in recent:
                candle = builder.add(tick)
                if candle is not None:
                    tick_candles.append(candle)
            last = builder.flush()
            if last is not None:
                tick_candles.append(last)

            tick_report = check_ticks(recent, symbol)
            quality_reports.append(tick_report)
            ticks_path = out / "ticks" / f"{symbol}_recent.csv"
            if recent:
                ticks_to_frame(recent).to_csv(ticks_path, index=False)
            info["ticks"] = {
                "rows": len(recent),
                "hours_with_data": hours_with_data,
                "csv": str(ticks_path),
                "aggregated_candles": len(tick_candles),
                "spread_pips_median": tick_report.stats.get("spread_pips_median"),
                "spread_pips_p95": tick_report.stats.get("spread_pips_p95"),
                "quality": tick_report.to_dict(),
            }
            all_recent.extend(recent)
            print(
                f"[{symbol}] {len(recent)} ticks reales, "
                f"{len(tick_candles)} velas agregadas -> {ticks_path}",
                flush=True,
            )

        metadata["symbols"][symbol] = info

    if all_recent:
        all_recent.sort(key=lambda tick: tick.timestamp)
        combined = out / "ticks_recent.csv"
        ticks_to_frame(all_recent).to_csv(combined, index=False)
        metadata["ticks_recent_csv"] = str(combined)
        metadata["ticks_recent_rows"] = len(all_recent)
        print(f"\nticks recientes combinados: {len(all_recent)} -> {combined}")

    merged = {
        (item.get("kind"), item.get("symbol")): item
        for item in previous_quality
        if isinstance(item, dict)
    }
    for report in quality_reports:
        merged[(report.kind, report.symbol)] = report.to_dict()
    metadata["quality"] = {
        "ok": all(item.get("ok", False) for item in merged.values()),
        "datasets": list(merged.values()),
    }
    (out / "metadata.json").write_text(
        json.dumps(metadata, indent=2, ensure_ascii=False, default=str),
        encoding="utf-8",
    )
    print(f"\nmetadata -> {out / 'metadata.json'}")

    for report in quality_reports:
        print(report.summary())
        for issue in report.errors:
            print(f"  ERROR {issue.code}: {issue.message} ({issue.count})")
        for issue in report.warnings:
            print(f"  aviso {issue.code}: {issue.message} ({issue.count})")

    if args.strict and not metadata["quality"]["ok"]:
        print("datos con errores de calidad; revisa metadata.json", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
