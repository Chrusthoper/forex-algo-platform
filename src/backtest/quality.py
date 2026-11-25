"""Control de calidad de datos históricos.

El documento de backtesting exige datos sin huecos inesperados, sin duplicados,
en orden cronológico estricto, con zona horaria clara, sin valores ilógicos,
con velas coherentes y sin precios congelados. Este módulo convierte esas
reglas en comprobaciones ejecutables y en un informe serializable.

Niveles:

* ``error``   -> el dataset no es apto para un backtest (se aborta).
* ``warning`` -> anomalía que se documenta, pero no invalida el resultado.

Las comprobaciones de huecos usan el calendario Forex aproximado de
``src.common.timeutil`` (domingo 21:00 UTC a viernes 21:00 UTC). Un hueco solo
es inesperado si ambos extremos están dentro del horario de mercado.
"""

from __future__ import annotations

import math
import statistics
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from src.common.contracts import Candle, Tick, normalize_symbol, pip_size
from src.common.timeutil import market_is_open, ms_to_iso

MINUTE_MS = 60_000
MAX_GAP_MINUTES_DEFAULT = 5
FLAT_RATIO_WARNING = 0.02
OUTLIER_WARNING_PCT = 0.5
OUTLIER_ERROR_PCT = 2.0
SPREAD_WARNING_PIPS = 10.0


@dataclass
class Issue:
    level: str
    code: str
    message: str
    count: int = 1
    examples: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "level": self.level,
            "code": self.code,
            "message": self.message,
            "count": self.count,
            "examples": self.examples[:5],
        }


@dataclass
class QualityReport:
    kind: str
    symbol: str
    rows: int = 0
    first: int | None = None
    last: int | None = None
    issues: list[Issue] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)

    # ------------------------------------------------------------------ build
    def add(
        self,
        level: str,
        code: str,
        message: str,
        count: int = 1,
        example: str | None = None,
    ) -> None:
        if count <= 0:
            return
        for issue in self.issues:
            if issue.code == code:
                issue.count += count
                if example and len(issue.examples) < 5:
                    issue.examples.append(example)
                return
        self.issues.append(
            Issue(
                level=level,
                code=code,
                message=message,
                count=count,
                examples=[example] if example else [],
            )
        )

    # ------------------------------------------------------------------ query
    @property
    def errors(self) -> list[Issue]:
        return [issue for issue in self.issues if issue.level == "error"]

    @property
    def warnings(self) -> list[Issue]:
        return [issue for issue in self.issues if issue.level == "warning"]

    @property
    def ok(self) -> bool:
        return not self.errors

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "symbol": self.symbol,
            "rows": self.rows,
            "first": None if self.first is None else ms_to_iso(self.first),
            "last": None if self.last is None else ms_to_iso(self.last),
            "ok": self.ok,
            "stats": self.stats,
            "errors": [issue.to_dict() for issue in self.errors],
            "warnings": [issue.to_dict() for issue in self.warnings],
        }

    def summary(self) -> str:
        state = "OK" if self.ok else "ERROR"
        return (
            f"{self.kind} {self.symbol}: {state} ({self.rows} filas, "
            f"{len(self.errors)} errores, {len(self.warnings)} avisos)"
        )


def _pct(value: float) -> str:
    return f"{value * 100:.3f}%"


def check_candles(
    candles: Iterable[Candle],
    symbol: str,
    max_gap_minutes: int = MAX_GAP_MINUTES_DEFAULT,
) -> QualityReport:
    """Valida una serie de velas ya construidas (contrato ``Candle``)."""
    symbol = normalize_symbol(symbol)
    report = QualityReport(kind="candles", symbol=symbol)
    items = list(candles)
    report.rows = len(items)
    if not items:
        report.add("error", "empty", "el dataset de velas está vacío")
        return report

    report.first = items[0].inicio
    report.last = items[-1].inicio

    # Orden y duplicados (se evalúa el orden de entrada, no el ordenado).
    seen: set[int] = set()
    duplicates = 0
    unordered = 0
    previous = None
    for candle in items:
        if candle.inicio in seen:
            duplicates += 1
        seen.add(candle.inicio)
        if previous is not None and candle.inicio < previous:
            unordered += 1
        previous = candle.inicio
    if duplicates:
        report.add(
            "error",
            "duplicate_timestamps",
            "timestamps de vela duplicados",
            duplicates,
        )
    if unordered:
        report.add(
            "error",
            "unordered",
            "velas fuera de orden cronológico",
            unordered,
        )

    # Alineación al minuto y zona horaria explícita (epoch ms UTC).
    misaligned = [c for c in items if c.inicio % MINUTE_MS != 0]
    if misaligned:
        report.add(
            "error",
            "misaligned_timestamp",
            "velas no alineadas al minuto UTC",
            len(misaligned),
            ms_to_iso(misaligned[0].inicio),
        )
    weird = [
        c
        for c in items
        if c.inicio < 946_684_800_000 or c.inicio > 4_102_444_800_000  # 2000..2100
    ]
    if weird:
        report.add(
            "error",
            "implausible_timestamp",
            "timestamps fuera del rango razonable (2000-2100)",
            len(weird),
        )

    # Coherencia OHLC y precios lógicos.
    tol = 1e-9
    incoherent = [
        c
        for c in items
        if c.high + tol < max(c.open, c.close, c.low)
        or c.low - tol > min(c.open, c.close, c.high)
    ]
    if incoherent:
        report.add(
            "error",
            "ohlc_incoherent",
            "high/low incoherentes con open/close",
            len(incoherent),
        )
    bad_prices = [c for c in items if min(c.open, c.high, c.low, c.close) <= 0]
    if bad_prices:
        report.add(
            "error",
            "nonpositive_price",
            "precios <= 0",
            len(bad_prices),
        )

    # Duplicados exactos de OHLC (distintos del timestamp duplicado).
    signatures = Counter(
        (c.open, c.high, c.low, c.close) for c in items
    )
    repeated = sum(count - 1 for count in signatures.values() if count > 1)
    if repeated:
        report.add(
            "warning",
            "repeated_ohlc",
            "velas con OHLC idéntico (posible repetición de datos)",
            repeated,
        )

    # Velas planas / precios congelados.
    flat = [c for c in items if c.open == c.high == c.low == c.close]
    flat_ratio = len(flat) / len(items)
    report.stats["flat_ratio"] = round(flat_ratio, 4)
    if flat_ratio > FLAT_RATIO_WARNING:
        report.add(
            "warning",
            "flat_candles",
            f"{_pct(flat_ratio)} de velas planas (precio congelado)",
            len(flat),
            ms_to_iso(flat[0].inicio) if flat else None,
        )
    longest = 0
    current = 0
    for candle in items:
        if candle.open == candle.high == candle.low == candle.close:
            current += 1
            longest = max(longest, current)
        else:
            current = 0
    report.stats["longest_flat_run"] = longest
    if longest >= 5:
        report.add(
            "warning",
            "frozen_prices",
            f"racha de {longest} velas planas consecutivas",
            1,
        )

    # Huecos inesperados dentro del horario de mercado.
    gaps: list[tuple[int, int]] = []
    for previous_candle, candle in zip(items, items[1:], strict=False):
        delta = candle.inicio - previous_candle.inicio
        if delta <= MINUTE_MS:
            continue
        midpoint = previous_candle.inicio + delta // 2
        if not (
            market_is_open(previous_candle.inicio)
            and market_is_open(candle.inicio)
            and market_is_open(midpoint)
        ):
            continue
        missing = delta // MINUTE_MS - 1
        if missing >= max_gap_minutes:
            gaps.append((previous_candle.inicio, missing))
    if gaps:
        total_missing = sum(missing for _ts, missing in gaps)
        report.stats["unexpected_gaps"] = len(gaps)
        report.stats["unexpected_missing_minutes"] = total_missing
        report.add(
            "error" if any(m >= 30 for _ts, m in gaps) else "warning",
            "unexpected_gaps",
            f"{len(gaps)} huecos inesperados en horario de mercado "
            f"({total_missing} minutos)",
            len(gaps),
            f"{ms_to_iso(gaps[0][0])} (+{gaps[0][1]} min)",
        )

    # Outliers de retorno (posible tick malo agregado).
    returns = [
        abs(candle.close / previous.close - 1.0)
        for previous, candle in zip(items, items[1:], strict=False)
        if previous.close > 0
    ]
    if returns:
        outliers = [value for value in returns if value > OUTLIER_WARNING_PCT / 100]
        severe = [value for value in returns if value > OUTLIER_ERROR_PCT / 100]
        report.stats["max_abs_return_pct"] = round(max(returns) * 100, 4)
        if outliers:
            report.add(
                "warning",
                "return_outliers",
                f"{len(outliers)} retornos de 1 minuto > {OUTLIER_WARNING_PCT}%",
                len(outliers),
            )
        if severe:
            report.add(
                "error",
                "severe_return_outliers",
                f"{len(severe)} retornos de 1 minuto > {OUTLIER_ERROR_PCT}%",
                len(severe),
            )

    # Cobertura y rango.
    span_minutes = (items[-1].inicio - items[0].inicio) // MINUTE_MS + 1
    report.stats["span_minutes"] = span_minutes
    report.stats["coverage_ratio"] = round(len(items) / span_minutes, 4) if span_minutes else 0
    report.stats["weekend_rows"] = sum(
        1
        for candle in items
        if not market_is_open(candle.inicio)
    )
    return report


def check_ticks(
    ticks: Iterable[Tick],
    symbol: str,
    max_gap_minutes: int = 60,
) -> QualityReport:
    """Valida una serie de ticks bid/ask."""
    symbol = normalize_symbol(symbol)
    report = QualityReport(kind="ticks", symbol=symbol)
    items = list(ticks)
    report.rows = len(items)
    if not items:
        report.add("error", "empty", "el dataset de ticks está vacío")
        return report

    report.first = items[0].timestamp
    report.last = items[-1].timestamp
    pip = pip_size(symbol)

    seen: set[tuple[int, float, float]] = set()
    duplicates = 0
    unordered = 0
    crossed = 0
    nonpositive = 0
    spreads: list[float] = []
    jumps = 0
    previous = None
    previous_mid = None
    for tick in items:
        key = (tick.timestamp, tick.bid, tick.ask)
        if key in seen:
            duplicates += 1
        seen.add(key)
        if previous is not None and tick.timestamp < previous:
            unordered += 1
        previous = tick.timestamp
        if tick.bid <= 0 or tick.ask <= 0:
            nonpositive += 1
        elif tick.ask < tick.bid:
            crossed += 1
        else:
            spreads.append((tick.ask - tick.bid) / pip)
            if previous_mid is not None:
                if abs(tick.mid - previous_mid) / pip > 50:
                    jumps += 1
            previous_mid = tick.mid

    if duplicates:
        report.add(
            "warning",
            "duplicate_ticks",
            "ticks idénticos repetidos",
            duplicates,
        )
    if unordered:
        report.add(
            "error",
            "unordered",
            "ticks fuera de orden cronológico",
            unordered,
        )
    if nonpositive:
        report.add("error", "nonpositive_price", "bid/ask <= 0", nonpositive)
    if crossed:
        report.add("error", "crossed_spread", "ask < bid", crossed)
    if jumps:
        report.add(
            "warning",
            "price_jumps",
            "saltos de mid > 50 pips entre ticks consecutivos",
            jumps,
        )

    if spreads:
        spreads_sorted = sorted(spreads)
        median = statistics.median(spreads_sorted)
        p95 = spreads_sorted[min(len(spreads_sorted) - 1, int(len(spreads_sorted) * 0.95))]
        report.stats.update(
            {
                "spread_pips_median": round(median, 4),
                "spread_pips_p95": round(p95, 4),
                "spread_pips_max": round(spreads_sorted[-1], 4),
                "spread_pips_mean": round(sum(spreads) / len(spreads), 4),
            }
        )
        wide = [value for value in spreads if value > SPREAD_WARNING_PIPS]
        if wide:
            report.add(
                "warning",
                "wide_spread",
                f"{len(wide)} ticks con spread > {SPREAD_WARNING_PIPS} pips",
                len(wide),
            )
        if median <= 0:
            report.add("error", "zero_spread", "spread mediano <= 0", 1)

    # Huecos largos dentro del horario de mercado.
    gaps = 0
    for previous_tick, tick in zip(items, items[1:], strict=False):
        delta_ms = tick.timestamp - previous_tick.timestamp
        if delta_ms <= max_gap_minutes * MINUTE_MS:
            continue
        if market_is_open(previous_tick.timestamp) and market_is_open(tick.timestamp):
            gaps += 1
    if gaps:
        report.add(
            "warning",
            "tick_gaps",
            f"{gaps} huecos de más de {max_gap_minutes} minutos en mercado abierto",
            gaps,
        )

    # Rachas de precio congelado (mismo mid en muchos ticks seguidos).
    longest_stale = 0
    current_stale = 1
    for previous_tick, tick in zip(items, items[1:], strict=False):
        if tick.bid == previous_tick.bid and tick.ask == previous_tick.ask:
            current_stale += 1
            longest_stale = max(longest_stale, current_stale)
        else:
            current_stale = 1
    report.stats["longest_stale_run"] = longest_stale
    if longest_stale >= 500:
        report.add(
            "warning",
            "stale_feed",
            f"racha de {longest_stale} ticks con precio idéntico",
            1,
        )

    report.stats["duration_hours"] = round(
        (items[-1].timestamp - items[0].timestamp) / 3_600_000, 3
    )
    report.stats["ticks_per_hour"] = (
        round(len(items) / report.stats["duration_hours"], 1)
        if report.stats["duration_hours"] > 0
        else None
    )
    return report


def merge_reports(reports: list[QualityReport]) -> dict[str, Any]:
    """Resumen agregado para `metadata.json`."""
    return {
        "ok": all(report.ok for report in reports),
        "datasets": [report.to_dict() for report in reports],
    }


def assert_quality(report: QualityReport, context: str = "") -> None:
    """Aborta si el informe contiene errores."""
    if report.ok:
        return
    details = "; ".join(
        f"{issue.code}={issue.count}" for issue in report.errors
    )
    prefix = f"{context}: " if context else ""
    raise ValueError(f"{prefix}datos no aptos para backtesting ({details})")


def is_finite(value: float) -> bool:
    return isinstance(value, int | float) and math.isfinite(float(value))
