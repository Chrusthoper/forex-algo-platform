"""Recorder: historiza ticks y velas de Kafka en Parquet.

Convierte el flujo en un dataset reproducible para backtesting y auditoría:

    data/recorded/topic=ticks/symbol=EURUSD/date=2026-11-25/
        part-0-1234-1240.parquet

* Un fichero por ``topic/symbol/date`` y por bloque de offsets.
* Compresión zstd, escritura atómica (``.tmp`` + ``rename``).
* ``flush`` cada ``RECORDER_FLUSH_SECONDS`` o ``RECORDER_MAX_ROWS`` filas.
* Los offsets se confirman **después** de escribir: semántica at-least-once.
  El nombre del fichero incluye el rango de offsets, de modo que al reprocesar
  el mismo bloque no se duplica; si cambian los límites, el control de calidad
  detecta los duplicados.
* No hay huecos por diseño: si el proceso cae, Kafka reentrega desde el último
  offset confirmado.

El esquema es el del contrato, más ``ingested_at`` (epoch ms UTC) para auditar
la latencia de ingesta.
"""

from __future__ import annotations

import argparse
import logging
import signal
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd

from src.common.config import env, env_bool, env_float, env_int
from src.common.contracts import TOPIC_CANDLES, TOPIC_TICKS
from src.common.kafka_io import JsonConsumer, Message
from src.common.logging_setup import setup_logging
from src.common.timeutil import now_ms, utc_day

logger = logging.getLogger(__name__)

RECORDED_TOPICS = (TOPIC_TICKS, TOPIC_CANDLES)


def _event_timestamp(topic: str, value: dict[str, Any]) -> int | None:
    raw = value.get("inicio") if topic == TOPIC_CANDLES else value.get("timestamp")
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


@dataclass
class _Partition:
    topic: str
    symbol: str
    day: str
    rows: list[dict[str, Any]] = field(default_factory=list)
    partitions: set[int] = field(default_factory=set)
    offsets: set[int] = field(default_factory=set)


class RecordBuffer:
    """Agrupa eventos por topic/símbolo/día y los vuelca a Parquet."""

    def __init__(self, output_dir: str | Path, max_rows: int = 5000) -> None:
        self.output_dir = Path(output_dir)
        self.max_rows = max(1, max_rows)
        self._parts: dict[tuple[str, str, str], _Partition] = {}
        self.rows_total = 0
        self.files_written = 0
        self.last_flush = time.monotonic()

    @property
    def pending(self) -> int:
        return sum(len(part.rows) for part in self._parts.values())

    def add(self, topic: str, value: dict[str, Any], partition: int = 0, offset: int = 0) -> None:
        if topic not in RECORDED_TOPICS:
            return
        symbol = str(value.get("symbol", "")).upper()
        if not symbol:
            return
        ts = _event_timestamp(topic, value)
        if ts is None:
            return
        day = utc_day(ts)
        key = (topic, symbol, day)
        part = self._parts.get(key)
        if part is None:
            part = _Partition(topic=topic, symbol=symbol, day=day)
            self._parts[key] = part
        row = {**value, "ingested_at": now_ms(), "kafka_partition": partition, "kafka_offset": offset}
        part.rows.append(row)
        part.partitions.add(partition)
        part.offsets.add(offset)
        self.rows_total += 1

    def should_flush(self, max_seconds: float) -> bool:
        return self.pending >= self.max_rows or (
            self.pending > 0 and time.monotonic() - self.last_flush >= max_seconds
        )

    def flush(self) -> list[Path]:
        written: list[Path] = []
        for (topic, symbol, day), part in list(self._parts.items()):
            if not part.rows:
                self._parts.pop((topic, symbol, day), None)
                continue
            directory = (
                self.output_dir
                / f"topic={topic}"
                / f"symbol={symbol}"
                / f"date={day}"
            )
            directory.mkdir(parents=True, exist_ok=True)
            partition = min(part.partitions) if part.partitions else 0
            first = min(part.offsets) if part.offsets else 0
            last = max(part.offsets) if part.offsets else 0
            target = directory / f"part-{partition}-{first}-{last}.parquet"
            if target.exists():
                # Bloque ya escrito antes de confirmar offsets: no se duplica.
                self._parts.pop((topic, symbol, day), None)
                continue
            frame = pd.DataFrame(part.rows).drop_duplicates()
            temporary = target.with_suffix(".parquet.tmp")
            frame.to_parquet(temporary, index=False, compression="zstd")
            temporary.replace(target)
            written.append(target)
            self.files_written += 1
            self._parts.pop((topic, symbol, day), None)
        self.last_flush = time.monotonic()
        return written

    def stats(self) -> dict[str, Any]:
        return {
            "rows": self.rows_total,
            "pending": self.pending,
            "files": self.files_written,
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Historia ticks/velas en Parquet")
    parser.add_argument("--output", default=None)
    parser.add_argument("--group", default=None)
    parser.add_argument("--offset", default=None, help="earliest|latest")
    parser.add_argument("--flush-seconds", type=float, default=None)
    parser.add_argument("--max-rows", type=int, default=None)
    parser.add_argument("--max-messages", type=int, default=0, help="0 = sin límite")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    setup_logging("recorder")
    output = Path(args.output or env("RECORDER_OUTPUT", "data/recorded"))
    flush_seconds = (
        args.flush_seconds
        if args.flush_seconds is not None
        else env_float("RECORDER_FLUSH_SECONDS", 30.0)
    )
    max_rows = args.max_rows or env_int("RECORDER_MAX_ROWS", 5000)
    group = args.group or env("RECORDER_GROUP", "recorder")
    offset = args.offset or env("RECORDER_OFFSET_RESET", "latest")

    if not env_bool("RECORDER_ENABLED", True):
        logger.info("recorder desactivado por RECORDER_ENABLED=false")
        return 0

    consumer = JsonConsumer(
        env("KAFKA_BOOTSTRAP", "localhost:9092"),
        group,
        RECORDED_TOPICS,
        auto_offset_reset=offset,
    )
    buffer = RecordBuffer(output, max_rows=max_rows)
    stop = threading.Event()

    def _stop(signum: int, _frame: object) -> None:
        logger.info("señal %s recibida; volcando buffer", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    logger.info(
        "recorder topics=%s output=%s flush=%.1fs max_rows=%s offset=%s",
        list(RECORDED_TOPICS),
        output,
        flush_seconds,
        max_rows,
        offset,
    )

    processed = 0
    pending_messages: list[Message] = []
    try:
        while not stop.is_set():
            message = consumer.poll(0.5)
            if message is not None:
                buffer.add(
                    message.topic,
                    message.value,
                    partition=message.partition,
                    offset=message.offset,
                )
                pending_messages.append(message)
                processed += 1

            if buffer.should_flush(flush_seconds):
                written = buffer.flush()
                if not args.dry_run:
                    for message in pending_messages:
                        message.commit()
                pending_messages.clear()
                if written:
                    logger.info(
                        "flush: %s ficheros, %s filas totales",
                        len(written),
                        buffer.rows_total,
                    )

            if args.max_messages and processed >= args.max_messages:
                break
    finally:
        written = buffer.flush()
        if not args.dry_run:
            for message in pending_messages:
                message.commit()
        consumer.close()
        logger.info(
            "recorder detenido: %s mensajes, %s ficheros, %s filas, último flush=%s",
            processed,
            buffer.files_written,
            buffer.rows_total,
            len(written),
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
