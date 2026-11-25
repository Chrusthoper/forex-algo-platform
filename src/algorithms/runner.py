"""Runner en vivo: consume velas/ticks y publica senales en Kafka."""

from __future__ import annotations

import argparse
import logging
import signal
import threading
from pathlib import Path

from src.algorithms import build_algorithm
from src.common.config import env, env_int, load_config
from src.common.contracts import (
    TOPIC_SIGNALS,
    Candle,
    Tick,
    parse_event,
)
from src.common.kafka_io import JsonConsumer, JsonProducer
from src.common.logging_setup import setup_logging
from src.common.timeutil import ms_to_iso, now_ms

logger = logging.getLogger(__name__)


def _warmup(algorithms, warmup: dict) -> None:
    """Alimenta estado inicial con velas historicas (sin publicar senales)."""
    if not warmup.get("enabled"):
        return
    path = str(warmup.get("path", "data/sample_candles.csv"))
    bars = int(warmup.get("bars", 300))
    from src.backtest.data import load_candles, resolve_path

    cache: dict[str, list] = {}
    for algo in algorithms:
        if algo.source != "velas":
            continue
        fed = 0
        for symbol in algo.symbols:
            if symbol not in cache:
                symbol_path = resolve_path(path, symbol)
                if not Path(symbol_path).exists():
                    logger.warning(
                        "warmup: no existe %s; %s arrancará en frío", symbol_path, algo.id
                    )
                    cache[symbol] = []
                    continue
                candles = load_candles(symbol_path, symbol)
                cutoff = now_ms()
                cache[symbol] = [candle for candle in candles if candle.inicio < cutoff][-bars:]
            for candle in cache[symbol]:
                algo.on_candle(candle)
                fed += 1
        logger.info("warmup %s: %s velas historicas", algo.id, fed)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Runner de algoritmos de trading")
    parser.add_argument("--config", default="config/algorithms.yaml")
    parser.add_argument("--only", action="append", default=None, help="id de algoritmo (repetible)")
    parser.add_argument("--group", default=None, help="consumer group")
    parser.add_argument("--offset", default=None, help="earliest|latest")
    parser.add_argument("--max-age-ms", type=int, default=None, help="0 desactiva el filtro")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    setup_logging("algo")
    config = load_config(args.config)
    entries = config.get("algorithms", [])
    if args.only:
        wanted = set(args.only)
        entries = [entry for entry in entries if entry.get("id") in wanted]
        missing = wanted - {entry.get("id") for entry in entries}
        if missing:
            raise SystemExit(f"algoritmos no encontrados en {args.config}: {sorted(missing)}")
    if not entries:
        raise SystemExit(f"no hay algoritmos en {args.config}")

    algorithms = [build_algorithm(entry) for entry in entries]
    sources = {algo.source for algo in algorithms}
    if len(sources) != 1:
        raise SystemExit(
            f"no se pueden mezclar fuentes en un runner: {sorted(sources)}. "
            "Ejecuta un proceso por fuente (velas/ticks)."
        )
    source = sources.pop()
    for entry, algo in zip(entries, algorithms, strict=False):
        declared = entry.get("source")
        if declared and declared != algo.source:
            logger.warning("%s declara source=%s pero la clase usa %s", algo.id, declared, algo.source)

    _warmup(algorithms, config.get("warmup") or {})

    bootstrap = env("KAFKA_BOOTSTRAP", "localhost:9092")
    group = args.group or env(
        "ALGO_GROUP", "algo-" + "-".join(sorted(algo.id for algo in algorithms))
    )
    offset = args.offset or env("AUTO_OFFSET_RESET", "latest")
    max_age_ms = (
        args.max_age_ms
        if args.max_age_ms is not None
        else env_int("ALGO_SIGNAL_MAX_AGE_MS", 180_000)
    )

    consumer = JsonConsumer(bootstrap, group, [source], auto_offset_reset=offset)
    producer = JsonProducer(bootstrap, f"algo-{group}")
    stop = threading.Event()

    def _stop(signum: int, _frame: object) -> None:
        logger.info("senal %s recibida, cerrando runner", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    for algo in algorithms:
        logger.info("algoritmo activo: %s", algo.describe())
    logger.info("consumiendo topic=%s group=%s offset=%s max_age_ms=%s", source, group, offset, max_age_ms)

    processed = 0
    emitted = 0
    try:
        while not stop.is_set():
            message = consumer.poll(0.5)
            if message is None:
                continue
            try:
                event = parse_event(message.topic, message.value)
            except (ValueError, KeyError) as exc:
                logger.error("evento invalido en %s: %s", message.topic, exc)
                message.commit()
                continue

            for algo in algorithms:
                if event.symbol not in algo.symbols:
                    continue
                try:
                    if isinstance(event, Tick):
                        signals = algo.on_tick(event)
                    elif isinstance(event, Candle):
                        signals = algo.on_candle(event)
                    else:
                        signals = []
                except Exception:
                    logger.exception("error en algoritmo %s", algo.id)
                    continue
                for sig in signals:
                    if max_age_ms > 0 and now_ms() - sig.timestamp > max_age_ms:
                        logger.debug(
                            "signal historica ignorada algo=%s ts=%s",
                            algo.id,
                            ms_to_iso(sig.timestamp),
                        )
                        continue
                    emitted += 1
                    logger.info(
                        "SIGNAL %s %s %s @ %.5f (%s)",
                        sig.id_algoritmo,
                        sig.symbol,
                        sig.signal,
                        sig.precio_referencia,
                        ms_to_iso(sig.timestamp),
                    )
                    if not args.dry_run:
                        producer.send(TOPIC_SIGNALS, sig.to_dict(), key=sig.symbol)
            processed += 1
            if processed % 500 == 0:
                logger.info("eventos procesados=%s senales=%s", processed, emitted)
            message.commit()
    finally:
        consumer.close()
        producer.flush(5)
        logger.info("runner detenido: eventos=%s senales=%s", processed, emitted)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
