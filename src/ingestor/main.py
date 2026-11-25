"""Punto de entrada de la ingesta de precios."""

from __future__ import annotations

import argparse
import logging
import signal
import threading
from pathlib import Path

from src.common.config import env, env_bool, env_float, env_int, env_list
from src.common.contracts import TOPIC_TICKS, Tick, normalize_symbol
from src.common.kafka_io import JsonProducer
from src.common.logging_setup import setup_logging
from src.ingestor.broker_guard import assert_paper
from src.ingestor.ib_source import IBMarketDataSource
from src.ingestor.replay_source import ReplaySource
from src.ingestor.sim_source import SimulatedSource

logger = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingesta de ticks FX hacia Kafka")
    parser.add_argument("--source", choices=["sim", "ib", "replay"], default=None)
    parser.add_argument("--symbols", default=None, help="EURUSD,GBPUSD")
    parser.add_argument("--rate-hz", type=float, default=None)
    parser.add_argument("--throttle-ms", type=int, default=None)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--file", default=None, help="CSV para --source replay")
    parser.add_argument("--speed", type=float, default=None, help="factor de velocidad del replay")
    parser.add_argument("--loop", action="store_true")
    args = parser.parse_args(argv)

    setup_logging("ingestor")
    source_name = args.source or env("INGEST_SOURCE", "sim")
    symbols = [
        normalize_symbol(s)
        for s in (args.symbols.split(",") if args.symbols else env_list("INGEST_SYMBOLS", ["EURUSD", "GBPUSD"]))
    ]
    bootstrap = env("KAFKA_BOOTSTRAP", "localhost:9092")
    producer = JsonProducer(bootstrap, "ingestor")
    stop = threading.Event()

    def publish(tick: Tick) -> None:
        producer.send(TOPIC_TICKS, tick.to_dict(), key=tick.symbol)

    def _stop(signum: int, _frame: object) -> None:
        logger.info("senal %s recibida, cerrando ingesta", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    logger.info("ingesta source=%s symbols=%s kafka=%s", source_name, symbols, bootstrap)
    try:
        if source_name == "sim":
            source = SimulatedSource(
                symbols,
                rate_hz=args.rate_hz or env_float("INGEST_RATE_HZ", 2.0),
                seed=args.seed if args.seed is not None else env_int("SIM_SEED", 42),
            )
            source.run(publish, stop)
        elif source_name == "ib":
            port = env_int("IB_PORT", 4002)
            assert_paper(port, env("IB_ACCOUNT_MODE", "paper"))
            source = IBMarketDataSource(
                symbols,
                host=env("IB_HOST", "127.0.0.1"),
                port=port,
                client_id=env_int("IB_CLIENT_ID", 10),
                market_data_type=env_int("IB_MARKET_DATA_TYPE", 3),
                throttle_ms=args.throttle_ms or env_int("TICK_THROTTLE_MS", 200),
                account_mode=env("IB_ACCOUNT_MODE", "paper"),
            )
            source.run(publish, stop)
        else:
            path = args.file or env("REPLAY_FILE", "data/real/ticks_recent.csv")
            if not Path(path).exists():
                raise SystemExit(
                    f"replay: no existe {path}. Genera datos reales con `make data-real` "
                    "o usa `make demo` para el modo sintético."
                )
            source = ReplaySource(
                path,
                symbols=symbols,
                speed=args.speed if args.speed is not None else env_float("REPLAY_SPEED", 120.0),
                loop=args.loop or env_bool("REPLAY_LOOP", False),
            )
            source.run(publish, stop)
    finally:
        producer.flush(5)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
