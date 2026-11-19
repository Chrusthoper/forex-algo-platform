"""Monitor de consola para signals/orders (sin dependencias extra)."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import threading
import time

from src.common.config import env
from src.common.contracts import TOPIC_ORDERS, TOPIC_SIGNALS
from src.common.kafka_io import JsonConsumer
from src.common.logging_setup import setup_logging
from src.common.timeutil import ms_to_iso

logger = logging.getLogger(__name__)


def format_event(topic: str, value: dict) -> str:
    ts = value.get("timestamp")
    stamp = ms_to_iso(int(ts)) if ts else "-"
    if topic == TOPIC_SIGNALS:
        return (
            f"{stamp} SIGNAL  {value.get('id_algoritmo','?'):<24} "
            f"{value.get('symbol','?'):<7} {value.get('signal','?'):<4} "
            f"@ {value.get('precio_referencia')}"
        )
    if topic == TOPIC_ORDERS:
        return (
            f"{stamp} ORDER   {value.get('id_algoritmo','?'):<24} "
            f"{value.get('symbol','?'):<7} {value.get('side','?'):<4} "
            f"{value.get('quantity')} status={value.get('status')} "
            f"fill={value.get('fill_price')} {value.get('message','')}"
        )
    return f"{stamp} {topic} {json.dumps(value, ensure_ascii=False)}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Monitor de signals y orders")
    parser.add_argument("--topics", default=f"{TOPIC_SIGNALS},{TOPIC_ORDERS}")
    parser.add_argument("--group", default="monitor")
    args = parser.parse_args(argv)

    setup_logging("monitor")
    topics = [topic.strip() for topic in args.topics.split(",") if topic.strip()]
    consumer = JsonConsumer(
        env("KAFKA_BOOTSTRAP", "localhost:9092"),
        args.group,
        topics,
        auto_offset_reset=env("MONITOR_OFFSET_RESET", "latest"),
    )
    stop = threading.Event()

    def _stop(signum: int, _frame: object) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    counts = {topic: 0 for topic in topics}
    last_report = time.time()
    print(f"monitor escuchando {topics} (Ctrl+C para salir)", flush=True)
    try:
        while not stop.is_set():
            message = consumer.poll(0.5)
            if message is None:
                continue
            counts[message.topic] = counts.get(message.topic, 0) + 1
            print(format_event(message.topic, message.value), flush=True)
            message.commit()
            if time.time() - last_report > 60:
                last_report = time.time()
                print(f"-- contadores: {counts}", flush=True)
    finally:
        consumer.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
