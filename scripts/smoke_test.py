#!/usr/bin/env python3
"""Smoke test end-to-end contra la plataforma ya levantada.

1) Publica ticks de un minuto ya cerrado y espera la vela en `velas`.
2) Publica un tick actual y una senal BUY de prueba; espera la orden/fill.

Uso: docker compose run --rm --no-deps ingestor python scripts/smoke_test.py
"""

from __future__ import annotations

import argparse
import json
import time
import uuid

from confluent_kafka import Consumer, Producer

from src.common.config import env
from src.common.contracts import TOPIC_CANDLES, TOPIC_ORDERS, TOPIC_SIGNALS, TOPIC_TICKS
from src.common.timeutil import floor_minute, now_ms


def producer(bootstrap: str) -> Producer:
    return Producer({"bootstrap.servers": bootstrap, "client.id": "smoke-producer"})


def consumer(bootstrap: str, topics: list[str], group: str) -> Consumer:
    conf = {
        "bootstrap.servers": bootstrap,
        "group.id": group,
        # latest: el test se suscribe ANTES de publicar, asi que no necesita el
        # backlog. Con earliest, un stack con historial obliga a digerir miles de
        # velas y ordenes antiguas (y puede dar falsos positivos).
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    }
    instance = Consumer(conf)
    instance.subscribe(topics)
    return instance


def send(prod: Producer, topic: str, value: dict, key: str) -> None:
    prod.produce(topic, key=key.encode(), value=json.dumps(value).encode())
    prod.poll(0)


def wait_for(cons: Consumer, predicate, timeout: float, label: str):
    deadline = time.time() + timeout
    while time.time() < deadline:
        message = cons.poll(1.0)
        if message is None or message.error():
            continue
        try:
            value = json.loads(message.value().decode())
        except ValueError:
            continue
        if predicate(value):
            print(f"[OK] {label}: {json.dumps(value, ensure_ascii=False)}")
            return value
    raise SystemExit(f"[FALLO] timeout esperando {label} ({timeout}s)")


def publish_window_ticks(prod: Producer, minute: int) -> None:
    """Publica 10 ticks dentro del minuto cerrado que se quiere cerrar."""
    for index in range(10):
        ts = minute + index * 5_000
        mid = 1.0850 + index * 0.00002
        send(
            prod,
            TOPIC_TICKS,
            {
                "symbol": "EURUSD",
                "bid": round(mid - 0.00004, 5),
                "ask": round(mid + 0.00004, 5),
                "timestamp": ts,
            },
            "EURUSD",
        )
    prod.flush(5)
    print(f"ticks de la ventana enviados para la vela {minute}")


def publish_watermark_tick(prod: Producer) -> None:
    """Tick con la hora actual: avanza el watermark y cierra la ventana."""
    send(
        prod,
        TOPIC_TICKS,
        {"symbol": "EURUSD", "bid": 1.08500, "ask": 1.08520, "timestamp": now_ms()},
        "EURUSD",
    )
    prod.flush(5)
    print("tick actual enviado (avanza el watermark de Spark)")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--timeout", type=float, default=120.0)
    parser.add_argument("--skip-orders", action="store_true")
    args = parser.parse_args(argv)

    bootstrap = env("KAFKA_BOOTSTRAP", "localhost:9092")
    prod = producer(bootstrap)
    run_id = uuid.uuid4().hex[:8]

    minute = floor_minute(now_ms()) - 120_000
    # Spark arranca con STARTING_OFFSETS=latest y ventanas de 1 minuto con
    # watermark de 10 s. El orden importa: los ticks de la ventana se publican
    # PRIMERO, se deja que Spark los ingiera con el watermark bajo, y solo
    # despues se envia un tick "ahora" que adelanta el watermark y cierra la
    # ventana. Si ambos llegan en la misma tanda (o el tick actual primero), la
    # ventana de prueba se descarta por tardia y el test falla sin que la
    # plataforma tenga nada roto.
    candle_consumer = consumer(bootstrap, [TOPIC_CANDLES], f"smoke-candles-{run_id}")
    deadline = time.time() + args.timeout
    candle = None
    attempt = 0
    while candle is None:
        remaining = deadline - time.time()
        if remaining <= 45:
            candle_consumer.close()
            raise SystemExit(
                f"[FALLO] timeout esperando vela generada por Spark "
                f"({args.timeout}s, {attempt} intentos)"
            )
        attempt += 1
        publish_window_ticks(prod, minute)
        # Dos ciclos del trigger (5 s) dejan que la ventana entre en el estado
        # antes de adelantar el watermark.
        time.sleep(12)
        publish_watermark_tick(prod)
        try:
            candle = wait_for(
                candle_consumer,
                lambda value: value.get("symbol") == "EURUSD"
                and int(value.get("inicio", 0)) == minute,
                min(30.0, remaining - 20),
                f"vela generada por Spark (intento {attempt})",
            )
        except SystemExit:
            print(f"[..] intento {attempt}: la vela aun no aparece; reintentando")
    candle_consumer.close()

    if args.skip_orders:
        print("[OK] smoke test de velas completado")
        return 0

    # Tick fresco para la cache de mercado del ejecutor + senal de prueba.
    # El ejecutor trabaja con posicion objetivo: si otro algoritmo ya tiene
    # EURUSD abierto, un BUY con la misma direccion es un no-op
    # (`no_position_change`, que no se publica). Se alternan BUY/SELL para que
    # siempre haya un cambio de posicion respecto al estado actual.
    signal = {
        "id_algoritmo": "smoke_test",
        "symbol": "EURUSD",
        "signal": "BUY",
        "precio_referencia": 1.08510,
        "timestamp": now_ms(),
    }
    orders_consumer = consumer(bootstrap, [TOPIC_ORDERS], f"smoke-orders-{run_id}")
    # El consumidor arranca en `earliest`: sin este filtro una orden de un smoke
    # anterior haria pasar el test sin que el ejecutor procese nada ahora.
    run_started_ms = now_ms()
    for attempt in range(6):
        now = now_ms()
        send(
            prod,
            TOPIC_TICKS,
            {"symbol": "EURUSD", "bid": 1.08500, "ask": 1.08520, "timestamp": now},
            "EURUSD",
        )
        prod.flush(5)
        time.sleep(2)
        signal["timestamp"] = now_ms()
        signal["signal"] = "BUY" if attempt % 2 == 0 else "SELL"
        send(prod, TOPIC_SIGNALS, signal, "EURUSD")
        prod.flush(5)
        try:
            order = wait_for(
                orders_consumer,
                lambda value: value.get("id_algoritmo") == "smoke_test"
                and int(value.get("timestamp", 0)) >= run_started_ms,
                15,
                f"orden del ejecutor (intento {attempt + 1}, {signal['signal']})",
            )
            print(f"[OK] smoke test completo (estado={order.get('status')})")
            orders_consumer.close()
            return 0
        except SystemExit:
            print(f"[..] intento {attempt + 1}: sin orden del ejecutor; reintentando")
    orders_consumer.close()
    raise SystemExit("[FALLO] el ejecutor no proceso la senal de prueba")


if __name__ == "__main__":
    raise SystemExit(main())
