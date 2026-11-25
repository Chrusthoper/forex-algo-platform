"""Wrappers minimos sobre confluent-kafka con serializacion JSON."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

logger = logging.getLogger(__name__)


class JsonProducer:
    def __init__(self, bootstrap: str, client_id: str, **options: Any) -> None:
        config: dict[str, Any] = {
            "bootstrap.servers": bootstrap,
            "client.id": client_id,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "compression.type": "lz4",
        }
        config.update(options)
        self._producer = Producer(config)

    @staticmethod
    def _on_delivery(err: Any, msg: Any) -> None:
        if err is not None:
            logger.error("entrega Kafka fallida: %s", err)

    def send(self, topic: str, value: dict[str, Any] | str, key: str | None = None) -> None:
        payload = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
        self._producer.produce(
            topic,
            key=key.encode("utf-8") if key is not None else None,
            value=payload.encode("utf-8"),
            callback=self._on_delivery,
        )
        self._producer.poll(0)

    def flush(self, timeout: float = 10.0) -> None:
        remaining = self._producer.flush(timeout)
        if remaining:
            logger.warning("quedan %s mensajes sin entregar", remaining)


@dataclass
class Message:
    topic: str
    key: str | None
    value: dict[str, Any]
    _raw: Any
    _consumer: Consumer
    partition: int = 0
    offset: int = 0

    def commit(self) -> None:
        self._consumer.commit(message=self._raw, asynchronous=False)


class JsonConsumer:
    def __init__(
        self,
        bootstrap: str,
        group_id: str,
        topics: Iterable[str],
        auto_offset_reset: str = "latest",
        client_id: str | None = None,
        **options: Any,
    ) -> None:
        config: dict[str, Any] = {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "client.id": client_id or group_id,
            "auto.offset.reset": auto_offset_reset,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "session.timeout.ms": 30_000,
            "max.poll.interval.ms": 300_000,
        }
        config.update(options)
        self._consumer = Consumer(config)
        self._consumer.subscribe(list(topics))
        self.topics = list(topics)

    def poll(self, timeout: float = 1.0) -> Message | None:
        raw = self._consumer.poll(timeout)
        if raw is None:
            return None
        if raw.error():
            if raw.error().code() == KafkaError._PARTITION_EOF:
                return None
            raise KafkaException(raw.error())
        try:
            data = json.loads(raw.value().decode("utf-8"))
            if not isinstance(data, dict):
                raise ValueError("el evento no es un objeto JSON")
        except (ValueError, UnicodeDecodeError) as exc:
            logger.error("mensaje invalido en %s: %s", raw.topic(), exc)
            self._consumer.commit(message=raw, asynchronous=False)
            return None
        key = raw.key().decode("utf-8") if raw.key() else None
        return Message(
            raw.topic(),
            key,
            data,
            raw,
            self._consumer,
            partition=raw.partition(),
            offset=raw.offset(),
        )

    def close(self) -> None:
        try:
            self._consumer.close()
        except Exception:  # pragma: no cover - cierre best effort
            pass
