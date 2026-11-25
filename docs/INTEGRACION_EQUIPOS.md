# Integración con otros equipos y sistemas

La plataforma está pensada para que otros equipos (o agentes de IA) se conecten
**sin tocar el núcleo**: todo se integra publicando o consumiendo los tópicos de
Kafka. Este documento describe los cuatro puntos de integración y las reglas
para no romper el sistema.

---

## 1. Puntos de integración

| Quiero... | Tópico | Rol | Ejemplo |
|---|---|---|---|
| sustituir la ingesta por mi feed | `ticks` | productor | puente desde Reuters/Bloomberg, exchange, CSV |
| usar las velas en otro sistema | `velas` | consumidor | dashboard, almacén, otro motor |
| añadir mis propias estrategias | `signals` | productor | algoritmo en otro lenguaje |
| auditar/ejecutar lo que hace el executor | `orders` | consumidor | OMS, contabilidad, alertas |

Direcciones de conexión:

| Desde | Bootstrap |
|---|---|
| otro contenedor de este Compose | `kafka:9092` |
| proceso en el host | `localhost:29092` |
| otro host de la red | `<ip-del-host>:29092` |

No hay autenticación ni TLS: **no expongas el puerto 29092 a Internet**.

---

## 2. Reglas comunes

1. **JSON UTF-8**, un objeto por mensaje, sin envoltorios.
2. **Timestamp en epoch ms UTC**. Si tu fuente usa segundos o ISO-8601, el
   contrato los acepta al consumir, pero publica ms para evitar ambigüedad.
3. **Clave = `symbol`** al producir. Garantiza orden por símbolo.
4. **`symbol` normalizado**: `EURUSD`, no `EUR/USD`.
5. **No inventes campos obligatorios nuevos**. Los extra se ignoran.
6. **Consumidores**: commit manual después de procesar; tolera mensajes
   inválidos (log + descarte) para no bloquear la partición.
7. **Consumer group propio** por servicio. No reutilices el de la plataforma
   (`executor`, `algo-*`, `monitor`) salvo que quieras repartir carga.
8. **Idempotencia**: si publicas señales, no repitas la misma combinación
   `algo|symbol|side|timestamp|precio`; el executor la deduplica y no operará.

Contratos detallados: [`CONTRATOS.md`](CONTRATOS.md).

---

## 3. Publicar ticks (sustituir la ingesta)

Requisitos:

- Frecuencia recomendada: 1–10 ticks/s por símbolo. El replay real usa la
  velocidad histórica escalada (`REPLAY_SPEED`); el simulador de demo usa 2 Hz.
- `bid > 0`, `ask >= bid`, ambos finitos.
- `timestamp` de recepción en ms.

Ejemplo Python:

```python
import json, time
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:29092",
                     "enable.idempotence": True, "acks": "all"})

def publish(symbol: str, bid: float, ask: float) -> None:
    event = {"symbol": symbol, "bid": bid, "ask": ask,
             "timestamp": int(time.time() * 1000)}
    producer.produce("ticks", key=symbol.encode(),
                     value=json.dumps(event).encode())
    producer.poll(0)
```

Alternativas ya incluidas:

```bash
# replay de un CSV
docker compose run --rm --no-deps ingestor \
  python -m src.ingestor.main --source replay --file data/real/ticks_recent.csv --speed 120
```

Si tu fuente no es un CSV, implementa una clase con `run(publish, stop)` como
`SimulatedSource` y añádela al CLI de `src/ingestor/main.py`.

---

## 4. Consumir velas

Ejemplo mínimo (Python) en [`CONTRATOS.md`](CONTRATOS.md#5-ejemplos-de-consumo).

Recomendaciones:

- Filtra por `symbol` en el consumidor, no en Kafka (no hay tópicos por símbolo).
- La vela llega ~10–15 s después de cerrar el minuto; usa `inicio` como clave
  temporal, no la hora de llegada.
- Si necesitas agregaciones mayores (5 m, 1 h), agrupa tú o crea un job Spark
  aparte; no cambies la resolución de `velas`.
- Para almacenar, usa `inicio` como clave primaria y sé idempotente
  (`upsert`), porque puede haber reentregas tras un reinicio.

---

## 5. Publicar señales (traer tus estrategias)

Una señal es una **posición objetivo**, no una orden:

```json
{"id_algoritmo":"mi_estrategia_v1","symbol":"EURUSD","signal":"BUY","precio_referencia":1.0851,"timestamp":1795113072000}
```

Checklist:

- [ ] `id_algoritmo` único y estable; añade versión si cambias la lógica.
- [ ] `timestamp` = momento de la decisión (no el de la vela si ya pasó
      demasiado tiempo; el runner filtra señales > 180 s).
- [ ] `precio_referencia` = precio que viste; si difiere del mid actual más de
      15 pips, el executor rechaza (`price_deviation`).
- [ ] Respeta el cooldown y los límites (`config/executor.yaml`); el executor
      rechazará lo que no cumpla.
- [ ] Si tu algoritmo opera varios símbolos, publica una señal por símbolo.
- [ ] Si quieres que el executor use unidades distintas, añade tu
      `id_algoritmo` en `algo_overrides`.

Prueba rápida:

```bash
make consume-signals   # ver señales
docker compose logs -f executor
```

Si tu estrategia corre fuera de Docker, publica contra `localhost:29092`. Si
corre dentro, añade un servicio a Compose con la misma imagen
(`forex-algo/app:0.1.0`) o una propia; solo necesita `confluent-kafka`.

### Semántica que debes respetar

| Posición actual | Señal | Resultado |
|---|---|---|
| 0 | `BUY` | abre `+units` |
| `+units` | `BUY` | nada (`no_position_change`) |
| `+units` | `SELL` | cierra y abre `-units` (delta `-2*units`) |
| `-units` | `BUY` | cierra y abre `+units` |

---

## 6. Consumir órdenes

`orders` contiene aceptadas, rechazadas y fills. Úsalo para:

- auditoría y conciliación;
- alertas (p.ej. `status=REJECTED` con `message=daily_loss_limit`);
- dashboards de PnL;
- alimentar un OMS externo.

Campos: ver [`CONTRATOS.md`](CONTRATOS.md#4-orders-extensión-de-auditoría).

Un rechazo **no** es un fallo del sistema: es una decisión de riesgo. Registra
el `message` y no reintentes automáticamente la misma señal (está deduplicada).

---

## 7. Integrar un algoritmo propio en el repo

Si prefieres que tu estrategia viva en este repositorio (recomendado para
trazabilidad):

1. Crea `src/algorithms/mi_estrategia.py` con `@register` (ver `AGENTS.md`).
2. Añádela a `config/algorithms.yaml`.
3. Añade un servicio en `docker-compose.yml` copiando `algo-sma`.
4. Tests en `tests/test_algorithms.py`.
5. Entrada en `config/backtest.yaml` (datos reales en
   `data/real/candles/{symbol}_1m.csv`).
6. `make test && make lint && make smoke`.

Ventajas: warmup, backtest, métricas y despliegue ya resueltos.

---

## 8. Integrar desde otro lenguaje

El contrato es JSON plano, así que cualquier cliente Kafka sirve:

- **Java/Scala**: `org.apache.kafka:kafka-clients`.
- **Node/TypeScript**: `kafkajs`.
- **Go**: `segmentio/kafka-go`.
- **C#**: `Confluent.Kafka`.
- **Rust**: `rdkafka`.

Reglas idénticas: JSON, ms UTC, clave = símbolo, commit manual.

---

## 9. Pruebas de integración

```bash
# 1. Ver el tráfico
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic ticks --max-messages 3

# 2. Publicar una señal manual
echo '{"id_algoritmo":"integracion","symbol":"EURUSD","signal":"BUY","precio_referencia":1.0851,"timestamp":'$(date +%s%3N)'}' | \
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic signals

# 3. Ver el resultado
docker compose logs --tail=50 executor
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --max-messages 1
```

Checklist de aceptación:

- [ ] Mi productor publica con clave de símbolo.
- [ ] Mis timestamps son ms UTC.
- [ ] Mi consumidor hace commit tras procesar y tolera mensajes inválidos.
- [ ] Mi consumer group es distinto de los de la plataforma.
- [ ] No repito señales idénticas.
- [ ] Mi integración no escribe en `run/` ni `results/` de otros servicios.
- [ ] Si publico ticks, el spread es plausible (0,1–3 pips en EURUSD).

---

## 10. Antipatrones

- ❌ Publicar velas a mano en `velas` (rompe la garantía de Spark).
- ❌ Cambiar la resolución de `velas` en caliente.
- ❌ Usar `auto.commit=true` en consumidores que escriben estado.
- ❌ Reutilizar el consumer group `executor` desde otro servicio.
- ❌ Publicar señales con `timestamp` viejo y esperar que se ejecuten.
- ❌ Enviar órdenes directamente a IB saltándose el executor.
- ❌ Exponer Kafka (29092) o las UIs a Internet sin autenticación.
