# Contratos de eventos

Los tópicos de Kafka son la **API pública** de la plataforma. Este documento es
la referencia normativa: si algo no coincide con lo aquí descrito, es un bug.

- Codificación: JSON UTF-8, un objeto por mensaje.
- Timestamps: **epoch milliseconds UTC** (`int`). Al deserializar se aceptan
  segundos (`< 1e11`) e ISO-8601, pero se normalizan a ms.
- `symbol`: 6 letras mayúsculas (`EURUSD`, `GBPUSD`). Se aceptan variantes de
  entrada (`eur/usd`, `eur-usd`, ` eurusd `) y se normalizan.
- Clave de partición: `symbol` en todos los tópicos.
- Campos extra: se ignoran (evolución backwards compatible).

---

## 1. `ticks`

Mejor bid/ask por símbolo.

```json
{"symbol":"EURUSD","bid":1.08492,"ask":1.08508,"timestamp":1795113071926}
```

| Campo | Tipo | Obligatorio | Reglas |
|---|---|---|---|
| `symbol` | string | sí | 6 letras, normalizado |
| `bid` | number | sí | `> 0`, finito |
| `ask` | number | sí | `> 0`, finito, `ask >= bid` |
| `timestamp` | int/ISO | sí | epoch ms UTC (se aceptan s) |

Derivados (no se publican):

- `mid = (bid + ask) / 2`
- `spread_pips = (ask - bid) / pip_size(symbol)`; pip = `0.0001` salvo JPY
  (`0.01`).

Productor: `ingestor`. Consumidores: Spark (`candles`), algoritmos de ticks,
cache de mercado del ejecutor, monitor.

---

## 2. `velas`

Velas de 1 minuto agregadas por Spark.

```json
{"symbol":"EURUSD","inicio":1795112580000,"open":1.08482,"high":1.08497,"low":1.08482,"close":1.08496,"num_ticks":31}
```

| Campo | Tipo | Obligatorio | Reglas |
|---|---|---|---|
| `symbol` | string | sí | 6 letras |
| `inicio` | int | sí | inicio del minuto, epoch ms UTC, múltiplo de 60 000 |
| `open` | number | sí | `> 0`, primer mid del minuto |
| `high` | number | sí | `>= max(open, close, low)` |
| `low` | number | sí | `<= min(open, close, high)` |
| `close` | number | sí | `> 0`, último mid del minuto |
| `num_ticks` | int | sí | `>= 1` |

Derivados:

- `fin = inicio + 60_000` (propiedad `Candle.fin`).
- El precio de referencia de la vela es `close` (= mid).

Productor: `candles` (Spark). Consumidores: algoritmos de velas, backtesting
(indirectamente), monitor.

**Nota sobre emisión**: Spark usa watermark de 10 s y trigger de 5 s; una vela
se publica aproximadamente 10–15 s después de cerrar el minuto. No asumas que
`inicio` es “ahora”.

---

## 3. `signals`

Intención de **posición objetivo**.

```json
{"id_algoritmo":"sma_eurusd","symbol":"EURUSD","signal":"BUY","precio_referencia":1.08517,"timestamp":1795113072000}
```

| Campo | Tipo | Obligatorio | Reglas |
|---|---|---|---|
| `id_algoritmo` | string | sí | no vacío; identifica el algoritmo y su configuración de unidades |
| `symbol` | string | sí | 6 letras |
| `signal` | string | sí | `BUY` o `SELL` (se normaliza a mayúsculas) |
| `precio_referencia` | number | sí | `> 0`; precio observado al decidir |
| `timestamp` | int | sí | momento de la decisión, epoch ms UTC |

Semántica:

- `BUY` → posición objetivo `+units` (largo).
- `SELL` → posición objetivo `-units` (corto).
- `units` se resuelve en el ejecutor (`algo_overrides` o `default_units`).
- **No** es una orden incremental. Si la posición ya es la objetivo, no se opera
  (`no_position_change`).

Productor: `runner` de algoritmos. Consumidor: `executor`.

**Deduplicación**: el contrato no trae id. El ejecutor calcula

```
sha1("id_algoritmo|symbol|signal|timestamp|precio_referencia(8 decimales)")[:24]
```

y persiste la clave en `seen_signals`. Reenviar exactamente la misma señal no
genera una segunda orden. Si necesitas reenviar una señal “igual” con intención
nueva, cambia `timestamp` (o `precio_referencia`).

---

## 4. `orders` (extensión de auditoría)

No forma parte del contrato mínimo pedido, pero es la traza operativa.

```json
{"order_id":"paper-9aea65035ac4","signal_id":"062677500c8f95db2cfd7003","id_algoritmo":"smoke_test","symbol":"EURUSD","side":"BUY","quantity":50000.0,"status":"FILLED","fill_price":1.08506,"timestamp":1795113071926,"message":"exec=paper-9aea65035ac4"}
```

| Campo | Tipo | Reglas |
|---|---|---|
| `order_id` | string | id del broker (`paper-*`, id numérico IB, `rej-*`, `err-*`) |
| `signal_id` | string | hash de la señal origen |
| `id_algoritmo` | string | algoritmo que la originó |
| `symbol` | string | 6 letras |
| `side` | string | `BUY` / `SELL` |
| `quantity` | number | unidades absolutas ejecutadas/solicitadas |
| `status` | string | `FILLED`, `SUBMITTED`, `REJECTED` |
| `fill_price` | number/null | precio medio si hubo fill |
| `timestamp` | int | epoch ms |
| `message` | string | motivo de rechazo o detalle |

Productor: `executor`. Consumidores: monitor, auditoría, sistemas externos.

---

## 5. Ejemplos de consumo

### Python (`confluent-kafka`)

```python
from confluent_kafka import Consumer
import json

consumer = Consumer({
    "bootstrap.servers": "localhost:29092",
    "group.id": "mi-servicio",
    "auto.offset.reset": "latest",
    "enable.auto.commit": False,
})
consumer.subscribe(["velas"])

while True:
    msg = consumer.poll(1.0)
    if msg is None or msg.error():
        continue
    candle = json.loads(msg.value())
    print(candle["symbol"], candle["close"])
    consumer.commit(message=msg, asynchronous=False)
```

### CLI

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic signals --from-beginning --max-messages 5
```

### Publicar una señal de prueba

```bash
echo '{"id_algoritmo":"manual","symbol":"EURUSD","signal":"BUY","precio_referencia":1.0851,"timestamp":'$(date +%s%3N)'}' | \
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic signals
```

---

## 6. Compatibilidad y versionado

| Cambio | Compatible | Acción |
|---|---|---|
| Añadir campo opcional | sí | documentar; consumidores lo ignoran |
| Añadir campo obligatorio | no | tópico nuevo (`*.v2`) |
| Renombrar/cambiar tipo | no | tópico nuevo |
| Cambiar semántica de `BUY/SELL` | no | tópico nuevo + migración |
| Cambiar resolución de vela | no | tópico nuevo (`velas_5m`) |

Reglas:

1. Los productores no deben eliminar campos existentes.
2. Los consumidores deben tolerar campos extra y usar defaults en `from_dict`.
3. Un cambio incompatible se despliega en paralelo con el tópico nuevo y se
   migra a los consumidores antes de retirar el viejo.

---

## 7. Validación en código

- `src/common/contracts.py`: dataclasses inmutables con validación en
  `__post_init__`; `from_dict` tolerante; `to_json` compacto.
- `src/common/timeutil.py`: `parse_timestamp` acepta ms, s e ISO-8601.
- Los mensajes inválidos se descartan con log y commit (no bloquean la
  partición).

Tests de referencia: `tests/test_contracts.py`.
