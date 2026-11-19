# Arquitectura

Documento de diseño: qué hace cada componente, por qué está separado así y qué
decisiones se tomaron. Para operarlo, ver [`RUNBOOK.md`](RUNBOOK.md); para los
esquemas exactos, [`CONTRATOS.md`](CONTRATOS.md).

---

## 1. Vista general

```
┌──────────────────────────────────────────────────────────────────────────┐
│                              docker compose                              │
│                                                                          │
│  ┌──────────┐   ticks   ┌────────────────────┐   velas   ┌────────────┐  │
│  │ ingestor │──────────▶│ Spark Streaming    │──────────▶│ algoritmos │  │
│  │ sim/ib/  │           │ ticks → 1 minuto   │           │ de velas   │  │
│  │ replay   │           └────────────────────┘           └─────┬──────┘  │
│  └────┬─────┘                    │                            │         │
│       │                          │ (mismo topic)              │         │
│       │                          ▼                            │         │
│       │                   ┌────────────┐                      │         │
│       └──────────────────▶│ algoritmo  │                      │         │
│             ticks         │ de ticks   │                      │         │
│                           └─────┬──────┘                      │         │
│                                 └──────────┬──────────────────┘         │
│                                            ▼ signals                    │
│                                    ┌──────────────┐                     │
│                                    │   executor   │                     │
│                                    │ riesgo+estado│                     │
│                                    └───┬──────┬───┘                     │
│                                        │      │ orders (auditoría)       │
│                                        ▼      ▼                         │
│                                   paper/IB  Kafka                       │
│                                                                          │
│  Kafka (KRaft) · Kafka UI · Spark master/worker · monitor                │
└──────────────────────────────────────────────────────────────────────────┘
```

Todos los procesos son **stateless respecto a Kafka** salvo por:
- el checkpoint de Spark (en volumen `spark-checkpoints`),
- los offsets de los consumer groups,
- el estado del ejecutor (SQLite en `run/executor.db`).

---

## 2. Componentes

### 2.1 Kafka (KRaft)

- Imagen `apache/kafka:3.9.1`, un solo nodo con roles `broker,controller`.
- Listeners: `PLAINTEXT://kafka:9092` (interno) y `EXTERNAL://localhost:29092`
  (host).
- 3 particiones por tópico, replicación 1 (demo).
- `kafka-init` crea `ticks`, `velas`, `signals`, `orders` de forma idempotente.
- Retención 72 h.

**Por qué 3 particiones**: permite paralelismo futuro y mantiene el orden por
símbolo (la clave del mensaje es el símbolo, así que todos los ticks de EURUSD
caen en la misma partición y se procesan en orden).

### 2.2 Ingesta

`src/ingestor/main.py` selecciona la fuente con `--source` / `INGEST_SOURCE`:

| Fuente | Clase | Uso |
|---|---|---|
| `sim` | `SimulatedSource` | demo sin credenciales; random walk con reversión y cambios de régimen |
| `ib` | `IBMarketDataSource` | ticks reales de TWS/IB Gateway **paper** |
| `replay` | `ReplaySource` | reproduce `data/sample_ticks.csv` a velocidad configurable |

Contrato de salida: `ticks {symbol,bid,ask,timestamp}`. La ingesta IB aplica
`TICK_THROTTLE_MS` para no saturar Kafka y descarta ticks con bid/ask no
finitos o cruzados.

### 2.3 Spark Structured Streaming

`src/spark/candles_job.py`:

1. Lee `ticks` con `startingOffsets` configurable (`latest` por defecto).
2. Parsea JSON con esquema estricto, filtra símbolos `^[A-Z]{6}$` y precios
   válidos, y calcula `price = (bid+ask)/2`.
3. `withWatermark(event_time, 10 seconds)` y `groupBy(symbol, window 1 minute)`
   con `first/max/min/last/count`.
4. Emite en **append** a `velas` ~10 s después del cierre del minuto.
5. Checkpoint en `/checkpoints/candles` para exactamente-una-vez a nivel de
   Spark (idempotencia del sink Kafka activada).

Detalles:

- El job corre con `spark-submit` en modo standalone contra `spark-master`.
- `spark.driver.host=candles` y puertos fijos de driver/block manager para que
  el worker pueda devolver resultados.
- Los JARs de Kafka están horneados en la imagen: no hay descargas en runtime.
- **Python 3.8**: la imagen base de Spark lo impone. No usar sintaxis moderna.

### 2.4 Algoritmos

`Algorithm` (en `src/algorithms/base.py`) expone:

```python
on_candle(candle) -> list[Signal]
on_tick(tick)     -> list[Signal]
```

- **Deterministas**: sin reloj, sin red, sin ficheros.
- **Estado por símbolo** en diccionarios internos.
- **Registro** por `type` con `@register`; el YAML elige el tipo.
- `runner.py` consume **una sola fuente** por proceso (`velas` o `ticks`), aplica
  warmup opcional y publica en `signals`.
- Filtro `ALGO_SIGNAL_MAX_AGE_MS` (180 s por defecto): descarta señales viejas
  para no operar sobre historia al arrancar o tras un reinicio.

**Warmup** (`config/algorithms.yaml → warmup`): al arrancar, carga las últimas
`bars` velas de un CSV y las pasa por `on_candle` sin publicar señales. Permite
que ventanas largas (SMA 30/120, Bollinger 120) estén calientes desde el primer
minuto. Solo aplica a algoritmos de velas.

Un proceso por algoritmo (`algo-sma`, `algo-rsi`, ...) aísla fallos: si un
algoritmo se cae, los demás siguen. Además, cada uno tiene su consumer group.

### 2.5 Ejecutor

`src/executor/main.py` orquesta:

1. **Cache de mercado** (`market.py`): hilo que consume `ticks` con un grupo
   único por instancia y guarda el último bid/ask por símbolo.
2. **Consumo de señales** (`signals`) con commit manual.
3. **Deduplicación**: hash SHA-1 determinista de
   `algo|symbol|side|timestamp|precio` (24 hex). Persistido en SQLite.
4. **Riesgo** (`risk.py`, puro): valida símbolo, frescura, spread, desviación,
   rate limit, cooldown, pérdida diaria, límites de posición/notional y
   semántica de posición objetivo.
5. **Broker** (`broker.py`): `PaperBroker` (fill inmediato contra bid/ask) o
   `IBBroker` (market order a IB demo con guardas).
6. **Estado** (`state.py`): órdenes, señales vistas, posiciones y PnL diario.
7. **Auditoría**: publica cada orden/rechazo/fill en `orders`.

**Semántica de posición objetivo**: si ya estás largo `+25k` y llega otro `BUY`
con objetivo `+25k`, el delta es 0 → rechazo `no_position_change`. Un `SELL`
genera delta `-50k` (cierra y abre corto) si los límites lo permiten.

**Reconciliación**: con `BROKER=ib`, al arrancar se leen las posiciones de IB y
se sobrescribe el estado local.

### 2.6 Monitor

`src/tools/monitor.py` imprime en consola las señales y órdenes en tiempo real.
Es un consumidor de solo lectura con su propio grupo.

---

## 3. Decisiones de diseño

| Decisión | Alternativa descartada | Motivo |
|---|---|---|
| Kafka como bus central | llamadas directas entre procesos | desacoplo, replay, auditoría, escalado |
| Spark para velas | agregación en Python | ventanas event-time y watermark robustas; ejercicio real de streaming |
| Un proceso por algoritmo | runner único multi-algoritmo | aislamiento de fallos y despliegues independientes |
| Señales = posición objetivo | señales incrementales | idempotencia y recuperación tras reinicios |
| Dedupe por hash | exigir `id` en el contrato | el contrato no trae id; el hash evita reoperar |
| SQLite para estado | Redis/Postgres | cero dependencias extra para demo; suficiente y durable |
| Broker `paper` interno | exigir IB siempre | demo inmediata sin credenciales |
| Dos brokers tras una interfaz | acoplar a IB | tests y desarrollo sin red |
| Warmup desde CSV | esperar horas | demos y validación inmediata |
| Backtest event-driven propio | vectorbt/backtrader | control exacto de costes y semántica, sin lookahead |

---

## 4. Entrega y garantías

- **At-least-once** en consumo (commit manual tras procesar).
- **Idempotencia** en el ejecutor por hash de señal + `INSERT OR IGNORE`.
- **Exactamente-una-vez** en el sink Kafka de Spark (checkpoint + idempotencia).
- **Orden por símbolo** garantizado por clave de partición = símbolo.
- **Reinicio seguro**: el ejecutor recarga posiciones y PnL de SQLite.

---

## 5. Escalado y evolución

Camino natural si el proyecto crece:

1. **Kafka**: 3+ brokers, replicación 3, `min.insync.replicas=2`.
2. **Spark**: más workers y `spark.cores.max`; o migrar a un cluster gestionado.
3. **Algoritmos**: escalar horizontalmente añadiendo particiones (más símbolos)
   o separando por símbolo con la misma clave.
4. **Estado del ejecutor**: mover de SQLite a Postgres si hay varias instancias
   (hoy el ejecutor es singleton por diseño).
5. **Observabilidad**: exponer métricas Prometheus (latencia, señales/min,
   rechazos por motivo, PnL) y alertas.
6. **Datos**: sustituir sintéticos por históricos reales y añadir validación de
   calendario de mercado.

---

## 6. Riesgos conocidos

- **Singleton del ejecutor**: dos instancias con el mismo `EXECUTOR_GROUP`
  reparten señales; con grupos distintos duplicarían órdenes. No escalar sin
  rediseñar el estado.
- **Reloj**: todo depende de timestamps UTC; desfases grandes provocan rechazos
  por `stale_market_data` o señales ignoradas.
- **Datos sintéticos**: el simulador no reproduce spreads ni huecos reales.
- **IB no probado en vivo**: falta validación con credenciales demo.
- **Sin autenticación** en Kafka UI ni Spark UI: solo para local.
