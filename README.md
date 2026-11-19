# forex-algo-platform

Plataforma de trading algorítmico FX (EURUSD / GBPUSD) sobre **Kafka + Spark
Structured Streaming + Interactive Brokers en cuenta demo**. Todo corre en
contenedores, con contratos de eventos estables, control de riesgo previo a la
orden y backtesting event-driven sin lookahead.

> **Solo demo.** La plataforma está diseñada para cuentas *paper* de IB
> (TWS/Gateway demo) o para el broker `paper` interno. El código bloquea
> puertos de producción (4001/4003/7496) y exige `IB_ACCOUNT_MODE=paper`.
> Nada de esto es asesoramiento financiero ni está listo para dinero real.

---

## Flujo

```
                 ┌──────────────┐
   IB paper ────▶│  ingestor    │──▶ topic `ticks`
   simulador ───▶│ (ticks)      │    {symbol,bid,ask,timestamp}
   replay CSV ──▶└──────────────┘
                                        │
                                        ▼
                              ┌───────────────────┐
                              │ Spark Structured  │
                              │ Streaming         │──▶ topic `velas`
                              │ ticks → 1 minuto  │    {symbol,inicio,open,high,low,close,num_ticks}
                              └───────────────────┘
                                        │
                    ┌───────────────────┴───────────────────┐
                    ▼                                       ▼
          ┌──────────────────┐                    ┌──────────────────┐
          │ algoritmos velas │                    │ algoritmos ticks │
          │ SMA/RSI/Bollinger│                    │ tick_momentum    │
          └────────┬─────────┘                    └────────┬─────────┘
                   └──────────────┬────────────────────────┘
                                  ▼
                          topic `signals`
                {id_algoritmo,symbol,signal,precio_referencia,timestamp}
                                  │
                                  ▼
                        ┌──────────────────┐
                        │    executor      │  riesgo + dedupe + estado SQLite
                        │ paper | IB demo  │──▶ topic `orders` (auditoría)
                        └──────────────────┘──▶ órdenes a IB paper / fill paper
```

- **`ticks`**: mejor bid/ask por símbolo, timestamp epoch ms UTC.
- **`velas`**: agregación de 1 minuto con precio mid `(bid+ask)/2`.
- **`signals`**: intención de posición objetivo (`BUY` = `+units`, `SELL` = `-units`).
- **`orders`**: extensión de auditoría (órdenes aceptadas, rechazadas y fills).

Los contratos completos están en [`docs/CONTRATOS.md`](docs/CONTRATOS.md).

---

## Inicio rápido (sin credenciales de IB)

Requisitos: Docker 24+ con Compose v2 y ~4 GB de RAM libres.

```bash
git clone <URL-del-repo> forex-algo-platform
cd forex-algo-platform

make init     # crea .env, genera CSV sintéticos y construye imágenes
make up       # levanta Kafka, Spark, ingesta, 4 algoritmos, executor y monitor
```

Servicios web:

| Servicio | URL |
|---|---|
| Kafka UI | http://localhost:8080 |
| Spark Master UI | http://localhost:8081 |
| Spark Application UI (driver `candles`) | http://localhost:4040 (solo desde el contenedor) |

Comprobaciones:

```bash
make ps
make topics
make consume-velas      # 5 velas generadas por Spark
make consume-signals    # 5 señales de los algoritmos
make smoke              # prueba end-to-end: tick → vela → señal → orden
```

El modo por defecto no necesita IB: la ingesta es un **simulador** de random
walk y el broker es **`paper`** (fills inmediatos contra el bid/ask del flujo).
La cuenta demo de IB es opcional y se activa con `make up-ib` (ver
[`docs/IB_DEMO.md`](docs/IB_DEMO.md)).

---

## Estructura del repositorio

```
.
├── AGENTS.md                  # guía operativa para agentes de IA
├── README.md
├── Makefile                   # atajos: init, up, test, lint, backtest, smoke...
├── docker-compose.yml         # topología completa
├── docker/
│   ├── python/Dockerfile      # imagen de ingesta, algoritmos, executor, tools
│   └── spark/Dockerfile       # Spark 3.5.3 + JARs de Kafka horneados
├── config/
│   ├── algorithms.yaml        # algoritmos activos, parámetros y warmup
│   ├── executor.yaml          # riesgo, unidades, broker, estado
│   └── backtest.yaml          # datos, costes y algoritmos de backtest
├── src/
│   ├── common/                # contratos, tiempo, config, Kafka, velas
│   ├── ingestor/              # fuentes: sim, IB paper, replay CSV
│   ├── spark/candles_job.py   # ticks → velas (Structured Streaming)
│   ├── algorithms/            # base, registro, 4 algoritmos, runner
│   ├── executor/              # riesgo, portafolio, estado, brokers
│   ├── backtest/              # motor, métricas, informes, CLI
│   └── tools/monitor.py       # monitor de signals/orders por consola
├── scripts/
│   ├── gen_sample_data.py     # datos sintéticos reproducibles
│   └── smoke_test.py          # prueba end-to-end
├── tests/                     # pytest (29 tests)
└── docs/                      # arquitectura, contratos, IB, backtesting, runbook
```

---

## Comandos habituales

```bash
make help          # lista de objetivos
make up            # levanta todo (simulador + paper)
make up-ib         # levanta todo con IB Gateway demo en contenedor
make down          # detiene contenedores (conserva volúmenes y estado)
make reset         # borra contenedores, volúmenes, SQLite y resultados
make logs          # logs de todos los servicios
make logs-candles  # logs de Spark master/worker/candles

make test          # pytest dentro del contenedor
make lint          # ruff check
make fmt           # ruff format
make backtest      # backtesting con config/backtest.yaml
make smoke         # prueba end-to-end
make data          # regenera data/sample_*.csv
```

---

## Algoritmos incluidos

| id | tipo | fuente | símbolo | lógica |
|---|---|---|---|---|
| `sma_eurusd` | `sma_crossover` | `velas` | EURUSD | cruce SMA 30/120 con filtro de amplitud y cooldown |
| `rsi_gbpusd` | `rsi_reversion` | `velas` | GBPUSD | salida de sobreventa/sobrecompra (RSI 30, 25/75) |
| `bollinger_eurusd` | `bollinger_breakout` | `velas` | EURUSD | ruptura de bandas (ventana 120, 2σ) |
| `tick_momentum_eurusd` | `tick_momentum` | `ticks` | EURUSD | desplazamiento del mid en ventana de ticks |

Cada algoritmo corre en su propio proceso (`docker compose` un servicio por
algoritmo) para aislar fallos y escalar de forma independiente. Los algoritmos
son **deterministas y sin estado global**, de modo que el mismo código se usa en
vivo y en backtesting.

Para añadir uno nuevo: [`AGENTS.md`](AGENTS.md#6-añadir-un-algoritmo).

---

## Backtesting

El motor es event-driven y **no tiene lookahead**: la señal de una vela se
ejecuta en la apertura de la vela siguiente, con spread, slippage, comisión,
stop-loss y take-profit configurables.

```bash
make backtest
# resultados en results/backtest/<run_id>/
#   summary.md / summary.csv / summary.json
#   <algo>_<symbol>/{report.md,metrics.json,trades.csv,equity.csv,equity.png}
```

Resultados de referencia sobre datos **sintéticos** (60 días, EURUSD/GBPUSD):

| algoritmo | símbolo | PnL neto | retorno | Sharpe | trades |
|---|---|---:|---:|---:|---:|
| `sma_bt` (30/120) | EURUSD | +1.792,01 | +1,79 % | 2,899 | 45 |
| `rsi_bt` (30, 25/75) | GBPUSD | +1.603,31 | +1,60 % | 2,229 | 35 |
| `bollinger_bt` (120) | EURUSD | +6.664,40 | +6,66 % | 10,549 | 372 |

> Estos números **no son una promesa**: provienen de datos sintéticos y de una
> única muestra. Sirven para validar la tubería y comparar configuraciones, no
> para decidir operar. Detalles y advertencias en
> [`docs/BACKTESTING.md`](docs/BACKTESTING.md).

---

## Control de riesgo

El ejecutor aplica, antes de enviar cualquier orden:

- símbolo permitido, horario de mercado opcional y **kill switch** por fichero;
- datos de mercado frescos (`max_tick_age_ms`) y spread máximo;
- desviación máxima entre `precio_referencia` y el mid actual;
- límite de notional, tamaño máximo de orden y unidades mínimas;
- rate limit por minuto, cooldown por algoritmo/símbolo y máximo de órdenes abiertas;
- pérdida diaria máxima y máximo de señales aceptadas por algoritmo/día;
- deduplicación determinista de señales (hash) persistida en SQLite;
- semántica de **posición objetivo**: solo se opera si la posición cambia.

Cada rechazo se publica en `orders` con un motivo legible
(`spread_too_wide`, `stale_market_data`, `daily_loss_limit`, ...). Tabla de
motivos en [`docs/RUNBOOK.md`](docs/RUNBOOK.md#5-motivos-de-rechazo).

---

## Documentación

| Documento | Contenido |
|---|---|
| [`docs/ARQUITECTURA.md`](docs/ARQUITECTURA.md) | componentes, flujo, decisiones y escalado |
| [`docs/CONTRATOS.md`](docs/CONTRATOS.md) | esquemas JSON, validación, semántica y versionado |
| [`docs/IB_DEMO.md`](docs/IB_DEMO.md) | cuenta demo de IB, TWS/Gateway, guardas y diagnóstico |
| [`docs/BACKTESTING.md`](docs/BACKTESTING.md) | metodología, costes, métricas y limitaciones |
| [`docs/INTEGRACION_EQUIPOS.md`](docs/INTEGRACION_EQUIPOS.md) | integrar otras fuentes, algoritmos o consumidores |
| [`docs/RUNBOOK.md`](docs/RUNBOOK.md) | operación diaria, incidentes y recuperación |
| [`AGENTS.md`](AGENTS.md) | mapa del repo y reglas para agentes de IA |

---

## Estado y limitaciones conocidas

- El camino `BROKER=ib` / `INGEST_SOURCE=ib` está implementado y protegido, pero
  **no se ha probado contra TWS/Gateway real** por falta de credenciales demo.
- El simulador y los CSV son **sintéticos**: no reproducen microestructura real.
- Un solo broker Kafka (KRaft) y un solo worker de Spark: suficiente para demo,
  no para alta disponibilidad.
- `tick_momentum` usa solo el desplazamiento del mid porque el contrato de tick
  no incluye tamaños (no hay order-flow imbalance).
- Los resultados de backtest no se versionan (`results/` está en `.gitignore`).

---

## Licencia

MIT. Ver [`LICENSE`](LICENSE).
