# forex-algo-platform

Plataforma de trading algorítmico FX (EURUSD / GBPUSD) sobre **Kafka + Spark
Structured Streaming**, con **datos reales de mercado**, backtesting riguroso y
ejecución con **dinero ficticio** (paper trading).

> **Solo paper/demo.** No hay ninguna ruta a dinero real: el broker interno es
> `paper` y el broker IB exige cuenta demo (`IB_ACCOUNT_MODE=paper`) y bloquea
> los puertos de producción. Nada de esto es asesoramiento financiero.

---

## Qué demuestra

1. **Datos reales**: velas de 1 minuto y ticks bid/ask descargados de Dukascopy;
   IB paper como fuente opcional en tiempo real.
2. **Streaming real**: los ticks reales se reproducen contra Kafka, Spark agrega
   velas de 1 minuto y los algoritmos publican señales.
3. **Ejecución paper**: el executor aplica riesgo, deduplicación y estado, y
   opera con capital ficticio sobre precios reales.
4. **Backtesting honesto**: control de calidad del dato, métricas del documento
   (win rate, profit factor, max drawdown, expectancy, Sharpe con tasa libre de
   riesgo) y **walk-forward** con evaluación out-of-sample.
5. **Datos historizados**: el `recorder` guarda ticks y velas en Parquet para
   auditoría y backtests reproducibles.

---

## Flujo

```
 Dukascopy (velas 1m) ──▶ backtesting + walk-forward
 Dukascopy (ticks) ─────▶ replay ──▶ topic `ticks`
 IB paper (TWS/Gateway) ───────────▶ topic `ticks`
                                        │
                                        ▼
                              ┌───────────────────┐
                              │ Spark Structured  │──▶ topic `velas`
                              │ Streaming         │    OHLC 1 minuto
                              │ ticks → 1 minuto  │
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
                                  │
                                  ▼
                        ┌──────────────────┐
                        │    executor      │  riesgo + dedupe + SQLite
                        │ paper | IB demo  │──▶ topic `orders` (auditoría)
                        └──────────────────┘──▶ órdenes paper / IB demo

  topic `ticks` + `velas` ──▶ recorder ──▶ data/recorded/**/*.parquet
```

- **`ticks`**: mejor bid/ask por símbolo, epoch ms UTC.
- **`velas`**: agregación de 1 minuto con precio mid `(bid+ask)/2`.
- **`signals`**: intención de posición objetivo (`BUY` = `+units`, `SELL` = `-units`).
- **`orders`**: auditoría de órdenes aceptadas, rechazadas y fills.

Contratos completos en [`docs/CONTRATOS.md`](docs/CONTRATOS.md).

---

## Inicio rápido (IB paper)

Requisitos: Docker 24+ con Compose v2 y ~4 GB de RAM libres.

```bash
git clone https://github.com/Chrusthoper/forex-algo-platform.git
cd forex-algo-platform

cp .env.example .env   # rellena TWS_USERID, TWS_PASSWORD y VNC_SERVER_PASSWORD
make up                # IB Gateway paper + Kafka + Spark + 4 algoritmos + executor
make smoke             # tick → vela → señal → orden
```

`make up` levanta el perfil `ib` con IB Gateway en modo **paper**. Necesita
credenciales de una cuenta demo de IBKR; el objetivo comprueba que existan antes
de arrancar y, si faltan, explica cómo obtenerlas. El primer login puede pedir
2FA: conéctate por VNC a `localhost:5900` (clave `VNC_SERVER_PASSWORD`).

### Sin credenciales IB: replay real

```bash
make data-real    # descarga 15 días de velas + 6 h de ticks (Dukascopy)
make up-replay    # Kafka, Spark, replay real, 4 algoritmos, executor, recorder
make smoke        # tick → vela → señal → orden
```

`make data-real` tarda varios minutos: Dukascopy limita la tasa por conexión.
Los ficheros quedan en `data/real/` y se cachean; repetirlo solo descarga lo que
falte. Este camino no necesita IB y es el usado en CI y demostraciones.

Servicios web:

| Servicio | URL |
|---|---|
| Kafka UI | http://localhost:8080 |
| Spark Master UI | http://localhost:8081 |

Comprobaciones:

```bash
make ps
make topics
make consume-velas      # velas reales agregadas por Spark
make consume-signals    # señales de los algoritmos
make recorded           # Parquet historizado por el recorder
```

### Modo demo (sin red)

```bash
make demo    # datos sintéticos; útil para CI, docencia y pruebas offline
```

El sintético **no** se usa para conclusiones de estrategia: solo para validar la
tubería. CI y `make demo` siguen funcionando sin descargar nada.

### IB paper (tiempo real)

```bash
cp .env.example .env
# rellena TWS_USERID / TWS_PASSWORD / VNC_SERVER_PASSWORD de una cuenta PAPER
make up          # `make up-ib` sigue funcionando como alias
```

Cómo obtener las credenciales, 2FA, guardas y diagnóstico en
[`docs/IB_DEMO.md`](docs/IB_DEMO.md).

---

## Datos reales

| Fuente | Qué aporta | Uso |
|---|---|---|
| **Dukascopy** `BID_candles_min_1.bi5` | velas OHLC de 1 minuto (BID) | backtesting de periodos largos |
| **Dukascopy** `{HH}h_ticks.bi5` | ticks bid/ask con spread real | replay, stops/TP exactos, spread |
| **IB paper** | ticks en tiempo real | validación en condiciones reales |

- Todo se normaliza a **epoch ms UTC**.
- Las velas de Dukascopy son **BID**: el backtest reconstruye el mid sumando
  `spread/2` (`data.price_basis: bid`) y aplica el spread una sola vez.
- Se descartan las velas de relleno de fin de semana (volumen 0, precios
  congelados): no son datos de mercado.
- `data/real/metadata.json` guarda rango, conteos, spread mediano/p95 y el
  informe de calidad.

Regenerar:

```bash
make data-real REAL_DAYS=30 REAL_REPLAY_HOURS=12
```

---

## Calidad del dato

El backtest **aborta** si el dataset no cumple las reglas del documento
(`src/backtest/quality.py`):

| Comprobación | Nivel |
|---|---|
| sin duplicados de timestamp | error |
| orden cronológico estricto | error |
| timestamps alineados al minuto UTC y en rango razonable | error |
| OHLC coherente (`high ≥ open/close/low`, `low ≤ ...`) | error |
| precios > 0, bid/ask no cruzados | error |
| huecos inesperados en horario de mercado | error (≥ 30 min) / aviso |
| retornos de 1 minuto > 2 % | error |
| velas planas, precios congelados, OHLC repetido | aviso |
| spread > 10 pips, saltos > 50 pips, feed congelado | aviso |

El informe se escribe en `results/backtest/<run_id>/data_quality.json` y en
`data/real/metadata.json`. Para inspeccionar sin abortar:
`--no-strict-quality`.

---

## Backtesting

```bash
make backtest
# resultados en results/backtest/<run_id>/
#   summary.md / summary.csv / summary.json / data_quality.json
#   walkforward/<algo>_<symbol>/{walkforward.md,walkforward.json,folds.csv,trades.csv}
```

- Motor event-driven **sin lookahead**: la señal de una vela se ejecuta en la
  apertura de la siguiente.
- Costes: spread, slippage, comisión, stop-loss y take-profit.
- **Walk-forward**: optimiza una rejilla fija en `train_bars` y evalúa solo en
  `test_bars`; el resultado publicado es el agregado out-of-sample, junto con la
  estabilidad por folds.
- Métricas: win rate, profit factor (umbral 1,5), maximum drawdown, expectancy y
  Sharpe con tasa libre de riesgo anual (`risk_free_rate`, 4 % por defecto).

## Resultados reales (walk-forward)

Ejecución `20261125T170333Z` sobre **EURUSD**: 15.692 velas reales de 1 minuto
(Dukascopy, 2026-11-06 → 2026-11-20), 7 folds walk-forward (entrena 3 días,
evalúa 1 día), costes realistas (spread 0,3 pips medido en ticks, slippage 0,2
pips, comisión 20 USD/millón, SL 30 / TP 60, tasa libre de riesgo 4 %).

| Algoritmo | Trades | Win rate | Profit factor | Max drawdown | Expectancy | Sharpe | Folds positivos |
|---|---:|---:|---:|---:|---:|---:|---:|
| `sma_bt` | 11 | 18,18 % | 0,277 ❌ | −0,23 % | −16,72 USD (−6,25 pips) | −10,17 | 1/7 (14,3 %) |
| `rsi_bt` | 15 | 66,67 % | 0,904 ❌ | −0,15 % | −1,92 USD (−0,33 pips) | −3,00 | 3/7 (42,9 %) |
| `bollinger_bt` | 70 | 24,29 % | 0,551 ❌ | −0,63 % | −6,44 USD (−2,13 pips) | −12,70 | 2/7 (28,6 %) |

**Lectura honesta:** ninguno alcanza el umbral de profit factor ≥ 1,5. El RSI es
el más cercano (muchos aciertos pero pérdidas medias mayores), y todos pierden
tras costes. Con datos reales y walk-forward, el resultado correcto es este: las
estrategias de libro no tienen ventaja demostrable en dos semanas de 1 minuto.
El valor de la entrega es el **proceso** que lo detecta (calidad + out-of-sample),
no un número inflado. El contraste definitivo es el paper trading con precios
reales. Informes completos en `results/backtest/20261125T170333Z/`.

---

## Estructura del repositorio

```
.
├── AGENTS.md                    # guía operativa para agentes de IA
├── Makefile                     # data-real, up, demo, test, backtest...
├── docker-compose.yml           # Kafka, Spark, ingesta, algoritmos, executor, recorder
├── config/
│   ├── algorithms.yaml          # algoritmos en vivo + warmup real
│   ├── executor.yaml            # riesgo, unidades, broker, estado
│   └── backtest.yaml            # datos reales, costes, métricas y walk-forward
├── src/
│   ├── common/                  # contratos, tiempo UTC, config, Kafka, velas
│   ├── ingestor/
│   │   ├── dukascopy.py         # descarga y decodificación de .bi5 reales
│   │   ├── replay_source.py     # replay de ticks contra Kafka
│   │   ├── ib_source.py         # ticks de IB paper
│   │   └── sim_source.py        # sintético (solo demo/CI)
│   ├── spark/candles_job.py     # ticks → velas (Structured Streaming)
│   ├── algorithms/              # 4 algoritmos + runner
│   ├── executor/                # riesgo, portafolio, estado, brokers
│   ├── backtest/
│   │   ├── engine.py            # motor event-driven
│   │   ├── quality.py           # control de calidad del dato
│   │   ├── metrics.py           # win rate, PF, DD, expectancy, Sharpe
│   │   ├── walkforward.py       # optimización + evaluación out-of-sample
│   │   └── run.py               # CLI
│   └── tools/
│       ├── recorder.py          # ticks/velas → Parquet
│       └── monitor.py           # monitor de signals/orders
├── scripts/
│   ├── fetch_real_data.py       # Dukascopy → data/real/
│   ├── gen_sample_data.py       # datos sintéticos (demo/CI)
│   └── smoke_test.py            # prueba end-to-end
├── tests/                       # 53 tests
└── docs/                        # arquitectura, contratos, IB, backtesting, runbook
```

---

## Comandos habituales

```bash
make help             # lista de objetivos
make data-real        # descarga datos reales de Dukascopy
make up               # levanta todo con IB Gateway paper (requiere credenciales)
make up-replay        # levanta todo con replay real (sin credenciales IB)
make demo             # levanta todo con datos sintéticos
make down             # detiene contenedores (conserva volúmenes y estado)
make reset            # borra contenedores, volúmenes, SQLite y resultados
make logs             # logs de todos los servicios
make logs-candles     # logs de Spark master/worker/candles

make test             # pytest dentro del contenedor
make lint             # ruff check
make fmt              # ruff format
make backtest         # walk-forward sobre datos reales
make backtest-demo    # backtest simple sobre datos sintéticos
make smoke            # prueba end-to-end
make recorded         # resume los Parquet del recorder
```

---

## Algoritmos incluidos

| id | tipo | fuente | símbolo | lógica |
|---|---|---|---|---|
| `sma_eurusd` | `sma_crossover` | `velas` | EURUSD | cruce SMA 30/120 con filtro de amplitud y cooldown |
| `rsi_gbpusd` | `rsi_reversion` | `velas` | GBPUSD | salida de sobreventa/sobrecompra (RSI 30, 25/75) |
| `bollinger_eurusd` | `bollinger_breakout` | `velas` | EURUSD | ruptura de bandas (ventana 120, 2σ) |
| `tick_momentum_eurusd` | `tick_momentum` | `ticks` | EURUSD | desplazamiento del mid en ventana de ticks |

Cada algoritmo corre en su propio proceso. Son deterministas y sin estado
global, de modo que el mismo código se usa en vivo y en backtesting. Para añadir
uno nuevo: [`AGENTS.md`](AGENTS.md#6-añadir-un-algoritmo).

---

## Recorder (histórico propio)

El servicio `recorder` consume `ticks` y `velas` y escribe Parquet particionado:

```
data/recorded/topic=ticks/symbol=EURUSD/date=2026-11-25/part-0-1234-1240.parquet
```

- Compresión zstd y escritura atómica.
- Commit de offsets **después** de escribir (at-least-once).
- Configurable con `RECORDER_FLUSH_SECONDS`, `RECORDER_MAX_ROWS`,
  `RECORDER_OFFSET_RESET`.

Así el backtest puede usar datos capturados por la propia plataforma, no solo
Dukascopy.

---

## Control de riesgo

Antes de enviar cualquier orden, el ejecutor valida:

- símbolo permitido, horario de mercado y **kill switch** por fichero;
- frescura del tick (`max_tick_age_ms`) y spread máximo;
- desviación entre `precio_referencia` y el mid actual;
- notional, tamaño máximo de orden y unidades mínimas;
- rate limit, cooldown, máximo de órdenes abiertas;
- pérdida diaria máxima y señales aceptadas por algoritmo/día;
- deduplicación determinista persistida en SQLite;
- semántica de **posición objetivo**.

Cada rechazo se publica en `orders` con motivo legible. Tabla en
[`docs/RUNBOOK.md`](docs/RUNBOOK.md#5-motivos-de-rechazo).

---

## Documentación

| Documento | Contenido |
|---|---|
| [`docs/ARQUITECTURA.md`](docs/ARQUITECTURA.md) | componentes, flujo, decisiones y escalado |
| [`docs/CONTRATOS.md`](docs/CONTRATOS.md) | esquemas JSON, validación y versionado |
| [`docs/IB_DEMO.md`](docs/IB_DEMO.md) | cuenta demo de IB, TWS/Gateway y guardas |
| [`docs/BACKTESTING.md`](docs/BACKTESTING.md) | datos, calidad, métricas, walk-forward y limitaciones |
| [`docs/INTEGRACION_EQUIPOS.md`](docs/INTEGRACION_EQUIPOS.md) | integrar fuentes, algoritmos o consumidores |
| [`docs/RUNBOOK.md`](docs/RUNBOOK.md) | operación diaria, incidentes y recuperación |
| [`AGENTS.md`](AGENTS.md) | mapa del repo y reglas para agentes de IA |

---

## Verificación

Todo lo anterior se comprobó ejecutando la plataforma, no en un entorno aislado:

| Comprobación | Comando | Resultado |
|---|---|---|
| Suite de pruebas | `docker compose run --rm --no-deps ingestor pytest` | 53 passed |
| Lint | `docker compose run --rm --no-deps ingestor ruff check src tests scripts` | All checks passed |
| Compose (perfil IB) | `cp .env.example .env && docker compose --profile ib config --quiet` | válido |
| Guarda de credenciales | `make ib-check` sin credenciales | aborta con guía (exit 2) |
| Backtest walk-forward | `make backtest` sobre `data/real/` | 15.692 velas EURUSD, 7 folds |
| Servicios | `make ps` | 11 servicios en `running` |

Los mismos comandos forman el CI (`.github/workflows/ci.yml`): calidad en cada
push y smoke end-to-end con Docker fuera de PRs.

---

## Estado y limitaciones conocidas

- La ruta `BROKER=ib` / `INGEST_SOURCE=ib` se validó con el arnés de la propia
  plataforma: perfil `ib` en Compose, guarda `make ib-check` (aborta con guía si
  faltan credenciales), API y VNC restringidos a `127.0.0.1`, y 2FA con relogin
  automático. La sesión en vivo se activa rellenando `TWS_USERID` /
  `TWS_PASSWORD` / `VNC_SERVER_PASSWORD` en `.env`; sin ellas el camino
  reproducible es `make up-replay`.
- Dukascopy limita la tasa (~10–20 s por fichero nuevo); la descarga inicial
  tarda varios minutos y queda cacheada.
- Las velas son BID; el spread se modela con el valor medido en ticks. Para
  stops/TP exactos, usar el modo `ticks`.
- Dukascopy devolvió 503 persistente para GBPUSD el 2026-11-12 (velas y ticks);
  el walk-forward publicado usa solo EURUSD para no incluir un hueco. GBPUSD
  sigue soportado y activo en el stack en vivo.
- Un solo broker Kafka (KRaft) y un solo worker de Spark: suficiente para demo,
  no para alta disponibilidad.
- `tick_momentum` usa solo el desplazamiento del mid: el contrato no incluye
  tamaños, así que no hay order-flow imbalance.
- Los resultados de backtest no se versionan (`results/` está en `.gitignore`).

---

## Licencia

MIT. Ver [`LICENSE`](LICENSE).
