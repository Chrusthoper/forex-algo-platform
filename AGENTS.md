# AGENTS.md

Guía para agentes de IA (y personas) que trabajen en este repositorio. Léela
antes de tocar código. El objetivo es que puedas orientarte, ejecutar y validar
cambios **sin credenciales externas** y sin romper los contratos de eventos.

---

## 1. Qué es este proyecto

Plataforma de trading algorítmico FX en modo **demo/paper**, con **datos reales**
por defecto:

```
Dukascopy (velas 1m)  →  backtesting + walk-forward
Dukascopy (ticks)     →  replay  ─┐
IB paper (ticks RT)   ────────────┴→  Kafka `ticks`
                                    →  Spark Structured Streaming → Kafka `velas`
                                    →  algoritmos (velas/ticks)   → Kafka `signals`
                                    →  executor (riesgo + dedupe) → paper/IB + `orders`
Kafka `ticks`+`velas` →  recorder  →  data/recorded/**/*.parquet
```

Regla de oro: **nunca producción**. El código bloquea puertos 4001/4003/7496 y
exige `IB_ACCOUNT_MODE=paper`. No elimines esas guardas.

---

## 2. Arranque en 60 segundos

```bash
make data-real   # descarga velas + ticks REALES de Dukascopy (varios minutos)
make up          # IB Gateway paper + ingesta/ejecución IB + recorder
make up-replay   # replay real + broker paper (sin credenciales IB)
make smoke       # verificación end-to-end
```

Sin red o para CI: `make demo` (datos sintéticos). No hay Python 3.12 ni Java en
el host: **todo se ejecuta en Docker**. Los comandos `make test`, `make lint`,
`make backtest` ya envuelven `docker compose run`.

URLs: Kafka UI <http://localhost:8080>, Spark UI <http://localhost:8081>.

---

## 3. Mapa del repositorio

| Ruta | Rol | Notas |
|---|---|---|
| `src/common/contracts.py` | Contratos `Tick`, `Candle`, `Signal`, `OrderEvent` + validación | **No cambiar campos sin versionar** |
| `src/common/timeutil.py` | epoch ms UTC, parseo tolerante, horario Forex | Todo timestamp interno es ms |
| `src/common/config.py` | YAML + expansión `${VAR:default}` | Usado por todos los servicios |
| `src/common/kafka_io.py` | Producer/Consumer JSON con commit manual | `enable.auto.commit=false` |
| `src/common/candles.py` | Agregador tick→vela (tests/backtest) | Misma definición que Spark |
| `src/ingestor/main.py` | CLI de ingesta (`replay`, `ib`, `sim`) | Punto de entrada del contenedor |
| `src/ingestor/dukascopy.py` | Descarga/decodifica velas y ticks `.bi5` reales | Cliente HTTPS keep-alive; caché |
| `src/ingestor/replay_source.py` | Reproduce un CSV de ticks reales contra Kafka | `--file`, `--speed`, `--loop` |
| `src/ingestor/ib_source.py` | Ticks desde TWS/IB Gateway | Requiere cuenta demo |
| `src/ingestor/sim_source.py` | Random walk con reversión | Solo `make demo`/CI |
| `src/ingestor/broker_guard.py` | Guardas paper-only | No relajar |
| `src/spark/candles_job.py` | Spark Streaming: ticks→velas | **Python 3.8 compatible** (imagen Spark) |
| `src/algorithms/base.py` | Interfaz `Algorithm` | `on_candle` / `on_tick` |
| `src/algorithms/registry.py` | Registro por `type` | `@register` |
| `src/algorithms/*.py` | SMA, RSI, Bollinger, tick momentum | Deterministas, sin I/O |
| `src/algorithms/runner.py` | Consumo Kafka + warmup + publicación | Un proceso por fuente |
| `src/executor/main.py` | Bucle señales→riesgo→orden | Publica en `orders` |
| `src/executor/risk.py` | Reglas puras de riesgo | Testeable sin Kafka |
| `src/executor/broker.py` | `PaperBroker`, `IBBroker` | Guardas demo en `IBBroker` |
| `src/executor/state.py` | SQLite: dedupe, órdenes, posiciones, PnL | Persistente en `run/` |
| `src/executor/market.py` | Cache de ticks en hilo aparte | Grupo consumer único |
| `src/backtest/engine.py` | Motor event-driven sin lookahead | Señal→apertura siguiente |
| `src/backtest/quality.py` | Duplicados, orden, huecos, OHLC, velas planas, outliers, spread | Aborta si hay errores |
| `src/backtest/metrics.py` | Win rate, PF, drawdown, expectancy, Sharpe con rf | Fórmulas del curso |
| `src/backtest/walkforward.py` | Rejilla fija + evaluación out-of-sample | Anti-overfitting |
| `src/backtest/run.py` | CLI de backtesting | `config/backtest.yaml` |
| `src/tools/recorder.py` | Histórico Parquet de ticks/velas | At-least-once |
| `src/tools/monitor.py` | Monitor de `signals`/`orders` | Solo lectura |
| `config/*.yaml` | Configuración declarativa | Editable sin rebuild |
| `docker-compose.yml` | Topología, healthchecks, perfiles | Servicio por algoritmo |
| `tests/` | 53 tests unitarios | `pytest` |
| `scripts/fetch_real_data.py` | Dukascopy → `data/real/` | `make data-real` |
| `scripts/gen_sample_data.py` | CSV sintéticos | Solo demo/CI |
| `scripts/smoke_test.py` | Prueba end-to-end | Requiere stack levantado |

---

## 4. Invariantes que no debes romper

1. **Timestamps**: epoch **milliseconds UTC** en todos los eventos. Al
   deserializar se aceptan segundos e ISO-8601, pero se normalizan a ms.
2. **`symbol`**: 6 letras mayúsculas sin separadores (`EURUSD`). Usa
   `normalize_symbol()`; nunca compares strings sin normalizar.
3. **Precio de vela**: mid `(bid + ask) / 2`, calculado en Spark y en
   `CandleBuilder`. Si cambias uno, cambia el otro. Las velas históricas de
   Dukascopy son BID: el backtest les suma `spread/2` (`price_basis: bid`).
4. **Semántica de señal**: `BUY` = posición objetivo `+units`, `SELL` =
   `-units`. No es una orden de compra/venta incremental. El ejecutor calcula
   `delta = target - position` y no opera si `|delta| < min_units`.
5. **Contratos**: los campos y nombres (`inicio`, `num_ticks`,
   `precio_referencia`, `id_algoritmo`) son parte de la API pública. Un cambio
   incompatible exige un tópico nuevo (p.ej. `signals.v2`).
6. **Demo only**: no añadas rutas que permitan puertos de producción ni
   `IB_ACCOUNT_MODE != paper`.
7. **Sin lookahead**: en backtest, una señal solo puede ejecutarse en la
   apertura de la vela **siguiente**.
8. **Determinismo**: los algoritmos no deben leer reloj, red ni ficheros dentro
   de `on_candle`/`on_tick`; reciben el timestamp en el evento.
9. **Un runner = una fuente**: no mezclar `velas` y `ticks` en el mismo proceso
   (el runner lo rechaza).
10. **Idempotencia**: el ejecutor deduplica por hash de la señal. No introduzcas
    aleatoriedad en el contenido de las señales.
11. **IB paper por defecto**: `make up` usa IB Gateway paper. Sin credenciales, `make up-replay` usa `data/real/ticks_recent.csv`.
    El sintético es solo `make demo`/CI. No cambies los defaults a `sim`.
12. **Calidad antes que resultado**: el backtest debe abortar ante errores de
    `quality.py`. No desactives `strict_quality` para "que pase".
13. **Sin fuga de información en walk-forward**: el tramo test no puede influir
    en la elección de parámetros del tramo train.

---

## 5. Flujo de trabajo recomendado

```bash
# 1. Cambiar código
# 2. Reconstruir la imagen Python (los contenedores NO montan src/)
docker compose build ingestor

# 3. Tests y lint
docker compose run --rm --no-deps ingestor pytest -q
docker compose run --rm --no-deps ingestor ruff check src tests scripts

# 4. Recrear el servicio afectado
docker compose up -d --force-recreate executor

# 5. Verificar
docker compose logs -f --tail=100 executor
make smoke

# 6. Backtest real (si hay datos)
make backtest
make recorded
```

**Importante**: `config/`, `data/`, `results/` y `run/` están montados como
volúmenes; `src/`, `tests/`, `scripts/` se **hornean** en la imagen. Cambiar
código sin rebuild no tiene efecto en los contenedores en ejecución.

La imagen Spark (`docker/spark/Dockerfile`) trae Python **3.8**: `candles_job.py`
no puede usar sintaxis 3.9+ (p.ej. `dict[str, int]` en runtime, `match`).
Mantén ese fichero compatible con 3.8.

---

## 6. Añadir un algoritmo

1. Crea `src/algorithms/mi_algoritmo.py`:

```python
from src.algorithms.base import Algorithm
from src.algorithms.registry import register
from src.common.contracts import Candle, Signal


@register
class MiAlgoritmo(Algorithm):
    name = "mi_algoritmo"      # valor de `type` en el YAML
    source = "velas"           # o "ticks"

    def __init__(self, algo_id, symbols, params=None):
        super().__init__(algo_id, symbols, params)
        self.window = self._pi("window", 20)

    def on_candle(self, candle: Candle) -> list[Signal]:
        if candle.symbol not in self.symbols:
            return []
        # ... estado interno ...
        return [self._signal(candle.symbol, "BUY", candle.close, candle.fin)]
```

2. Impórtalo en `src/algorithms/__init__.py` (para que se registre).
3. Añádelo a `config/algorithms.yaml` con `id`, `type`, `source`, `symbols`,
   `params`.
4. Añade un servicio en `docker-compose.yml` copiando `algo-sma` y cambiando
   `--only <id>`.
5. Añade tests en `tests/test_algorithms.py` con velas sintéticas.
6. Añade una entrada en `config/backtest.yaml` y valida con `make backtest`.
7. Si usa ventanas largas, el warmup de `config/algorithms.yaml` ya lo cubre
   (solo algoritmos de velas).

Reglas de diseño:

- Estado por símbolo (diccionario), nunca global.
- `on_candle` devuelve **solo** cuando la vela está cerrada; no emitas señales
  por cada vela.
- Aplica cooldown para evitar ráfagas.
- No lances excepciones por datos raros: devuelve `[]` y deja que el contrato
  valide.

---

## 7. Cambiar contratos o configuración

- **Añadir un campo opcional** a un evento: hazlo tolerante en
  `from_dict` (`data.get(...)`) y documenta el default en `docs/CONTRATOS.md`.
  Los consumidores antiguos ignoran campos extra.
- **Cambiar un campo existente o su significado**: crea un tópico nuevo y
  versiona el contrato. No rompas `ticks`/`velas`/`signals` en caliente.
- **Parámetros**: van en YAML, no en código. Se expanden variables de entorno
  con `${VAR:default}`.
- **Riesgo**: añade el campo en `RiskLimits`, su lectura en `from_config`, su
  comprobación en `RiskManager.evaluate` y un test en
  `tests/test_portfolio_risk.py`.

---

## 8. Verificación (definición de "hecho")

Un cambio está terminado cuando:

- [ ] `pytest -q` pasa (29+ tests).
- [ ] `ruff check src tests scripts` pasa.
- [ ] `docker compose config` no da errores.
- [ ] Si afecta al flujo en vivo: `make smoke` pasa.
- [ ] Si afecta a estrategia: `make backtest` genera informes y el resumen se
      puede leer en `results/backtest/<run_id>/summary.md`.
- [ ] Documentación actualizada (`README.md`, `AGENTS.md`, `docs/`).
- [ ] Sin secretos en el repo (`.env` está ignorado; usa `.env.example`).

---

## 9. Diagnóstico rápido

| Síntoma | Dónde mirar |
|---|---|
| No hay velas | `docker compose logs candles spark-worker spark-master`; offsets de `ticks` |
| Spark master unhealthy | healthcheck usa `curl http://localhost:8081/`; revisar logs del master |
| Algoritmo no emite | `docker compose logs algo-*`; ¿warmup cargó? ¿cruce ocurrió? |
| Señales rechazadas | `docker compose logs executor`; tabla de motivos en `docs/RUNBOOK.md` |
| Ejecutor sin datos | ¿ingestor publica `ticks`? ¿`MD_OFFSET_RESET=latest` y tick fresco? |
| Todo raro tras cambio | `make down && make up`; el estado SQLite está en `run/executor.db` |
| Reset total | `make reset` (borra volúmenes, SQLite y resultados; no los CSV) |

Comandos útiles:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell --bootstrap-server localhost:9092 --topic velas
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
docker compose logs --tail=100 -f candles executor algo-sma
```

---

## 10. Estilo y convenciones

- Python 3.12 para servicios; **3.8** para `src/spark/candles_job.py`.
- `ruff` con line-length 100, reglas `E,F,I,UP,B`; imports ordenados.
- Nombres de dominio en español donde el contrato lo exige (`velas`, `inicio`,
  `precio_referencia`, `id_algoritmo`); el resto en inglés.
- Logs estructurados con `extra={...}` para campos machine-readable.
- Comentarios y docstrings en español, concisos.
- No añadir dependencias sin actualizar `requirements.txt` y reconstruir.

---

## 11. Seguridad

- Nunca commitees `.env`, credenciales de IB, `run/executor.db` ni CSV.
- No ejecutes el stack con `BROKER=ib` sin `IB_ACCOUNT_MODE=paper`.
- El kill switch es `run/KILL` (configurable). Crear el fichero detiene nuevas
  órdenes sin apagar el proceso: `touch run/KILL`.
- Si detectas una ruta que permita trading real, **repórtalo y bloquéala**; es
  un bug crítico.
