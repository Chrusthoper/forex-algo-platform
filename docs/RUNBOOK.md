# Runbook operativo

Guía para operar la plataforma día a día y resolver incidentes. Para el diseño,
ver [`ARQUITECTURA.md`](ARQUITECTURA.md).

---

## 1. Arranque y parada

```bash
# Arranque estándar: IB Gateway paper + ingesta/ejecución en IB
# (requiere TWS_USERID/TWS_PASSWORD en .env)
make up

# Arranque con replay de ticks REALES + broker paper (sin credenciales IB)
make data-real   # solo la primera vez (o al ampliar histórico)
make up-replay

# Arranque sin red / docencia (datos sintéticos)
make demo

# Estado
make ps
docker compose ps

# Parada (conserva volúmenes, SQLite y resultados)
make down

# Parada destructiva: borra volúmenes, SQLite, kill switch y resultados
make reset
```

`make reset` **no** borra los datos de `data/`: los sintéticos se regeneran con
`make data` y los reales con `make data-real` (la caché `.bi5` evita
re-descargar lo que ya existe).

### 1.1 Datos reales

```bash
make data-real                          # 15 días de velas + 6 h de ticks
make data-real REAL_DAYS=30 REAL_REPLAY_HOURS=12
ls data/real/candles data/real/ticks
cat data/real/metadata.json             # rango, conteos, spread y calidad
```

Si falla un día concreto (Dukascopy devuelve 503 o tarda), vuelve a ejecutar el
comando: solo descarga lo que falte. El backtest abortará si queda un hueco
inesperado en horario de mercado.

---

## 2. Comprobaciones de salud

```bash
# Servicios y healthchecks
docker compose ps

# Tópicos
make topics

# ¿Hay velas?
make consume-velas

# ¿Hay señales?
make consume-signals

# ¿Hay órdenes?
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --max-messages 5

# ¿El recorder está historizando?
make recorded

# Prueba end-to-end (tick → vela → señal → orden)
make smoke
```

Latencia esperada: una vela aparece ~10–15 s después de cerrar el minuto
(watermark 10 s + trigger 5 s).

---

## 3. Logs

```bash
make logs                 # todos, con follow
make logs-candles         # Spark master/worker/candles
docker compose logs -f --tail=100 executor
docker compose logs -f --tail=100 algo-sma algo-rsi algo-bollinger algo-momentum
docker compose logs -f --tail=100 ingestor
docker compose logs -f --tail=100 recorder
```

Con `LOG_FORMAT=json` los logs son JSON line-delimited, con `service`, `level`,
`msg` y campos extra (`signal_id`, `order_id`, `reason`). Útil para grep/jq:

```bash
docker compose logs --no-log-prefix executor | jq -c 'select(.level=="WARNING")'
```

---

## 4. Kill switch

Detiene **nuevas órdenes** sin apagar el proceso:

```bash
touch run/KILL
# ... investigar ...
rm run/KILL
```

Con el kill switch activo, cada señal se rechaza con `kill_switch_activo` y se
publica en `orders`. El executor sigue consumiendo y actualizando posiciones.

Para detener todo de inmediato: `docker compose stop executor`.

---

## 5. Motivos de rechazo

Cada rechazo se publica en `orders` con `status=REJECTED` y `message`.

| Motivo | Significado | Acción |
|---|---|---|
| `duplicate_signal` | misma señal ya vista | normal; no es un error |
| `no_position_change` | la posición ya es la objetivo | normal |
| `symbol_not_allowed` | símbolo fuera de `symbols` | revisar config |
| `market_closed` | fuera de horario | normal si `enforce_market_hours=true` |
| `no_market_data` | aún no hay tick del símbolo | esperar o revisar ingesta |
| `stale_market_data:...ms` | tick más viejo que `max_tick_age_ms` | revisar ingesta/reloj |
| `spread_too_wide:...` | spread > `max_spread_pips` | mercado ilíquido; esperar |
| `price_deviation:...` | señal lejos del mid | algoritmo desfasado o datos delayed |
| `too_many_open_orders:N` | órdenes abiertas en broker | esperar fills |
| `rate_limit:N/min` | demasiadas órdenes por minuto | bajar frecuencia del algoritmo |
| `cooldown:...ms` | demasiado pronto tras la última orden | normal |
| `daily_loss_limit:...` | pérdida diaria superada | **parar y revisar** |
| `algo_daily_limit:N` | límite de señales/día del algoritmo | revisar estrategia |
| `order_below_min_units` | delta < `min_units` | revisar `units`/`lot_step` |
| `kill_switch_activo` | existe `run/KILL` | borrar si procede |

Contar rechazos por motivo:

```bash
docker compose logs --no-log-prefix executor | grep "signal rechazada" | \
  sed 's/.*motivo=//' | sort | uniq -c | sort -rn
```

---

## 6. Incidentes

### 6.1 Kafka no arranca o está unhealthy

```bash
docker compose logs --tail=200 kafka
docker compose ps kafka
```

- Si el volumen quedó corrupto en una demo: `make reset` (borra datos).
- El healthcheck lista tópicos contra `localhost:9092`; tarda ~20 s en estar
  healthy.
- `kafka-init` debe terminar con código 0; si falla, los servicios que dependen
  de él no arrancan.

### 6.2 Spark master unhealthy

El healthcheck usa `curl -sf http://localhost:8081/`. Si falla:

```bash
docker compose logs --tail=200 spark-master
docker compose up -d --force-recreate spark-master
```

Comprueba que el worker se registró:

```bash
docker compose logs spark-worker | grep -i "successfully registered"
```

### 6.3 No se generan velas

1. ¿Hay ticks?
   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
     --bootstrap-server localhost:9092 --topic ticks
   ```
2. ¿El job de Spark está vivo y procesando?
   ```bash
   docker compose logs --tail=100 candles | grep -E "batch=|ERROR|Exception"
   ```
3. ¿Checkpoint corrupto tras un cambio incompatible?
   ```bash
   docker compose stop candles
   docker compose run --rm candles rm -rf /checkpoints/candles   # o borra el volumen
   docker compose up -d candles
   ```
   Ojo: reprocesará desde `STARTING_OFFSETS` (`latest` por defecto).
4. ¿Watermark/trigger? Una vela necesita que avance el event-time; si no llegan
   ticks nuevos, no se emite.

### 6.4 Un algoritmo no emite señales

- Es normal si no se cumple la condición (cruce, RSI, ruptura). Revisa
  `docker compose logs algo-X`.
- ¿Warmup cargó? Busca `warmup <id>: N velas historicas`.
- ¿La vela llega? `make consume-velas`.
- ¿Señal descartada por antigüedad? Busca `signal historica ignorada` con
  `LOG_LEVEL=DEBUG`.
- Prueba en seco con velas históricas:
  ```bash
  docker compose run --rm --no-deps algo-sma \
    python -m src.algorithms.runner --config config/algorithms.yaml \
    --only sma_eurusd --offset earliest --max-age-ms 0 --dry-run --group debug-sma
  ```

### 6.5 El executor no opera

1. ¿Llegan señales? `make consume-signals`.
2. ¿Hay tick fresco del símbolo? El executor necesita `ticks` recientes.
3. ¿Rechazos? Ver tabla de motivos.
4. ¿Posición ya en objetivo? `no_position_change` es normal.
5. ¿Kill switch? `ls run/KILL`.
6. ¿Estado inconsistente? `sqlite3 run/executor.db "select * from positions;"`.

### 6.6 Datos reales incompletos

Síntomas: `quality.py` aborta con `unexpected_gaps`, `invalid_candle_rows` o
`duplicate_timestamps`; el backtest no arranca.

```bash
cat data/real/metadata.json | jq '.quality'
# Reintentar solo lo que falta (la caché conserva lo descargado)
make data-real
# Inspección sin abortar (deja constancia en data_quality.json)
docker compose run --rm --no-deps ingestor python -m src.backtest.run \
  --config config/backtest.yaml --no-strict-quality
```

Causas típicas: un día con 503, un festivo con hueco real (revisar calendario),
o mezclar CSV de zonas horarias distintas (todo debe ser UTC).

### 6.7 Recorder sin ficheros

```bash
make recorded
docker compose logs --tail=100 recorder
ls -R data/recorded | head
```

- Si no hay ticks/velas, el problema está antes (ingesta/Spark).
- Si `RECORDER_ENABLED=false`, el proceso sale de inmediato.
- Con `RECORDER_OFFSET_RESET=latest` solo captura lo que llegue tras arrancar;
  usa `earliest` para recuperar el topic.
- Los ficheros se escriben cada `RECORDER_FLUSH_SECONDS` o al llegar a
  `RECORDER_MAX_ROWS`.

### 6.8 IB no conecta

Ver [`IB_DEMO.md`](IB_DEMO.md#7-diagnóstico). Causas típicas: sesión cerrada,
API deshabilitada, puerto incorrecto, `IB_CLIENT_ID` duplicado, cuenta real en
lugar de paper.

Si `make up` se detiene antes de arrancar con `necesita credenciales demo`, es
la guarda de `ib-check`: faltan `TWS_USERID`/`TWS_PASSWORD` en `.env` o no se ha
creado la cuenta paper en IBKR Client Portal. Sin credenciales usa
`make up-replay`.

### 6.9 Discrepancia de posiciones

Con `BROKER=ib`, al reiniciar el executor reconcilia desde IB y sobrescribe
SQLite. Con `BROKER=paper`, la fuente de verdad es SQLite:

```bash
docker compose stop executor
sqlite3 run/executor.db "select * from positions;"
# Si hay que corregir a mano, hazlo con el executor parado y documenta el cambio.
docker compose start executor
```

### 6.10 Checkpoint de Spark corrupto tras reiniciar

Síntoma en `docker compose logs candles`:

```
java.io.FileNotFoundException: File file:/checkpoints/candles/state/0/2/1.delta does not exist
```

Spark guarda el estado del streaming en el volumen `spark-checkpoints`. Si el
proceso se paró a mitad de un commit, el checkpoint queda inconsistente. No es
un problema de datos: se borra solo el checkpoint y el job reprocesa desde
`latest`.

```bash
docker compose stop candles
docker compose rm -f candles
docker volume rm forex-algo_spark-checkpoints
docker compose up -d candles
```

No borra `data/`, `run/` ni `results/`. Solo se pierden las ventanas en curso.

---

## 7. Backup y restauración

Qué merece la pena conservar:

| Ruta | Contenido | ¿Versionar? |
|---|---|---|
| `config/` | configuración | sí (Git) |
| `run/executor.db` | estado, órdenes, PnL | backup, no Git |
| `results/backtest/` | informes | backup opcional, no Git |
| `data/real/` | velas y ticks reales | regenerables/cacheados, no Git |
| `data/recorded/` | Parquet historizado | backup si se usa para investigación |
| `data/*.csv` | datos sintéticos | regenerables |
| volúmenes Kafka/Spark | topics/checkpoints | efímeros en demo |

Backup:

```bash
docker compose stop executor
cp run/executor.db "backup-executor-$(date +%Y%m%dT%H%M%S).db"
docker compose start executor
```

Restauración: para el executor, copia el `.db` y arranca. Para empezar de cero:
`make reset`.

---

## 8. Actualizar código o configuración

| Cambio | Acción |
|---|---|
| `config/*.yaml` | reiniciar el servicio afectado (`up -d --force-recreate`) |
| `src/`, `tests/`, `scripts/` | `docker compose build ingestor` y recrear |
| `docker/spark/Dockerfile` | `docker compose build spark-master` y recrear Spark + candles |
| `requirements*.txt` | rebuild de la imagen Python |
| `docker-compose.yml` | `docker compose up -d --force-recreate` |

Antes de desplegar:

```bash
make test
make lint
make smoke
```

---

## 9. Checklist diario (demo)

- [ ] `docker compose ps` sin servicios en `unhealthy` ni reinicios.
- [ ] Latencias: velas de hace < 2 min en `velas`.
- [ ] Señales recientes y sin ráfagas anómalas.
- [ ] Rechazos solo por motivos esperados (`no_position_change`, `cooldown`).
- [ ] PnL del día dentro del límite (`max_daily_loss_usd`).
- [ ] Posiciones cuadradas o intencionadas.
- [ ] Disco y memoria del host razonables.
- [ ] `run/KILL` ausente (si no debe estar activo).

---

## 10. Escalado y mantenimiento

- **Retención**: 72 h en Kafka. Si necesitas más, cambia
  `KAFKA_LOG_RETENTION_HOURS` y recrea.
- **Particiones**: 3 por tópico. Aumentar solo con plan de rebalanceo.
- **Consumer lag**:
  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --describe --all-groups
  ```
- **Reset de offsets** (solo demo): para un grupo concreto, para el servicio,
  `--reset-offsets --to-latest --execute`, arranca.
- **Limpieza**: `docker system prune` para imágenes huérfanas; no borres
  volúmenes si quieres conservar estado.
