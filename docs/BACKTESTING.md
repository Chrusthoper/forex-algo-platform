# Backtesting y validación

Una estrategia no es buena porque parezca lógica: debe demostrar resultados
consistentes **con datos históricos** y **en condiciones reales** (paper trading
con precios reales). Este documento describe cómo la plataforma afronta ambos
escenarios y qué garantías ofrece.

```bash
make data-real     # velas reales + ticks reales de Dukascopy
make backtest      # walk-forward sobre datos reales
make up-replay     # contraste en vivo: replay real + executor paper
```

---

## 1. Datos

### 1.1 Velas de 1 minuto (recomendado para periodos largos)

Dukascopy publica un fichero diario `BID_candles_min_1.bi5` con 1.440 registros:

```
uint32  segundos desde las 00:00 UTC
uint32  open
uint32  close
uint32  low
uint32  high
float32 volumen
```

- Precios enteros escalados: `1e5` para EURUSD/GBPUSD, `1e3` para JPY.
- El mes de la URL va **indexado desde 0** (`/2026/09/` = octubre).
- Las velas son **BID**. El backtest reconstruye el mid sumando `spread/2`
  (`data.price_basis: bid`) para que el motor aplique el cruce del spread una
  sola vez.
- Los fines de semana Dukascopy rellena con velas planas y volumen 0; se
  **descartan** en la decodificación. No son datos de mercado.

Salida: `data/real/candles/{SYMBOL}_1m.csv`

```csv
symbol,inicio,open,high,low,close,num_ticks
EURUSD,1795026180000,1.08482,1.08497,1.08482,1.08496,31
```

### 1.2 Ticks bid/ask (stops y take-profit exactos)

`{HH}h_ticks.bi5` contiene los cambios de bid/ask de cada hora (20 bytes por
registro). Se usan para:

- medir el **spread real** (mediano y p95) que alimenta el backtest;
- replay contra Kafka para el contraste en vivo;
- simulación tick a tick de stops/TP cuando se necesita precisión exacta.

Salida: `data/real/ticks/{SYMBOL}_recent.csv` y `data/real/ticks_recent.csv`.

### 1.3 Calidad obligatoria

`src/backtest/quality.py` implementa la lista del documento:

| Regla | Implementación | Nivel |
|---|---|---|
| Sin duplicados | timestamps de vela únicos; ticks idénticos | error / aviso |
| Orden cronológico estricto | se valida el orden original antes de ordenar | error |
| Zona horaria clara | epoch ms UTC, alineado al minuto | error |
| Sin valores ilógicos | precios > 0, rango 2000–2100, bid/ask no cruzados | error |
| Coherencia OHLC | `high ≥ max(open,close,low)`, `low ≤ min(...)` | error |
| Sin velas planas | ratio de velas planas y rachas congeladas | aviso |
| Sin huecos inesperados | huecos en horario de mercado (calendario Forex) | error / aviso |
| Outliers | retornos de 1 min > 0,5 % (aviso) o > 2 % (error) | aviso / error |
| Spread anómalo | spread mediano, p95, máximos y spread > 10 pips | aviso |

El informe queda en:

- `data/real/metadata.json` (descarga);
- `results/backtest/<run_id>/data_quality.json` (backtest).

Con `strict_quality: true` (por defecto) el backtest **aborta** ante cualquier
error. `--no-strict-quality` permite inspeccionar un dataset dudoso, dejando
constancia en el informe.

---

## 2. Configuración

`config/backtest.yaml`:

```yaml
data:
  path: data/real/candles/{symbol}_1m.csv
  format: candles            # candles | ticks
  symbol: EURUSD
  price_basis: bid           # bid | mid
  strict_quality: true

execution:
  initial_cash: 100000
  units: 25000
  spread_pips: 0.3           # mediana medida en ticks reales (p95 0,6)
  slippage_pips: 0.2
  commission_per_million: 20.0
  max_position_units: 50000
  stop_loss_pips: 30
  take_profit_pips: 60
  risk_free_rate: 0.04       # tasa libre de riesgo anual
  min_profit_factor: 1.5

walkforward:
  enabled: true
  train_bars: 4320           # 3 días
  test_bars: 1440            # 1 día
  step_bars: 1440
  warmup_bars: 300
  min_trades: 3
  objective: profit_factor
  param_grid:
    sma_crossover: { fast: [15, 30, 50], slow: [90, 120, 180], min_gap_pips: [0.2, 0.5] }
    # ...
```

- Cada algoritmo puede fijar su `symbol`; si no, se usa `data.symbol`.
- `params` es idéntico al runner en vivo.
- Variables de entorno: `BACKTEST_INITIAL_CASH`, `BACKTEST_UNITS`,
  `BACKTEST_RISK_FREE_RATE`.

CLI:

| Flag | Efecto |
|---|---|
| `--config` | YAML alternativo |
| `--data` | CSV o plantilla con `{symbol}` |
| `--format candles\|ticks` | formato de entrada |
| `--symbol` | símbolo por defecto |
| `--algo ID` | repetible; filtra algoritmos |
| `--out DIR` | directorio raíz de salida |
| `--walk-forward / --no-walk-forward` | fuerza o desactiva |
| `--strict-quality / --no-strict-quality` | aborta o solo avisa |
| `--no-chart` | omite `equity.png` |

---

## 3. Motor de ejecución

Para cada vela `t` (en orden):

1. Si hay una señal pendiente de `t-1`, se ejecuta **en `open` de `t`**.
2. Si hay posición y `t > entry_bar`, se comprueban stop-loss / take-profit con
   `low`/`high` de `t` (stop primero: criterio conservador).
3. Se marca a mercado el equity con `close` de `t`.
4. Se llama `algo.on_candle(t)`; una señal queda **pendiente** para `t+1`.

Al final, si queda posición abierta, se cierra al `close` de la última vela.

### Costes

```
apertura: fill = open + signo * (spread/2 + slippage) * pip
cierre:   fill = price - signo * (spread/2 + slippage) * pip
comisión: unidades * fill / 1_000_000 * commission_per_million   (por lado)
```

Stop-loss y take-profit no vuelven a aplicar spread (el nivel ya lo incluye),
pero sí slippage. Si el precio abre más allá del stop, se llena a la apertura
(peor caso), no al nivel teórico.

### Sin lookahead

- El algoritmo solo ve velas cerradas hasta `t`.
- La orden se ejecuta con el `open` de `t+1`, desconocido al decidir.
- No se usan `high`/`low` de la vela de decisión para entrar.
- El warmup solo alimenta indicadores con velas **anteriores** al tramo evaluado
  y no genera operaciones.

---

## 4. Métricas

`src/backtest/metrics.py` calcula sobre la curva de equity y los trades
cerrados. Sean `N` operaciones, `W` ganadoras y `L` perdedoras:

| Métrica | Fórmula / definición |
|---|---|
| `win_rate_pct` | `W / N * 100` |
| `profit_factor` | `suma(ganancias) / |suma(pérdidas)|` |
| `profit_factor_pass` | `profit_factor ≥ 1,5` (umbral del documento) |
| `max_drawdown_pct` | `min(equity / cummax(equity) − 1) * 100` |
| `expectancy` | `P(win) * avg_win − P(loss) * |avg_loss|` |
| `expectancy_pips` | PnL medio por operación expresado en pips |
| `sharpe` | `(media(retorno_diario) − rf/252) / std(retorno_diario) * √252` |
| `sortino` | igual que Sharpe pero con desviación de los excesos negativos |
| `calmar` | retorno anualizado / |max drawdown| |
| `benchmark_buy_hold_pct` | retorno de comprar y mantener el símbolo |
| `exposure_pct` | % de velas con posición abierta |

`risk_free_rate` es **anual** y en tanto por uno (0,04 = 4 %). Se divide entre
252 para obtener la tasa diaria. `sharpe` es `null` si hay menos de dos retornos
diarios o volatilidad cero: no se inventa un valor.

Un win rate alto no implica rentabilidad; por eso el resumen incluye profit
factor, drawdown y expectancy. Un profit factor < 1,5 se marca explícitamente
como no atractivo para seguir pruebas.

---

## 5. Walk-forward

El walk-forward combate el overfitting y el data snooping:

```
|---- train ----|-- test --|
          |---- train ----|-- test --|
                    |---- train ----|-- test --|
```

- Se optimiza una **rejilla fija y pequeña** declarada en el YAML.
- El tramo `test` es siempre posterior y **no se usa** para elegir parámetros.
- El resultado que se publica es el **agregado out-of-sample**: trades, equity,
  win rate, PF, drawdown, expectancy y Sharpe de todos los tramos test.
- Se reporta la **estabilidad**: folds positivos, folds con PF ≥ 1,5, PF medio
  train vs test y peor/mejor fold.
- El número de combinaciones se registra (`grid_size`) para hacer explícito el
  riesgo de data snooping. La rejilla no se amplía mirando resultados.

Salida:

```
results/backtest/<run_id>/walkforward/<algo>_<symbol>/
  walkforward.md       # métricas OOS + estabilidad + tabla de folds
  walkforward.json     # todo, incluyendo parámetros por fold
  folds.csv
  trades.csv
```

`walkforward.enabled: true` es el valor por defecto de `make backtest`. Para un
análisis exploratorio rápido: `--no-walk-forward`.

---

## 6. Errores de validación y cómo se tratan

| Error | Riesgo | Mitigación en este proyecto |
|---|---|---|
| **Overfitting** | parámetros que solo funcionan en la muestra | walk-forward con rejilla pequeña y evaluación OOS |
| **Look-ahead bias** | usar el cierre de la vela para decidir y ejecutar en ella | señal → apertura de la vela siguiente; warmup anterior |
| **Survivorship bias** | analizar solo activos que sobrevivieron | universo fijo y explícito; el walk-forward publicado usa EURUSD (serie completa) y no se extrapola a otros activos |
| **Data snooping** | probar hipótesis hasta encontrar casualidad | rejilla declarada antes de mirar, `grid_size` visible, OOS separado |
| **Costes irreales** | ignorar spread/comisión/slippage | spread medido en ticks, comisión y slippage configurables |
| **Datos sucios** | huecos, duplicados, velas planas | `quality.py` con aborto ante errores |
| **Muestra corta** | pocos trades | `min_trades` y estabilidad por folds; el resumen muestra `trades` |

Además, el contraste en vivo (replay real + executor paper) detecta problemas
que el backtest no ve: latencia, rechazos de riesgo, spread en tiempo real y
comportamiento del ejecutor.

---

## 7. Resultados de la ejecución real

Ejecución de referencia: `results/backtest/20261125T170333Z/`.

- **Datos**: EURUSD, 15.692 velas reales de 1 minuto de Dukascopy
  (2026-11-06 00:00 → 2026-11-20 21:59 UTC). Calidad: 0 errores, 1 aviso
  (`repeated_ohlc` en 110 velas, inevitable en minutos sin apenas movimiento).
- **Costes**: spread 0,3 pips (mediana medida sobre 14.097 ticks reales; p95
  1,1), slippage 0,2 pips, comisión 20 USD/millón, SL 30 / TP 60.
- **Walk-forward**: 7 folds, `train_bars=4320` (3 días), `test_bars=1440`
  (1 día), rejillas de 18/18/6 combinaciones según algoritmo.
- **Tasa libre de riesgo**: 4 % anual.

| Algoritmo | Trades | Win rate | PF | PF ≥ 1,5 | Max DD | Expectancy | Sharpe | Folds positivos |
|---|---:|---:|---:|:---:|---:|---:|---:|---:|
| `sma_bt` | 11 | 18,18 % | 0,277 | ❌ | −0,23 % | −16,72 USD | −10,17 | 14,3 % |
| `rsi_bt` | 15 | 66,67 % | 0,904 | ❌ | −0,15 % | −1,92 USD | −3,00 | 42,9 % |
| `bollinger_bt` | 70 | 24,29 % | 0,551 | ❌ | −0,63 % | −6,44 USD | −12,70 | 28,6 % |

Conclusión: **ninguna estrategia supera el umbral del documento**. El RSI acierta
el 66,7 % pero con pérdidas medias mayores que las ganancias; Bollinger opera
mucho y paga el coste; SMA cruza tarde. El agregado out-of-sample es negativo en
los tres casos.

Esto no invalida la plataforma: valida el proceso. Un backtest que solo publica
resultados buenos suele esconder overfitting o costes irreales. Aquí el sistema
**aborta** si el dato no cumple las reglas, **separa** train/test y **marca**
explícitamente el profit factor por debajo del umbral. La siguiente validación
es el paper trading con el replay de ticks reales (`make up-replay`), que añade
latencia, rechazos de riesgo y spread variable.

Reproducir:

```bash
make data-real     # velas + ticks reales (cacheado)
make backtest      # walk-forward completo
ls results/backtest/<run_id>/walkforward/*/walkforward.md
```

---

## 8. Limitaciones

- Modelo de ejecución simple: órdenes a mercado, sin parciales ni cola.
- Sin coste de financiación (swap) ni gap de fin de semana explícito.
- Sin modelado de liquidez: se asume llenado al precio + coste.
- En velas de 1 minuto, si stop y take-profit se tocan en la misma vela, el
  orden de comprobación es conservador (stop primero).
- Sharpe anualiza con 252 días; FX cotiza ~5 días/semana.
- Las velas BID + spread modelado no capturan variaciones intra-minuto del
  spread. Para eso, usar ticks.
- El histórico de Dukascopy es real, pero no es el flujo exacto de tu broker:
  el contraste definitivo es IB paper.
- Dukascopy devolvió 503 persistente para GBPUSD el 2026-11-12 (velas y ticks).
  Para no publicar un walk-forward con un hueco de 24 h, la ejecución de
  referencia usa solo EURUSD. GBPUSD sigue soportado por la plataforma y activo
  en el stack en vivo.

---

## 9. Reproducir

```bash
make data-real                       # velas + ticks reales
make backtest                        # walk-forward + informes
make backtest-demo                   # sintético, solo para comparar la tubería
docker compose run --rm --no-deps ingestor python -m src.backtest.run \
  --config config/backtest.yaml --format ticks \
  --data data/real/ticks_recent.csv --symbol EURUSD --no-walk-forward
```

El backtest tick a tick agrega los ticks a velas de 1 minuto con el mismo
`CandleBuilder` que usa el resto del sistema, y valida el spread real.
