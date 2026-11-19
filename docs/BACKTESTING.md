# Backtesting

El backtesting usa **el mismo código de algoritmo** que corre en vivo. El motor
es event-driven, procesa vela a vela y **no tiene lookahead**: la señal que
emite una vela se ejecuta en la apertura de la vela siguiente.

```bash
make backtest
# o directamente
docker compose run --rm --no-deps ingestor \
  python -m src.backtest.run --config config/backtest.yaml
```

Salida en `results/backtest/<run_id>/`:

```
summary.md / summary.csv / summary.json
sma_bt_EURUSD/{report.md,metrics.json,trades.csv,equity.csv,equity.png}
rsi_bt_GBPUSD/...
bollinger_bt_EURUSD/...
```

`results/` está en `.gitignore`: los informes se regeneran.

---

## 1. Datos

### 1.1 Velas (recomendado)

CSV con columnas:

```csv
symbol,inicio,open,high,low,close,num_ticks
EURUSD,1795026180000,1.08482,1.08497,1.08482,1.08496,31
```

- `inicio`: epoch **ms** UTC (también se aceptan segundos o ISO-8601).
- Precios = mid `(bid+ask)/2`.
- `num_ticks` es informativo.

`make data` genera `data/sample_candles.csv` (60 días de velas de 1 minuto para
EURUSD y GBPUSD, ~86.400 velas por símbolo).

### 1.2 Ticks

CSV `symbol,bid,ask,timestamp`. El motor agrega a velas de 1 minuto con
`src/common/candles.py` antes de ejecutar. Útil para probar el camino
tick→vela y para replay.

```bash
docker compose run --rm --no-deps ingestor python -m src.backtest.run \
  --config config/backtest.yaml --data data/sample_ticks.csv --format ticks --symbol EURUSD
```

### 1.3 Datos reales

Exporta tus datos con las mismas columnas. Si tus timestamps están en segundos
o ISO-8601, el cargador los normaliza. No mezcles zonas horarias: todo se
interpreta como UTC.

---

## 2. Configuración

`config/backtest.yaml`:

```yaml
data:
  path: data/sample_candles.csv
  format: candles          # candles | ticks
  symbol: EURUSD

execution:
  initial_cash: 100000
  units: 25000
  spread_pips: 0.8         # coste de cruzar el spread (mitad por lado)
  slippage_pips: 0.2
  commission_per_million: 20.0
  max_position_units: 50000
  stop_loss_pips: 0         # 0 = desactivado
  take_profit_pips: 0       # 0 = desactivado

algorithms:
  - id: sma_bt
    type: sma_crossover
    symbol: EURUSD
    params: { fast: 30, slow: 120, min_gap_pips: 0.3, cooldown_bars: 10 }
  # ...

output_dir: results/backtest
```

- Cada entrada puede fijar su propio `symbol`; si no, se usa `data.symbol`.
- `params` es idéntico a lo que usa el runner en vivo.
- Variables de entorno: `BACKTEST_INITIAL_CASH`, `BACKTEST_UNITS`.

CLI:

| Flag | Efecto |
|---|---|
| `--config` | YAML alternativo |
| `--data` | CSV alternativo |
| `--format candles\|ticks` | formato de entrada |
| `--symbol` | símbolo por defecto |
| `--algo ID` | repetible; filtra algoritmos |
| `--out DIR` | directorio raíz de salida |
| `--no-chart` | omite `equity.png` |

---

## 3. Cómo ejecuta el motor

Para cada vela `t` (en orden):

1. Si hay una señal pendiente de `t-1`, se ejecuta **en `open` de `t`**.
2. Si hay posición y `t > entry_bar`, se comprueban stop-loss / take-profit
   usando `low`/`high` de `t`.
3. Se marca a mercado el equity con `close` de `t`.
4. Se llama `algo.on_candle(t)`; si emite señal, queda **pendiente** para `t+1`.

Al final, si queda posición abierta, se cierra al `close` de la última vela con
motivo `end`.

### Costes

Apertura:

```
fill = open + sign * (spread_pips/2 + slippage_pips) * pip
```

Cierre:

```
fill = price - sign * (spread_pips/2 + slippage_pips) * pip
```

Comisión por lado:

```
commission = unidades * fill / 1_000_000 * commission_per_million
```

Stop-loss y take-profit se ejecutan con `apply_spread=False` (el precio de
disparo ya incluye el nivel), pero sí aplican slippage.

### Sin lookahead

- El algoritmo solo ve velas cerradas hasta `t`.
- La orden se ejecuta con el `open` de `t+1`, que no se conocía al decidir.
- No se usan `high`/`low` de la vela de decisión para entrar.
- Los stops sí usan `low`/`high` de la vela en curso, que es información
  disponible una vez cerrada; el orden de comprobación (stop antes que take
  profit) es conservador.

---

## 4. Métricas

`src/backtest/metrics.py` calcula sobre la curva de equity:

| Métrica | Definición |
|---|---|
| `net_pnl` | equity final − capital inicial |
| `total_return_pct` | `net_pnl / initial_cash * 100` |
| `benchmark_buy_hold_pct` | retorno de comprar y mantener el símbolo |
| `max_drawdown_pct` | mínimo de `equity / cummax(equity) − 1` |
| `sharpe` | media/std de retornos **diarios** × √252 (sin tipo libre de riesgo) |
| `sortino` | media / std de retornos negativos × √252 |
| `trades`, `wins`, `losses` | conteos |
| `win_rate_pct` | `wins / trades * 100` |
| `profit_factor` | ganancias brutas / pérdidas brutas |
| `expectancy` | PnL medio por trade |
| `fees` | comisiones totales |
| `exposure_pct` | % de velas con posición abierta |
| `avg_bars_held` | duración media en velas |

`metrics.json` contiene todo; `report.md` lo tabula junto a la configuración.

---

## 5. Resultados de referencia

Datos sintéticos, 60 días, 25.000 unidades, spread 0,8 pips, slippage 0,2 pips,
comisión 20 USD/millón:

| algoritmo | símbolo | PnL neto | retorno | max DD | Sharpe | trades | win rate | PF |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `sma_bt` (30/120) | EURUSD | +1.792,01 | +1,79 % | −0,65 % | 2,899 | 45 | 51,11 % | 1,942 |
| `rsi_bt` (30, 25/75) | GBPUSD | +1.603,31 | +1,60 % | −1,26 % | 2,229 | 35 | 60,00 % | 1,869 |
| `bollinger_bt` (120) | EURUSD | +6.664,40 | +6,66 % | −0,97 % | 10,549 | 372 | 44,09 % | 2,032 |

Buy & hold del periodo: EURUSD −0,16 %, GBPUSD +1,40 %.

Cómo se eligieron: barrido de ventanas sobre el mismo dataset (SMA 5/20 →
120/480; Bollinger 20 → 240; RSI 14 → 60). Las ventanas largas reducen ruido y
número de trades en datos sintéticos con reversión a la media.

> **Advertencia**: estos números validan la tubería, no la estrategia. Son una
> única muestra, en datos generados, con parámetros elegidos sobre esa misma
> muestra (sobreajuste). No los presentes como expectativa de rentabilidad.

---

## 6. Buenas prácticas

1. **Separa train/test**: elige parámetros en una ventana y evalúa en otra que
   no hayas mirado.
2. **Walk-forward**: reoptimiza por bloques y encadena resultados fuera de
   muestra.
3. **Incluye costes realistas**: spread de tu broker, comisión y slippage en
   noticias.
4. **Prueba varios regímenes**: tendencia, rango, alta/baja volatilidad.
5. **Cuidado con el número de trades**: 20 trades no son evidencia; 372 en 60
   días pueden ser sobreoperación.
6. **Compara con buy & hold** (`benchmark_buy_hold_pct`).
7. **No optimices el Sharpe**: es muy sensible a la frecuencia de muestreo.
8. **Valida el forward**: antes de confiar, corre el algoritmo en demo con
   datos reales durante semanas.

---

## 7. Añadir un algoritmo al backtest

1. Implementa y registra el algoritmo (ver `AGENTS.md`).
2. Añade una entrada en `config/backtest.yaml` con `id`, `type`, `symbol`,
   `params`.
3. `make backtest` y revisa `summary.md`.
4. Añade un test determinista en `tests/test_backtest.py`.

---

## 8. Limitaciones

- Modelo de ejecución simple: market orders, sin parciales ni cola.
- Sin coste de financiación (swap) ni gap de fin de semana.
- Sin modelado de liquidez: asume que siempre llenas al precio + coste.
- Sharpe anualiza con 252 días aunque FX cotiza ~5 días/semana.
- Los stops se evalúan con el rango de la vela, no tick a tick; en velas de 1
  minuto puede haber ambigüedad de orden stop/take-profit.
- Datos sintéticos: no reproducen microestructura, noticias ni huecos reales.
