# Datos

| Ruta | Origen | Uso |
|---|---|---|
| `real/candles/{SYMBOL}_1m.csv` | Dukascopy (velas BID reales) | backtesting y walk-forward |
| `real/ticks/{SYMBOL}_recent.csv` | Dukascopy (ticks bid/ask reales) | replay y análisis de spread |
| `real/ticks_recent.csv` | ambos símbolos ordenados | ingesta `replay` por defecto |
| `real/metadata.json` | generado por `make data-real` | rango, conteos, spread y calidad |
| `real/raw/` | caché `.bi5` | evita re-descargar |
| `recorded/` | recorder (Parquet) | histórico capturado por la plataforma |
| `sample_candles.csv` | `make data` (sintético) | demo/CI |
| `sample_ticks.csv` | `make data` (sintético) | demo/CI |

Los timestamps son epoch **milliseconds** UTC. `inicio` es el inicio del minuto.

## Datos reales

```bash
make data-real
make data-real REAL_DAYS=30 REAL_REPLAY_HOURS=12
```

- Velas: `BID_candles_min_1.bi5`, 1.440 registros/día. Se descartan las velas de
  relleno de fin de semana (volumen 0 y precios congelados).
- Ticks: `{HH}h_ticks.bi5`, con bid, ask y volumen.
- El mes de la URL de Dukascopy va indexado desde 0.
- La descarga es lenta (~10–20 s por fichero nuevo); la caché hace que repetir
  el comando solo baje lo que falte.

## Datos sintéticos

`make data` genera `sample_candles.csv` y `sample_ticks.csv`. Sirven para CI y
para `make demo`; **no** para sacar conclusiones de estrategia.

Para usar datos propios, exporta las mismas columnas. El cargador normaliza
segundos e ISO-8601 a milisegundos UTC y valida la calidad antes del backtest.
