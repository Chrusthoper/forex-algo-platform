# Datos de ejemplo

`make data` genera dos CSV sinteticos (no versionados):

| Fichero | Formato | Uso |
|---|---|---|
| `sample_candles.csv` | `symbol,inicio,open,high,low,close,num_ticks` | backtesting de algoritmos de velas |
| `sample_ticks.csv` | `symbol,bid,ask,timestamp` | backtesting tick->vela y replay a Kafka |

Los timestamps son epoch **milliseconds** UTC. `inicio` es el inicio del minuto.

Para usar datos reales, exporta tus ticks/velas con las mismas columnas. Si tus
timestamps estan en segundos o ISO-8601, el cargador los normaliza.
