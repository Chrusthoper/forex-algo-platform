# Interactive Brokers en modo demo

Esta guía explica cómo conectar la plataforma a una cuenta **paper** de
Interactive Brokers para usar datos reales y enviar órdenes simuladas por IB.
`make up` es la ruta IB por defecto. Si no tienes credenciales, `make up-replay`
funciona igual con ticks reales de Dukascopy y broker `paper`, sin nada de esto.

> **Nunca producción.** El código rechaza los puertos 4001/4003/7496 y exige
> `IB_ACCOUNT_MODE=paper`. No existe una opción para desactivar estas guardas.

---

## 1. Lo que necesitas

1. Una cuenta de IB (aunque sea de demostración) con acceso a **paper trading**.
2. Credenciales de la cuenta paper (usuario y contraseña).
3. Una de estas dos opciones:
   - **TWS** o **IB Gateway** instalado en el host, con sesión paper iniciada.
   - El contenedor `ib-gateway` incluido (perfil `ib` de Compose).
4. Suscripción de market data para FX (IdealPro) **o** aceptar datos delayed.

IB asigna cuentas paper con prefijo `DU` o `DF`. La plataforma avisa si la
cuenta conectada no parece paper.

---

## 1.1 Cómo obtener las credenciales (las emite IBKR)

La plataforma **no crea credenciales**: solo las consume desde `.env`. Si ya
tienes cuenta en IBKR:

1. Entra en [Client Portal](https://www.interactivebrokers.com/sso/resolver?action=AccountSettings&config=PaperTrading)
   con tu cuenta real.
2. Ve a **User menu → Settings → Account Configuration → Paper Trading Account**.
3. Ahí puedes **ver el usuario y número de cuenta paper**, **resetear la
   contraseña** y **compartir los datos de mercado** con la cuenta paper.
4. Usa ese usuario y esa contraseña en `TWS_USERID` / `TWS_PASSWORD`.

Notas:

- La cuenta paper suele empezar por `DU` o `DF` y tiene credenciales propias.
- Si no tienes cuenta IBKR, primero hay que abrir una (el alta requiere
  identificación); no existe una credencial anónima de Gateway.
- Para datos en tiempo real hace falta suscripción de FX; sin ella usa
  `IB_MARKET_DATA_TYPE=3` (delayed).
- **Nunca** pegues la contraseña en el chat, un issue o un commit. `.env` está
  en `.gitignore`; protégelo con `chmod 600 .env`.

---

## 2. Puertos correctos

| Cliente | Modo | Puerto |
|---|---|---|
| TWS | paper | **7497** |
| IB Gateway | paper | **4002** |
| Contenedor `ib-gateway` | paper | **4004** |
| TWS | producción | 7496 ❌ bloqueado |
| IB Gateway | producción | 4001 ❌ bloqueado |

`IB_ACCOUNT_MODE=paper` es obligatorio en todos los casos.

---

## 3. Opción A: TWS / Gateway en el host

### 3.1 Configurar la API

En TWS: `File → Global Configuration → API → Settings`

- ✅ *Enable ActiveX and Socket Clients*
- Socket port: `7497` (TWS paper) o `4002` (Gateway paper)
- ✅ *Allow connections from localhost only* (o añade `127.0.0.1`)
- ❌ *Read-Only API* (debe estar desactivado para poder enviar órdenes)
- Anota el `Master API client ID` si lo usas; por defecto vale cualquiera.

En IB Gateway: `Configure → Settings → API → Settings`, mismos criterios.

### 3.2 Configurar `.env`

```dotenv
INGEST_SOURCE=ib
BROKER=ib
IB_HOST=host.docker.internal   # o 127.0.0.1 si el contenedor usa host network
IB_PORT=7497                   # TWS paper (o 4002 para Gateway)
IB_CLIENT_ID=11
IB_ACCOUNT_MODE=paper
IB_MARKET_DATA_TYPE=3          # 3 = delayed; 1 = real-time con suscripción
```

`docker-compose.yml` añade `extra_hosts: host.docker.internal:host-gateway`,
por lo que desde los contenedores puedes alcanzar el host con ese nombre.

### 3.3 Arrancar

```bash
docker compose up -d ingestor executor
docker compose logs -f --tail=100 ingestor executor
```

Deberías ver:

```
IB conectado host=host.docker.internal port=7497 cuentas=['DU...']
suscripcion IB activa: EURUSD
```

---

## 4. Opción B: IB Gateway en contenedor (perfil `ib`)

El `docker-compose.yml` incluye `ib-gateway` (imagen
`ghcr.io/gnzsnz/ib-gateway:stable`) bajo el perfil `ib`.

### 4.1 Credenciales en `.env`

```dotenv
TWS_USERID=tu_usuario_paper
TWS_PASSWORD=tu_password
VNC_SERVER_PASSWORD=una_clave_para_vnc
```

### 4.2 Arrancar

```bash
make up          # `make up-ib` sigue funcionando como alias
```

El objetivo `up` comprueba las credenciales y ejecuta:

```bash
INGEST_SOURCE=ib BROKER=ib IB_HOST=ib-gateway IB_PORT=4004 \
  docker compose --profile ib up -d --build
```

- `ib-gateway` escucha en `4004` (API) y `5900` (VNC), ambos solo en
  `127.0.0.1` del host.
- La ingesta y el ejecutor apuntan a `ib-gateway:4004` por la red de Compose.
- `TRADING_MODE=paper`, `READ_ONLY_API=no` y `TWS_ACCEPT_INCOMING=accept` están
  fijados en Compose.
- Los ajustes de IB Gateway se conservan en el volumen `ib-gateway-settings`.
- Si faltan `TWS_USERID`/`TWS_PASSWORD`, `make up` se detiene antes de arrancar
  con instrucciones; no arranca el gateway a medias.

### 4.3 Verificar

```bash
docker compose --profile ib ps
docker compose logs -f --tail=100 ib-gateway
# VNC opcional para ver la sesión:
#   visor VNC en localhost:5900 con VNC_SERVER_PASSWORD
```

El primer arranque puede tardar varios minutos (login, 2FA, descarga de
configuración). Si IB exige 2FA, el contenedor queda esperando: conéctate por
VNC a `localhost:5900` con `VNC_SERVER_PASSWORD` y aprueba el desafío en la app
móvil o por el método configurado. El compose usa `TWOFA_TIMEOUT_ACTION=restart`
y `RELOGIN_AFTER_TWOFA_TIMEOUT=yes` para reintentar el login; `AUTO_RESTART_TIME`
reinicia el gateway a diario sin repetir 2FA cuando la sesión ya está validada.

---

## 5. Market data

- `IB_MARKET_DATA_TYPE`:
  - `1` = real-time (requiere suscripción de FX IdealPro).
  - `2` = frozen.
  - `3` = **delayed** (por defecto; 15–20 min de retraso).
  - `4` = delayed-frozen.
- Con datos delayed, el **ejecutor rechazará señales** si la desviación entre
  `precio_referencia` y el mid supera `max_price_deviation_pips` (15 por
  defecto) o si el tick tiene más de `max_tick_age_ms` (15 s). Para demos con
  delayed, sube esos límites en `config/executor.yaml` o usa datos reales.
- Los ticks se publican con el **timestamp de recepción**, no con el del
  proveedor.

---

## 6. Cómo se comporta la plataforma con IB

| Componente | Comportamiento |
|---|---|
| `ingestor` | `IBMarketDataSource`: `reqMktData` por contrato `Forex(symbol)`, throttle configurable, reconexión con backoff exponencial |
| `executor` | `IBBroker`: `MarketOrder` con `tif=DAY`, escucha `execDetailsEvent` para fills, reconcilia posiciones al arrancar |
| Guardas | puerto de producción bloqueado + `IB_ACCOUNT_MODE=paper` obligatorio |
| Cuenta | aviso si la cuenta no empieza por `DU`/`DF` |

Los fills de IB se publican en `orders` con `status=FILLED` y se aplican al
portafolio y a SQLite.

---

## 7. Diagnóstico

| Síntoma / código | Causa probable | Solución |
|---|---|---|
| `ConnectionRefused` | TWS/Gateway cerrado o puerto mal | inicia la sesión paper; revisa puerto 7497/4002/4004 |
| `error 502` | no se puede conectar al socket | habilita API, revisa firewall y `IB_HOST` |
| `error 504` | cliente duplicado | cambia `IB_CLIENT_ID` |
| `error 1100` | conexión perdida | la ingesta reintenta con backoff; revisa la sesión |
| `error 2104/2106/2158` | mensajes informativos | ignorados por diseño |
| `error 200` | contrato no definido | verifica el símbolo (`EURUSD`, no `EUR/USD`) |
| `error 354` | sin suscripción de market data | usa delayed (`IB_MARKET_DATA_TYPE=3`) o suscríbete |
| `error 10167` | datos delayed no disponibles | pide datos delayed en Account Management |
| Cuenta `DU` no detectada | login en cuenta real | cierra sesión y entra en paper |
| Señales rechazadas por `stale_market_data` | datos delayed o sin ticks | revisa suscripción; ajusta límites solo en demo |

Comandos:

```bash
docker compose logs --tail=200 ingestor | grep -i ib
docker compose logs --tail=200 executor | grep -i ib
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic ticks --max-messages 5
```

---

## 8. Volver a replay o al modo simulado

```bash
make up-replay    # ticks reales de Dukascopy + broker paper
make demo         # sintético (solo tubería/CI)
```

Ambos recrean los servicios con `INGEST_SOURCE`/`BROKER` correctos; no hace
falta editar `.env` a mano.

El estado SQLite (`run/executor.db`) conserva posiciones paper. Si quieres
empezar limpio: `make reset`.

---

## 9. Limitaciones de esta integración

- **No probada contra IB real** en este repositorio (faltan credenciales demo).
  El código sigue la API de `ib_async` y las guardas están testeadas, pero la
  validación end-to-end con TWS/Gateway está pendiente.
- No se gestionan órdenes límite, stop, bracket ni parciales: solo market
  orders con `tif=DAY`.
- No se consultan comisiones reales de IB; `IBBroker` registra `commission=0`
  en los fills y el PnL realizado no descuenta comisiones de IB.
- El calendario de mercado es una aproximación (dom 21:00 – vie 21:00 UTC), no
  el calendario oficial de IB.
- 2FA y reconexión dependen del cliente; el contenedor `ib-gateway` puede
  requerir intervención manual tras reinicios.
