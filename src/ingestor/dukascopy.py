"""Descarga y decodificación de datos reales de Dukascopy.

Dukascopy publica ficheros comprimidos (LZMA) con ticks horarios y velas
diarias. No requiere API key.

Ticks (20 bytes, big-endian):

    uint32  milisegundos desde el inicio de la hora
    uint32  ask (entero escalado)
    uint32  bid (entero escalado)
    float32 ask volume
    float32 bid volume

URL de ticks:

    https://datafeed.dukascopy.com/datafeed/EURUSD/2026/09/15/10h_ticks.bi5

Velas de 1 minuto (24 bytes, big-endian):

    uint32  segundos desde el inicio del día
    uint32  open  (entero escalado)
    uint32  close (entero escalado)
    uint32  low   (entero escalado)
    uint32  high  (entero escalado)
    float32 volumen

URL de velas (un fichero por día, mucho más rápido que 24 ticks):

    https://datafeed.dukascopy.com/datafeed/EURUSD/2026/09/15/BID_candles_min_1.bi5

Ojo: el mes va indexado desde 0 (00 = enero, 09 = octubre).

Las velas son **BID**. El motor de backtesting reconstruye el mid sumando
`spread/2` (ver `config/backtest.yaml` -> `data.price_basis: bid`). El fichero
ASK devuelve 503 con frecuencia, por eso no se usa como fuente principal.
"""

from __future__ import annotations

import http.client
import logging
import lzma
import struct
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

from src.common.contracts import Candle, Tick, normalize_symbol

logger = logging.getLogger(__name__)

BASE_URL = "https://datafeed.dukascopy.com/datafeed"
HOST = "datafeed.dukascopy.com"
RECORD = struct.Struct(">IIIff")
CANDLE_RECORD = struct.Struct(">IIIIIf")
USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) forex-algo-platform/0.2"
DEFAULT_TIMEOUT = 120.0


class DukascopyClient:
    """Cliente HTTPS con conexión persistente por hilo.

    Abrir una conexión TLS por fichero cuesta 15-30 s en Dukascopy. Reutilizar
    la conexión (keep-alive) reduce cada fichero posterior a ~0,3 s. Se usa una
    conexión por hilo para que las descargas concurrentes no compartan socket.
    """

    def __init__(self) -> None:
        self._local = threading.local()

    def _connection(self, timeout: float) -> http.client.HTTPSConnection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = http.client.HTTPSConnection(HOST, timeout=timeout)
            self._local.conn = conn
        else:
            conn.timeout = timeout
            if conn.sock is not None:
                conn.sock.settimeout(timeout)
        return conn

    def _reset(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            finally:
                self._local.conn = None

    def get(
        self,
        url: str,
        retries: int = 3,
        timeout: float = DEFAULT_TIMEOUT,
    ) -> tuple[int, bytes]:
        """Devuelve (status, body). 404 se considera respuesta válida."""
        path = urlsplit(url).path
        error: Exception | None = None
        for attempt in range(retries):
            try:
                conn = self._connection(timeout)
                conn.request(
                    "GET",
                    path,
                    headers={
                        "User-Agent": USER_AGENT,
                        "Accept": "*/*",
                        "Connection": "keep-alive",
                    },
                )
                response = conn.getresponse()
                body = response.read()
                if response.status == 200:
                    return 200, body
                if response.status == 404:
                    return 404, b""
                error = http.client.HTTPException(f"HTTP {response.status}")
                self._reset()
            except (http.client.HTTPException, OSError, TimeoutError) as exc:
                error = exc
                self._reset()
            time.sleep(min(attempt * 1.0, 3.0))
        logger.warning("no se pudo descargar %s: %s", url, error)
        return 0, b""


_CLIENT = DukascopyClient()


def point_scale(symbol: str) -> float:
    """Factor de escala de precio de Dukascopy."""
    symbol = normalize_symbol(symbol)
    return 1e3 if symbol.endswith("JPY") else 1e5


def hour_url(symbol: str, hour: datetime) -> str:
    hour = hour.astimezone(UTC)
    return (
        f"{BASE_URL}/{normalize_symbol(symbol)}/"
        f"{hour.year:04d}/{hour.month - 1:02d}/{hour.day:02d}/{hour.hour:02d}h_ticks.bi5"
    )


def decode_ticks(raw: bytes, symbol: str, hour: datetime) -> list[Tick]:
    """Decodifica un fichero .bi5 en ticks ordenados."""
    data = _decompress(raw)
    usable = len(data) - (len(data) % RECORD.size)
    if usable <= 0:
        return []
    scale = point_scale(symbol)
    base_ms = int(hour.astimezone(UTC).timestamp() * 1000)
    symbol = normalize_symbol(symbol)
    ticks: list[Tick] = []
    for offset_ms, ask_raw, bid_raw, _ask_vol, _bid_vol in RECORD.iter_unpack(
        data[:usable]
    ):
        bid = bid_raw / scale
        ask = ask_raw / scale
        if bid <= 0 or ask <= 0 or ask < bid:
            continue
        ticks.append(Tick(symbol, bid, ask, base_ms + offset_ms))
    return ticks


def _decompress(raw: bytes) -> bytes:
    """Descomprime LZMA en formato .xz o legacy (.lzma)."""
    if not raw:
        return b""
    try:
        return lzma.decompress(raw)
    except lzma.LZMAError:
        return lzma.LZMADecompressor(format=lzma.FORMAT_ALONE).decompress(raw)


def candle_url(symbol: str, day: datetime, kind: str = "BID") -> str:
    """URL del fichero diario de velas de 1 minuto (mes 0-indexado)."""
    day = day.astimezone(UTC)
    return (
        f"{BASE_URL}/{normalize_symbol(symbol)}/"
        f"{day.year:04d}/{day.month - 1:02d}/{day.day:02d}/"
        f"{kind.upper()}_candles_min_1.bi5"
    )


def decode_candles(raw: bytes, symbol: str, day: datetime) -> list[Candle]:
    """Decodifica un fichero diario de velas BID de 1 minuto.

    Dukascopy no incluye el número de ticks: se usa el volumen como proxy
    (`max(1, round(volume))`), suficiente para el contrato `Candle`.
    """
    data = _decompress(raw)
    usable = len(data) - (len(data) % CANDLE_RECORD.size)
    if usable <= 0:
        return []
    scale = point_scale(symbol)
    symbol = normalize_symbol(symbol)
    day_utc = day.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    base_ms = int(day_utc.timestamp() * 1000)
    candles: list[Candle] = []
    for offset_s, open_raw, close_raw, low_raw, high_raw, volume in CANDLE_RECORD.iter_unpack(
        data[:usable]
    ):
        # Dukascopy rellena fines de semana y minutos sin actividad con velas
        # planas y volumen 0. No son datos reales: se descartan.
        if not (float(volume) > 0):
            continue
        open_ = open_raw / scale
        close = close_raw / scale
        low = low_raw / scale
        high = high_raw / scale
        if min(open_, close, low, high) <= 0:
            continue
        if high < max(open_, close, low) or low > min(open_, close, high):
            logger.debug("vela OHLC inconsistente en %s %s", symbol, day_utc)
            continue
        candles.append(
            Candle(
                symbol=symbol,
                inicio=base_ms + int(offset_s) * 1000,
                open=open_,
                high=high,
                low=low,
                close=close,
                num_ticks=max(1, int(round(float(volume)))),
            )
        )
    return candles


def _cache_path(cache_dir: Path | None, symbol: str, hour: datetime) -> Path | None:
    if cache_dir is None:
        return None
    hour = hour.astimezone(UTC)
    return (
        cache_dir
        / normalize_symbol(symbol)
        / f"{hour.year:04d}"
        / f"{hour.month:02d}"
        / f"{hour.day:02d}"
        / f"{hour.hour:02d}.bi5"
    )


def fetch_hour(
    symbol: str,
    hour: datetime,
    cache_dir: Path | str | None = None,
    retries: int = 4,
    timeout: float = DEFAULT_TIMEOUT,
) -> list[Tick]:
    """Descarga (o lee de caché) y decodifica una hora de ticks."""
    hour = hour.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    cache = _cache_path(Path(cache_dir) if cache_dir else None, symbol, hour)
    if cache is not None and cache.exists():
        return decode_ticks(cache.read_bytes(), symbol, hour)

    url = hour_url(symbol, hour)
    status, raw = _CLIENT.get(url, retries=retries, timeout=timeout)
    if status == 404:
        # Fin de semana o hora sin datos: no es un error.
        if cache is not None:
            cache.parent.mkdir(parents=True, exist_ok=True)
            cache.write_bytes(b"")
        return []
    if status != 200:
        return []
    if cache is not None:
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_bytes(raw)
    return decode_ticks(raw, symbol, hour)


def _hours(start: datetime, end: datetime) -> list[datetime]:
    start = start.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    end = end.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    hours = []
    current = start
    while current < end:
        hours.append(current)
        current += timedelta(hours=1)
    return hours


def iter_hour_ticks(
    symbol: str,
    start: datetime,
    end: datetime,
    cache_dir: Path | str | None = None,
    workers: int = 6,
    chunk_hours: int = 12,
    timeout: float = DEFAULT_TIMEOUT,
) -> Iterator[tuple[datetime, list[Tick]]]:
    """Itera horas con descargas concurrentes; el orden no está garantizado.

    ``download_range`` ordena al final. No se espera a la hora más lenta para
    evitar head-of-line blocking cuando Dukascopy devuelve 503 en un fichero.
    """
    hours = _hours(start, end)
    for index in range(0, len(hours), chunk_hours):
        chunk = hours[index : index + chunk_hours]
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            futures = {
                pool.submit(fetch_hour, symbol, hour, cache_dir, timeout=timeout): hour
                for hour in chunk
            }
            for future in as_completed(futures):
                yield futures[future], future.result()


def download_range(
    symbol: str,
    start: datetime,
    end: datetime,
    cache_dir: Path | str | None = None,
    workers: int = 6,
    timeout: float = DEFAULT_TIMEOUT,
    progress=None,
    retry_passes: int = 2,
) -> list[Tick]:
    """Descarga un rango completo y devuelve los ticks ordenados.

    Las horas que fallan por red no se cachean; se reintentan en pases
    adicionales (las ya descargadas salen de caché al instante).
    """
    by_hour: dict[datetime, list[Tick]] = {}
    for pass_index in range(retry_passes + 1):
        before = len(by_hour)
        for hour, hour_ticks in iter_hour_ticks(
            symbol, start, end, cache_dir=cache_dir, workers=workers, timeout=timeout
        ):
            if hour_ticks:
                by_hour[hour] = hour_ticks
            if progress is not None and (hour_ticks or pass_index == 0):
                progress(hour, hour_ticks)
        if len(by_hour) == before:
            break
    ticks = [tick for chunk in by_hour.values() for tick in chunk]
    ticks.sort(key=lambda tick: tick.timestamp)
    return ticks


def _candle_cache_path(
    cache_dir: Path | None, symbol: str, day: datetime, kind: str = "BID"
) -> Path | None:
    if cache_dir is None:
        return None
    day = day.astimezone(UTC)
    return (
        cache_dir
        / normalize_symbol(symbol)
        / f"{day.year:04d}"
        / f"{day.month:02d}"
        / f"{day.day:02d}"
        / f"candles_min_1_{kind.lower()}.bi5"
    )


def fetch_candles_day(
    symbol: str,
    day: datetime,
    cache_dir: Path | str | None = None,
    retries: int = 3,
    timeout: float = DEFAULT_TIMEOUT,
    kind: str = "BID",
) -> list[Candle]:
    """Descarga (o lee de caché) las velas BID de 1 minuto de un día."""
    day = day.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    cache = _candle_cache_path(Path(cache_dir) if cache_dir else None, symbol, day, kind)
    if cache is not None and cache.exists():
        return decode_candles(cache.read_bytes(), symbol, day)

    url = candle_url(symbol, day, kind)
    status, raw = _CLIENT.get(url, retries=retries, timeout=timeout)
    if status == 404:
        # Fin de semana o festivo: no es un error.
        if cache is not None:
            cache.parent.mkdir(parents=True, exist_ok=True)
            cache.write_bytes(b"")
        return []
    if status != 200:
        return []
    if cache is not None:
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_bytes(raw)
    return decode_candles(raw, symbol, day)


def _days(start: datetime, end: datetime) -> list[datetime]:
    start = start.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    end = end.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    days = []
    current = start
    while current <= end:
        days.append(current)
        current += timedelta(days=1)
    return days


def iter_day_candles(
    symbol: str,
    start: datetime,
    end: datetime,
    cache_dir: Path | str | None = None,
    workers: int = 2,
    chunk_days: int = 6,
    timeout: float = DEFAULT_TIMEOUT,
    kind: str = "BID",
) -> Iterator[tuple[datetime, list[Candle]]]:
    """Itera días con descargas concurrentes; el orden no está garantizado.

    ``download_candles`` ordena y deduplica al final, así que no se bloquea el
    lote esperando al día más lento (evita head-of-line blocking cuando
    Dukascopy tarda o devuelve 503 en un fichero concreto).
    """
    days = _days(start, end)
    for index in range(0, len(days), chunk_days):
        chunk = days[index : index + chunk_days]
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            futures = {
                pool.submit(
                    fetch_candles_day,
                    symbol,
                    day,
                    cache_dir,
                    retries=2,
                    timeout=timeout,
                    kind=kind,
                ): day
                for day in chunk
            }
            for future in as_completed(futures):
                yield futures[future], future.result()


def download_candles(
    symbol: str,
    start: datetime,
    end: datetime,
    cache_dir: Path | str | None = None,
    workers: int = 2,
    timeout: float = DEFAULT_TIMEOUT,
    kind: str = "BID",
    progress=None,
    retry_passes: int = 2,
) -> list[Candle]:
    """Descarga velas de 1 minuto de un rango de días, ordenadas y sin duplicados.

    Los días que fallan por red no se cachean; se reintentan en pases
    adicionales (los ya descargados salen de caché al instante).
    """
    by_day: dict[datetime, list[Candle]] = {}
    for pass_index in range(retry_passes + 1):
        before = len(by_day)
        for day, day_candles in iter_day_candles(
            symbol,
            start,
            end,
            cache_dir=cache_dir,
            workers=workers,
            timeout=timeout,
            kind=kind,
        ):
            if day_candles:
                by_day[day] = day_candles
            if progress is not None and (day_candles or pass_index == 0):
                progress(day, day_candles)
        if len(by_day) == before:
            break
        if pass_index < retry_passes:
            logger.info(
                "%s: %s días incompletos; reintentando (pase %s/%s)",
                symbol,
                len(by_day),
                pass_index + 1,
                retry_passes,
            )
    unique: dict[int, Candle] = {}
    for day_candles in by_day.values():
        for candle in day_candles:
            unique[candle.inicio] = candle
    return [unique[key] for key in sorted(unique)]
