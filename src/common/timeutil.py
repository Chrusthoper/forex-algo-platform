"""Utilidades de tiempo. Todo el sistema usa epoch milliseconds UTC."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta

MINUTE_MS = 60_000
_ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}")


def now_ms() -> int:
    return int(datetime.now(tz=UTC).timestamp() * 1000)


def ms_to_iso(ms: int) -> str:
    dt = datetime.fromtimestamp(ms / 1000.0, tz=UTC)
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def iso_to_ms(value: str) -> int:
    text = value.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.timestamp() * 1000)


def parse_timestamp(value: object) -> int:
    """Acepta epoch ms, epoch s o ISO-8601 y devuelve epoch ms UTC.

    Se toleran segundos (p.ej. 1730000000) porque muchos datasets historicos
    los usan; cualquier valor < 1e11 se interpreta como segundos.
    """
    if isinstance(value, bool) or value is None:
        raise ValueError(f"timestamp invalido: {value!r}")
    if isinstance(value, int | float):
        ts = int(value)
        if ts < 10**11:
            ts *= 1000
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("timestamp vacio")
        if text.isdigit() or (text.startswith("-") and text[1:].isdigit()):
            return parse_timestamp(int(text))
        if _ISO_RE.match(text):
            ts = iso_to_ms(text)
        else:
            raise ValueError(f"timestamp invalido: {value!r}")
    else:
        raise ValueError(f"timestamp invalido: {value!r}")
    if ts <= 0:
        raise ValueError(f"timestamp invalido: {value!r}")
    return ts


def floor_minute(ms: int) -> int:
    return (int(ms) // MINUTE_MS) * MINUTE_MS


def utc_day(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=UTC).strftime("%Y-%m-%d")


def market_is_open(ms: int) -> bool:
    """Aproximacion del horario Forex (dom 21:00 UTC - vie 21:00 UTC).

    No sustituye al calendario de IB; sirve como control de cordura.
    """
    dt = datetime.fromtimestamp(ms / 1000.0, tz=UTC)
    weekday = dt.weekday()  # 0=lunes ... 6=domingo
    if weekday == 5:  # sabado
        return False
    if weekday == 6:  # domingo
        return dt.hour >= 21
    if weekday == 4:  # viernes
        return dt.hour < 21
    return True


def trading_window(ms: int, start: str = "00:00", end: str = "23:59") -> bool:
    """Ventana horaria UTC configurable, ademas del horario semanal."""
    if not market_is_open(ms):
        return False
    dt = datetime.fromtimestamp(ms / 1000.0, tz=UTC)
    current = dt.hour * 60 + dt.minute
    sh, sm = (int(part) for part in start.split(":"))
    eh, em = (int(part) for part in end.split(":"))
    return sh * 60 + sm <= current <= eh * 60 + em


def add_minutes(ms: int, minutes: int) -> int:
    return int((datetime.fromtimestamp(ms / 1000.0, tz=UTC) + timedelta(minutes=minutes)).timestamp() * 1000)
