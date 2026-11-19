"""Registro de algoritmos disponibles."""

from __future__ import annotations

from src.algorithms.base import Algorithm

_REGISTRY: dict[str, type[Algorithm]] = {}


def register(cls: type[Algorithm]) -> type[Algorithm]:
    if cls.name in _REGISTRY:
        raise ValueError(f"algoritmo duplicado: {cls.name}")
    _REGISTRY[cls.name] = cls
    return cls


def available() -> list[str]:
    return sorted(_REGISTRY)


def build_algorithm(entry: dict) -> Algorithm:
    type_name = entry.get("type")
    if type_name not in _REGISTRY:
        raise ValueError(f"tipo de algoritmo desconocido: {type_name!r} (disponibles: {available()})")
    return _REGISTRY[type_name](
        algo_id=entry["id"],
        symbols=entry.get("symbols", []),
        params=entry.get("params", {}),
    )
