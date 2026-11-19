"""Algoritmos disponibles. Importar este paquete registra todas las clases."""

from src.algorithms.base import Algorithm
from src.algorithms.bollinger_breakout import BollingerBreakout
from src.algorithms.registry import available, build_algorithm, register
from src.algorithms.rsi_reversion import RsiReversion
from src.algorithms.sma_crossover import SmaCrossover
from src.algorithms.tick_momentum import TickMomentum

__all__ = [
    "Algorithm",
    "BollingerBreakout",
    "RsiReversion",
    "SmaCrossover",
    "TickMomentum",
    "available",
    "build_algorithm",
    "register",
]
