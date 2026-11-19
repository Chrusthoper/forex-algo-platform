"""Estado durable del ejecutor (SQLite): dedupe, ordenes, posiciones y PnL."""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS seen_signals (
    signal_id TEXT PRIMARY KEY,
    ts INTEGER NOT NULL,
    algo TEXT NOT NULL,
    symbol TEXT NOT NULL,
    accepted INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    signal_id TEXT,
    algo TEXT,
    symbol TEXT,
    side TEXT,
    quantity REAL,
    status TEXT,
    fill_price REAL,
    ts INTEGER,
    message TEXT
);
CREATE INDEX IF NOT EXISTS idx_orders_ts ON orders(ts);
CREATE INDEX IF NOT EXISTS idx_orders_algo_symbol ON orders(algo, symbol, ts);
CREATE TABLE IF NOT EXISTS positions (
    symbol TEXT PRIMARY KEY,
    units REAL NOT NULL,
    avg_price REAL NOT NULL,
    updated_ts INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS daily (
    day TEXT PRIMARY KEY,
    realized REAL NOT NULL DEFAULT 0,
    commission REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS algo_daily (
    day TEXT NOT NULL,
    algo TEXT NOT NULL,
    signals INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (day, algo)
);
"""


class StateStore:
    def __init__(self, path: str) -> None:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False, timeout=10)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def is_duplicate(self, signal_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM seen_signals WHERE signal_id = ?", (signal_id,)
            ).fetchone()
        return row is not None

    def mark_signal(
        self, signal_id: str, ts: int, algo: str, symbol: str, accepted: bool, day: str
    ) -> None:
        with self._lock:
            cur = self._conn.execute(
                "INSERT OR IGNORE INTO seen_signals(signal_id, ts, algo, symbol, accepted) "
                "VALUES (?, ?, ?, ?, ?)",
                (signal_id, ts, algo, symbol, 1 if accepted else 0),
            )
            if accepted and cur.rowcount:
                self._conn.execute(
                    "INSERT INTO algo_daily(day, algo, signals) VALUES (?, ?, 1) "
                    "ON CONFLICT(day, algo) DO UPDATE SET signals = signals + 1",
                    (day, algo),
                )
            self._conn.commit()

    def record_order(
        self,
        order_id: str,
        signal_id: str,
        algo: str,
        symbol: str,
        side: str,
        quantity: float,
        status: str,
        fill_price: float | None,
        ts: int,
        message: str = "",
    ) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO orders(order_id, signal_id, algo, symbol, side, quantity, status, "
                "fill_price, ts, message) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(order_id) DO UPDATE SET status = excluded.status, "
                "fill_price = excluded.fill_price, message = excluded.message",
                (order_id, signal_id, algo, symbol, side, quantity, status, fill_price, ts, message),
            )
            self._conn.commit()

    def count_orders_since(self, ts: int) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM orders WHERE ts >= ? AND status != 'REJECTED'",
                (ts,),
            ).fetchone()
        return int(row["n"])

    def last_order_ts(self, algo: str, symbol: str) -> int | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT MAX(ts) AS ts FROM orders WHERE algo = ? AND symbol = ? "
                "AND status != 'REJECTED'",
                (algo, symbol),
            ).fetchone()
        return int(row["ts"]) if row and row["ts"] is not None else None

    def signals_today(self, algo: str, day: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT signals FROM algo_daily WHERE day = ? AND algo = ?", (day, algo)
            ).fetchone()
        return int(row["signals"]) if row else 0

    def save_position(self, symbol: str, units: float, avg_price: float, ts: int) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO positions(symbol, units, avg_price, updated_ts) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(symbol) DO UPDATE SET units = excluded.units, "
                "avg_price = excluded.avg_price, updated_ts = excluded.updated_ts",
                (symbol, units, avg_price, ts),
            )
            self._conn.commit()

    def load_positions(self) -> dict[str, dict[str, float]]:
        with self._lock:
            rows = self._conn.execute("SELECT symbol, units, avg_price FROM positions").fetchall()
        return {
            row["symbol"]: {"units": float(row["units"]), "avg_price": float(row["avg_price"])}
            for row in rows
        }

    def add_realized(self, day: str, realized: float, commission: float) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO daily(day, realized, commission) VALUES (?, ?, ?) "
                "ON CONFLICT(day) DO UPDATE SET realized = realized + excluded.realized, "
                "commission = commission + excluded.commission",
                (day, realized, commission),
            )
            self._conn.commit()

    def load_daily(self, day: str) -> dict[str, float]:
        with self._lock:
            row = self._conn.execute(
                "SELECT realized, commission FROM daily WHERE day = ?", (day,)
            ).fetchone()
        if not row:
            return {"realized": 0.0, "commission": 0.0}
        return {"realized": float(row["realized"]), "commission": float(row["commission"])}

    def stats(self) -> dict[str, Any]:
        with self._lock:
            orders = self._conn.execute("SELECT COUNT(*) AS n FROM orders").fetchone()["n"]
            signals = self._conn.execute("SELECT COUNT(*) AS n FROM seen_signals").fetchone()["n"]
        return {"orders": int(orders), "signals": int(signals)}
