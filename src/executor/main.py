"""Ejecutor de senales: signals -> riesgo -> orden (paper o IB demo)."""

from __future__ import annotations

import argparse
import logging
import signal
import time
import uuid
from pathlib import Path

from src.common.config import env, env_float, load_config
from src.common.contracts import (
    TOPIC_ORDERS,
    TOPIC_SIGNALS,
    OrderEvent,
    Signal,
    normalize_symbol,
    signal_key,
)
from src.common.kafka_io import JsonConsumer, JsonProducer
from src.common.logging_setup import setup_logging
from src.common.timeutil import now_ms, utc_day
from src.executor.broker import Broker, BrokerError, Fill, OrderRequest, build_broker
from src.executor.market import MarketDataCache
from src.executor.portfolio import Portfolio, Position
from src.executor.risk import RiskContext, RiskLimits, RiskManager
from src.executor.state import StateStore

logger = logging.getLogger(__name__)


class Executor:
    def __init__(self, config: dict, broker_name: str, order_units: float) -> None:
        self.config = config
        symbols = [normalize_symbol(s) for s in config.get("symbols", ["EURUSD", "GBPUSD"])]
        self.symbols = symbols
        limits_cfg = config.get("limits", {})
        self.limits = RiskLimits.from_config(limits_cfg, symbols)
        overrides = {
            algo: float(cfg.get("units", order_units))
            for algo, cfg in (config.get("algo_overrides") or {}).items()
        }
        self.risk = RiskManager(
            self.limits,
            units_by_algo=overrides,
            default_units=float(config.get("default_units", order_units)),
            lot_step=float(config.get("lot_step", 1_000)),
        )
        self.store = StateStore(env("EXECUTOR_DB", config.get("state", {}).get("sqlite_path", "run/executor.db")))
        self.portfolio = Portfolio()
        for symbol, position in self.store.load_positions().items():
            self.portfolio.positions[symbol] = Position(
                units=position["units"], avg_price=position["avg_price"]
            )
        self.broker: Broker = build_broker(config, broker_name, order_units)
        self.market = MarketDataCache(env("KAFKA_BOOTSTRAP", "kafka:9092"), symbols)
        self.producer = JsonProducer(env("KAFKA_BOOTSTRAP", "kafka:9092"), "executor")
        self.consumer = JsonConsumer(
            env("KAFKA_BOOTSTRAP", "kafka:9092"),
            env("EXECUTOR_GROUP", "executor"),
            [TOPIC_SIGNALS],
            auto_offset_reset=env("SIGNAL_OFFSET_RESET", "latest"),
        )
        self.kill_switch = Path(
            env("KILL_SWITCH_FILE", config.get("risk", {}).get("kill_switch_file", "run/KILL"))
        )
        self.stop = False
        self._last_heartbeat = 0.0
        self._counts = {"signals": 0, "orders": 0, "rejected": 0, "fills": 0}

    # ------------------------------------------------------------------ setup
    def start(self) -> None:
        self.broker.connect()
        broker_positions = self.broker.initial_positions()
        if broker_positions:
            logger.info("reconciliando posiciones desde el broker: %s", broker_positions)
            self.portfolio.positions = {
                symbol: Position(units=p["units"], avg_price=p["avg_price"])
                for symbol, p in broker_positions.items()
            }
            for symbol, position in self.portfolio.positions.items():
                self.store.save_position(symbol, position.units, position.avg_price, now_ms())
        self.market.start()
        logger.info(
            "executor listo broker=%s symbols=%s db=%s",
            self.broker.name,
            ",".join(self.symbols),
            env("EXECUTOR_DB", "?"),
        )

    # ------------------------------------------------------------------- loop
    def run(self) -> None:
        self.start()
        while not self.stop:
            try:
                self._drain_fills()
                message = self.consumer.poll(0.5)
                if message is not None:
                    try:
                        signal_event = Signal.from_dict(message.value)
                        self._handle_signal(signal_event)
                    except ValueError as exc:
                        logger.error("signal invalida: %s", exc)
                    finally:
                        message.commit()
                self._heartbeat()
            except KeyboardInterrupt:
                break
            except Exception:
                logger.exception("error en el bucle principal")
                time.sleep(1)
        self.shutdown()

    def shutdown(self) -> None:
        logger.info("cerrando executor: %s", self._counts)
        try:
            self.consumer.close()
        finally:
            self.market.stop()
            self.broker.close()
            self.producer.flush(5)
            self.store.close()

    # --------------------------------------------------------------- handling
    def _handle_signal(self, signal_event: Signal) -> None:
        self._counts["signals"] += 1
        now = now_ms()
        day = utc_day(now)
        key = signal_key(signal_event)

        if self.kill_switch.exists():
            self._reject(signal_event, key, now, "kill_switch_activo")
            return

        duplicate = self.store.is_duplicate(key)
        snapshot = self.market.snapshot(signal_event.symbol)
        mids = self.market.mids()
        daily = self.store.load_daily(day)
        daily_pnl = daily["realized"] + self.portfolio.unrealized(mids)
        ctx = RiskContext(
            now_ms=now,
            market=snapshot,
            position_units=self.portfolio.position(signal_event.symbol),
            orders_last_minute=self.store.count_orders_since(now - 60_000),
            signals_today=self.store.signals_today(signal_event.id_algoritmo, day),
            daily_pnl=daily_pnl,
            duplicate=duplicate,
            last_order_ts=self.store.last_order_ts(signal_event.id_algoritmo, signal_event.symbol),
            open_orders=self.broker.open_orders(),
        )
        decision = self.risk.evaluate(signal_event, ctx)
        if not decision.allowed:
            self._counts["rejected"] += 1
            logger.warning(
                "signal rechazada algo=%s symbol=%s side=%s motivo=%s",
                signal_event.id_algoritmo,
                signal_event.symbol,
                signal_event.signal,
                decision.reason,
                extra={"signal_id": key, "reason": decision.reason},
            )
            self.store.mark_signal(
                key, now, signal_event.id_algoritmo, signal_event.symbol, False, day
            )
            if decision.reason not in {"duplicate_signal", "no_position_change"}:
                self._publish(
                    OrderEvent(
                        order_id=f"rej-{uuid.uuid4().hex[:10]}",
                        signal_id=key,
                        id_algoritmo=signal_event.id_algoritmo,
                        symbol=signal_event.symbol,
                        side=signal_event.signal,
                        quantity=0.0,
                        status="REJECTED",
                        fill_price=None,
                        timestamp=now,
                        message=decision.reason,
                    )
                )
            return

        request = OrderRequest(
            symbol=signal_event.symbol,
            side=signal_event.signal,
            units=abs(decision.delta_units),
            algo=signal_event.id_algoritmo,
            signal_id=key,
        )
        try:
            result = self.broker.place_order(request, snapshot)  # type: ignore[arg-type]
        except BrokerError as exc:
            logger.error("broker rechazo la orden: %s", exc)
            self.store.mark_signal(key, now, signal_event.id_algoritmo, signal_event.symbol, False, day)
            self._publish(
                OrderEvent(
                    order_id=f"err-{uuid.uuid4().hex[:10]}",
                    signal_id=key,
                    id_algoritmo=signal_event.id_algoritmo,
                    symbol=signal_event.symbol,
                    side=signal_event.signal,
                    quantity=abs(decision.delta_units),
                    status="REJECTED",
                    fill_price=None,
                    timestamp=now,
                    message=str(exc),
                )
            )
            return

        self._counts["orders"] += 1
        self.store.mark_signal(key, now, signal_event.id_algoritmo, signal_event.symbol, True, day)
        self.store.record_order(
            result.order_id,
            key,
            signal_event.id_algoritmo,
            signal_event.symbol,
            signal_event.signal,
            abs(decision.delta_units),
            result.status,
            result.avg_price,
            now,
            result.message,
        )
        logger.info(
            "orden %s algo=%s %s %s %s @ %s (%s)",
            result.order_id,
            signal_event.id_algoritmo,
            signal_event.symbol,
            signal_event.signal,
            abs(decision.delta_units),
            result.avg_price,
            result.status,
            extra={"signal_id": key, "order_id": result.order_id},
        )
        if result.status == "FILLED":
            fill = Fill(
                order_id=result.order_id,
                symbol=signal_event.symbol,
                side=signal_event.signal,
                units=abs(decision.delta_units),
                price=float(result.avg_price or decision.price),
                commission=result.commission,
                timestamp=result.fill_ts or now,
                exec_id=result.order_id,
                algo=signal_event.id_algoritmo,
                signal_id=key,
            )
            self._apply_fill(fill)
        else:
            self._publish(
                OrderEvent(
                    order_id=result.order_id,
                    signal_id=key,
                    id_algoritmo=signal_event.id_algoritmo,
                    symbol=signal_event.symbol,
                    side=signal_event.signal,
                    quantity=abs(decision.delta_units),
                    status=result.status,
                    fill_price=None,
                    timestamp=now,
                    message=result.message,
                )
            )

    def _drain_fills(self) -> None:
        for fill in self.broker.drain_fills():
            self._apply_fill(fill)

    def _apply_fill(self, fill: Fill) -> None:
        day = utc_day(fill.timestamp)
        signed = fill.units if fill.side == "BUY" else -fill.units
        pnl = self.portfolio.apply_fill(fill.symbol, signed, fill.price, fill.commission, day)
        position = self.portfolio.positions.get(fill.symbol)
        if position is not None:
            self.store.save_position(fill.symbol, position.units, position.avg_price, fill.timestamp)
        self.store.add_realized(day, pnl, fill.commission)
        self.store.record_order(
            fill.order_id,
            fill.signal_id,
            fill.algo,
            fill.symbol,
            fill.side,
            fill.units,
            "FILLED",
            fill.price,
            fill.timestamp,
            f"exec={fill.exec_id}",
        )
        self._counts["fills"] += 1
        logger.info(
            "fill %s %s %s @ %s pnl=%.2f pos=%s",
            fill.order_id,
            fill.symbol,
            fill.side,
            fill.price,
            pnl,
            position.units if position else 0.0,
        )
        self._publish(
            OrderEvent(
                order_id=fill.order_id,
                signal_id=fill.signal_id,
                id_algoritmo=fill.algo,
                symbol=fill.symbol,
                side=fill.side,
                quantity=fill.units,
                status="FILLED",
                fill_price=fill.price,
                timestamp=fill.timestamp,
                message=f"exec={fill.exec_id}",
            )
        )

    def _reject(self, signal_event: Signal, key: str, now: int, reason: str) -> None:
        self._counts["rejected"] += 1
        self.store.mark_signal(
            key, now, signal_event.id_algoritmo, signal_event.symbol, False, utc_day(now)
        )
        logger.warning("signal rechazada %s: %s", signal_event.symbol, reason)
        self._publish(
            OrderEvent(
                order_id=f"rej-{uuid.uuid4().hex[:10]}",
                signal_id=key,
                id_algoritmo=signal_event.id_algoritmo,
                symbol=signal_event.symbol,
                side=signal_event.signal,
                quantity=0.0,
                status="REJECTED",
                fill_price=None,
                timestamp=now,
                message=reason,
            )
        )

    def _publish(self, event: OrderEvent) -> None:
        self.producer.send(TOPIC_ORDERS, event.to_dict(), key=event.symbol)

    def _heartbeat(self) -> None:
        now = time.time()
        if now - self._last_heartbeat < 60:
            return
        self._last_heartbeat = now
        mids = self.market.mids()
        positions = {
            symbol: round(pos.units, 2)
            for symbol, pos in self.portfolio.positions.items()
            if abs(pos.units) > 0
        }
        day = utc_day(now_ms())
        daily = self.store.load_daily(day)
        logger.info(
            "heartbeat pos=%s unrealized=%.2f realized_hoy=%.2f stats=%s",
            positions,
            self.portfolio.unrealized(mids),
            daily["realized"],
            self._counts,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ejecutor de senales FX")
    parser.add_argument("--config", default="config/executor.yaml")
    parser.add_argument("--broker", default=None, help="paper|ib (override de BROKER)")
    parser.add_argument("--once", action="store_true", help="procesa mensajes disponibles y sale")
    args = parser.parse_args(argv)

    setup_logging("executor")
    config = load_config(args.config)
    broker_name = args.broker or env("BROKER", config.get("broker", "paper"))
    order_units = env_float("ORDER_UNITS", float(config.get("default_units", 25_000)))
    executor = Executor(config, broker_name, order_units)

    def _stop(signum: int, _frame: object) -> None:
        logger.info("senal %s recibida, cerrando", signum)
        executor.stop = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    if args.once:
        executor.start()
        executor.shutdown()
        return 0
    executor.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
