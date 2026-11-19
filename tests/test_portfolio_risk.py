import pytest

from src.common.contracts import Signal
from src.common.timeutil import now_ms
from src.executor.market import MarketSnapshot
from src.executor.portfolio import Portfolio
from src.executor.risk import RiskContext, RiskLimits, RiskManager


def test_portfolio_average_and_realized():
    portfolio = Portfolio()
    portfolio.apply_fill("EURUSD", 10_000, 1.08, day="2026-01-01")
    portfolio.apply_fill("EURUSD", 10_000, 1.09, day="2026-01-01")
    position = portfolio.positions["EURUSD"]
    assert position.units == 20_000
    assert position.avg_price == 1.085

    pnl = portfolio.apply_fill("EURUSD", -20_000, 1.10, day="2026-01-01")
    assert pnl == pytest.approx(300.0)
    assert portfolio.position("EURUSD") == 0
    assert portfolio.realized_by_day["2026-01-01"] == pytest.approx(300.0)


def test_portfolio_flip():
    portfolio = Portfolio()
    portfolio.apply_fill("EURUSD", 10_000, 1.08, day="2026-01-01")
    pnl = portfolio.apply_fill("EURUSD", -20_000, 1.09, day="2026-01-01")
    assert pnl == pytest.approx(100.0)
    assert portfolio.position("EURUSD") == -10_000
    assert portfolio.positions["EURUSD"].avg_price == 1.09


def make_signal(price: float = 1.085, side: str = "BUY") -> Signal:
    return Signal("algo", "EURUSD", side, price, now_ms())


def make_ctx(market: MarketSnapshot | None, **overrides) -> RiskContext:
    now = now_ms()
    values = {
        "now_ms": now,
        "market": market,
        "position_units": 0.0,
        "orders_last_minute": 0,
        "signals_today": 0,
        "daily_pnl": 0.0,
        "duplicate": False,
        "last_order_ts": None,
        "open_orders": 0,
    }
    values.update(overrides)
    return RiskContext(**values)


def test_risk_allows_valid_signal():
    now = now_ms()
    manager = RiskManager(RiskLimits(), default_units=25_000)
    decision = manager.evaluate(
        make_signal(),
        make_ctx(MarketSnapshot("EURUSD", 1.0849, 1.0851, now)),
    )
    assert decision.allowed
    assert decision.delta_units == 25_000
    assert decision.target_units == 25_000


def test_risk_rejects_wide_spread():
    now = now_ms()
    manager = RiskManager(RiskLimits())
    decision = manager.evaluate(
        make_signal(),
        make_ctx(MarketSnapshot("EURUSD", 1.0850, 1.0855, now)),
    )
    assert not decision.allowed
    assert decision.reason.startswith("spread_too_wide")


def test_risk_rejects_price_deviation():
    now = now_ms()
    manager = RiskManager(RiskLimits())
    decision = manager.evaluate(
        make_signal(price=1.1000),
        make_ctx(MarketSnapshot("EURUSD", 1.0849, 1.0851, now)),
    )
    assert not decision.allowed
    assert decision.reason.startswith("price_deviation")


def test_risk_rejects_stale_market():
    manager = RiskManager(RiskLimits(max_tick_age_ms=1000))
    stale = MarketSnapshot("EURUSD", 1.0849, 1.0851, now_ms() - 5000)
    decision = manager.evaluate(make_signal(), make_ctx(stale))
    assert not decision.allowed
    assert decision.reason.startswith("stale_market_data")


def test_risk_rejects_daily_loss_and_cooldown():
    now = now_ms()
    market = MarketSnapshot("EURUSD", 1.0849, 1.0851, now)
    manager = RiskManager(RiskLimits(max_daily_loss_usd=100))
    assert not manager.evaluate(
        make_signal(), make_ctx(market, daily_pnl=-101)
    ).allowed
    decision = manager.evaluate(
        make_signal(), make_ctx(market, last_order_ts=now - 1000)
    )
    assert not decision.allowed
    assert decision.reason.startswith("cooldown")


def test_risk_no_change_at_max_position():
    now = now_ms()
    manager = RiskManager(RiskLimits(max_position_units=25_000), default_units=25_000)
    decision = manager.evaluate(
        make_signal(),
        make_ctx(MarketSnapshot("EURUSD", 1.0849, 1.0851, now), position_units=25_000),
    )
    assert not decision.allowed
    assert decision.reason == "no_position_change"


def test_risk_flip_allowed():
    now = now_ms()
    manager = RiskManager(RiskLimits(max_position_units=25_000), default_units=25_000)
    decision = manager.evaluate(
        make_signal(side="SELL"),
        make_ctx(MarketSnapshot("EURUSD", 1.0849, 1.0851, now), position_units=25_000),
    )
    assert decision.allowed
    assert decision.delta_units == -50_000
