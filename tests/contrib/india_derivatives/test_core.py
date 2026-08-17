# Licensed under the MIT License.
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from qlib.contrib.india_derivatives import (
    DerivativeInstrument,
    InstrumentType,
    LiveMarketEngine,
    LiveTradingDisabled,
    MarketQuote,
    OrderRequest,
    OrderType,
    PaperBroker,
    RiskEngine,
    RiskLimits,
    Side,
    UpstoxBroker,
    UpstoxInstrumentCatalog,
    UpstoxMarketDataStream,
)


def make_instrument() -> DerivativeInstrument:
    return DerivativeInstrument(
        instrument_key="NSE_FO|TEST",
        trading_symbol="NIFTY TEST CE",
        name="NIFTY",
        exchange="NSE",
        segment="NSE_FO",
        instrument_type=InstrumentType.CALL,
        expiry=datetime(2026, 8, 25),
        lot_size=75,
        tick_size=Decimal("0.05"),
        freeze_quantity=1800,
        underlying_symbol="NIFTY",
        strike_price=Decimal("25000"),
    )


def make_quote(price: str = "100") -> MarketQuote:
    return MarketQuote(
        instrument_key="NSE_FO|TEST",
        timestamp=datetime.now(timezone.utc),
        last_price=Decimal(price),
        bid=Decimal(price),
        ask=Decimal(price),
        open_interest=1000,
    )


def make_risk() -> RiskEngine:
    return RiskEngine(
        RiskLimits(
            max_order_quantity=750,
            max_open_orders=5,
            max_net_lots=10,
            max_daily_loss=Decimal("10000"),
            max_notional=Decimal("1000000"),
            max_quote_age_seconds=10,
        )
    )


def test_instrument_quantity_and_tick_validation():
    instrument = make_instrument()
    instrument.validate_quantity(150)
    instrument.validate_price(Decimal("100.05"))
    with pytest.raises(ValueError):
        instrument.validate_quantity(100)
    with pytest.raises(ValueError):
        instrument.validate_price(Decimal("100.03"))


def test_instrument_normalization():
    instrument = UpstoxInstrumentCatalog._normalize(
        {
            "instrument_key": "NSE_FO|1",
            "trading_symbol": "NIFTY 25000 CE 25 AUG 26",
            "name": "NIFTY",
            "exchange": "NSE",
            "segment": "NSE_FO",
            "instrument_type": "CE",
            "expiry": "2026-08-25",
            "lot_size": 75,
            "tick_size": 5,
            "freeze_quantity": 1800,
            "underlying_symbol": "NIFTY",
            "strike_price": 25000,
        }
    )
    assert instrument.instrument_type == InstrumentType.CALL
    assert instrument.lot_size == 75
    assert instrument.strike_price == Decimal("25000")


def test_market_feed_normalization():
    quotes = []
    stream = UpstoxMarketDataStream("token", on_quote=quotes.append)
    stream._on_message(
        {
            "type": "live_feed",
            "currentTs": "1787000000000",
            "feeds": {
                "NSE_FO|1": {
                    "ltpc": {"ltp": 101.25, "cp": 99.0, "ltq": 75, "ltt": "1787000000000"},
                    "oi": 1200,
                    "optionGreeks": {"iv": 14.2, "delta": 0.51},
                }
            },
        }
    )
    assert len(quotes) == 1
    assert quotes[0].last_price == Decimal("101.25")
    assert quotes[0].open_interest == 1200
    assert quotes[0].delta == Decimal("0.51")


def test_paper_broker_fills_and_updates_position():
    instrument = make_instrument()
    broker = PaperBroker({instrument.instrument_key: instrument}, risk=make_risk())
    broker.update_quote(make_quote())
    update = broker.place_order(
        OrderRequest(
            instrument_key=instrument.instrument_key,
            side=Side.BUY,
            quantity=75,
            order_type=OrderType.LIMIT,
            price=Decimal("100"),
        )
    )
    assert update.status.value == "COMPLETE"
    assert broker.positions[instrument.instrument_key].quantity == 75


def test_market_orders_are_disabled_by_default():
    instrument = make_instrument()
    broker = PaperBroker({instrument.instrument_key: instrument}, risk=make_risk())
    broker.update_quote(make_quote())
    with pytest.raises(Exception):
        broker.place_order(
            OrderRequest(
                instrument_key=instrument.instrument_key,
                side=Side.BUY,
                quantity=75,
                order_type=OrderType.MARKET,
            )
        )


def test_upstox_live_orders_are_disabled_by_default():
    broker = UpstoxBroker("token")
    with pytest.raises(LiveTradingDisabled):
        broker.place_order(OrderRequest("NSE_FO|TEST", Side.BUY, 75, OrderType.LIMIT, price=Decimal("100")), make_instrument())


def test_live_market_engine_routes_strategy_to_paper_broker():
    instrument = make_instrument()
    risk = make_risk()
    broker = PaperBroker({instrument.instrument_key: instrument}, risk=risk)
    stream = UpstoxMarketDataStream("token")
    emitted = {"done": False}

    def strategy(quote, _quotes):
        if emitted["done"]:
            return []
        emitted["done"] = True
        return [
            OrderRequest(
                instrument_key=quote.instrument_key,
                side=Side.BUY,
                quantity=75,
                order_type=OrderType.LIMIT,
                price=quote.last_price,
            )
        ]

    engine = LiveMarketEngine(stream, broker, {instrument.instrument_key: instrument}, strategy, risk=risk)
    engine.on_quote(make_quote())
    assert broker.positions[instrument.instrument_key].quantity == 75
    assert engine.order_updates[-1].status.value == "COMPLETE"
