# Licensed under the MIT License.
"""Risk validation for Indian derivatives order intents."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Mapping, Optional

from .models import (
    DerivativeInstrument,
    MarketQuote,
    OrderRequest,
    OrderStatus,
    OrderUpdate,
    Position,
    RiskLimits,
    RiskViolation,
)


class RiskEngine:
    """Validate an order before it reaches paper or live execution."""

    def __init__(self, limits: RiskLimits):
        self.limits = limits

    def validate_order(
        self,
        request: OrderRequest,
        instrument: DerivativeInstrument,
        quote: Optional[MarketQuote] = None,
        positions: Optional[Mapping[str, Position]] = None,
        open_orders: int = 0,
        daily_pnl: Decimal = Decimal("0"),
    ) -> None:
        """Raise :class:`RiskViolation` when the order is unsafe."""
        instrument.validate_quantity(request.quantity)
        instrument.validate_price(request.price)
        instrument.validate_price(request.trigger_price)

        if self.limits.max_order_quantity <= 0:
            raise RiskViolation("max_order_quantity must be configured above zero before execution")
        if request.quantity > self.limits.max_order_quantity:
            raise RiskViolation(
                f"order quantity {request.quantity} exceeds configured maximum {self.limits.max_order_quantity}"
            )
        if self.limits.max_open_orders <= 0:
            raise RiskViolation("max_open_orders must be configured above zero before execution")
        if open_orders >= self.limits.max_open_orders:
            raise RiskViolation("maximum number of open orders has been reached")
        if request.order_type.value == "MARKET" and not self.limits.allow_market_orders:
            raise RiskViolation("market orders are disabled by the risk policy")

        if quote is not None:
            timestamp = quote.timestamp
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=timezone.utc)
            age = (datetime.now(timezone.utc) - timestamp).total_seconds()
            if age > self.limits.max_quote_age_seconds:
                raise RiskViolation(f"quote is stale by {age:.3f} seconds")
            if age < -1:
                raise RiskViolation("quote timestamp is in the future")

        reference_price = request.price
        if reference_price is None and quote is not None:
            reference_price = quote.last_price or quote.ask or quote.bid
        if reference_price is None:
            raise RiskViolation("a reference price is required for notional validation")
        notional = Decimal(request.quantity) * reference_price
        if self.limits.max_notional <= 0:
            raise RiskViolation("max_notional must be configured above zero before execution")
        if notional > self.limits.max_notional:
            raise RiskViolation(f"order notional {notional} exceeds maximum {self.limits.max_notional}")

        current_position = (positions or {}).get(request.instrument_key)
        resulting_quantity = (current_position.quantity if current_position else 0) + (
            request.quantity if request.side.value == "BUY" else -request.quantity
        )
        if self.limits.max_net_lots <= 0:
            raise RiskViolation("max_net_lots must be configured above zero before execution")
        if abs(resulting_quantity) > self.limits.max_net_lots * instrument.lot_size:
            raise RiskViolation("resulting net position exceeds max_net_lots")
        if daily_pnl <= -abs(self.limits.max_daily_loss) and self.limits.max_daily_loss > 0:
            raise RiskViolation("daily loss limit has already been breached")

    def validate_live_activation(self, live_enabled: bool, confirmation_phrase: Optional[str]) -> None:
        """Require two explicit gates before live execution is allowed."""
        if not live_enabled:
            raise RiskViolation("live trading is disabled; use paper mode or explicitly enable live mode")
        if confirmation_phrase != "I_UNDERSTAND_LIVE_RISK":
            raise RiskViolation("live trading requires the exact confirmation phrase")
