# Licensed under the MIT License.
"""Provider-neutral models for Indian index derivatives workflows.

The module intentionally contains no broker-specific classes.  It is the
contract between data adapters, strategies, risk controls, paper execution,
and live execution adapters.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple


class InstrumentType(str, Enum):
    """Instrument categories used by the derivatives pipeline."""

    INDEX = "INDEX"
    FUTURE = "FUT"
    CALL = "CE"
    PUT = "PE"


class Side(str, Enum):
    """Order direction."""

    BUY = "BUY"
    SELL = "SELL"


class OrderType(str, Enum):
    """Supported order types for paper and live adapters."""

    MARKET = "MARKET"
    LIMIT = "LIMIT"
    SL = "SL"
    SL_M = "SL-M"


class OrderStatus(str, Enum):
    """Canonical order lifecycle states."""

    CREATED = "CREATED"
    ACCEPTED = "ACCEPTED"
    OPEN = "OPEN"
    COMPLETE = "COMPLETE"
    PARTIAL = "PARTIAL"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class DerivativeInstrument:
    """A point-in-time description of a tradable NSE derivative contract."""

    instrument_key: str
    trading_symbol: str
    name: str
    exchange: str
    segment: str
    instrument_type: InstrumentType
    expiry: Optional[datetime]
    lot_size: int
    tick_size: Decimal
    freeze_quantity: Optional[int] = None
    underlying_key: Optional[str] = None
    underlying_symbol: Optional[str] = None
    strike_price: Optional[Decimal] = None
    weekly: Optional[bool] = None
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False)

    def validate_quantity(self, quantity: int) -> None:
        """Validate that a quantity is positive and lot-size aligned."""
        if quantity <= 0:
            raise ValueError("quantity must be positive")
        if self.lot_size <= 0:
            raise ValueError("instrument lot_size must be positive")
        if quantity % self.lot_size != 0:
            raise ValueError(f"quantity {quantity} is not a multiple of lot size {self.lot_size}")
        if self.freeze_quantity and quantity > self.freeze_quantity:
            raise ValueError(
                f"quantity {quantity} exceeds freeze quantity {self.freeze_quantity}; enable explicit slicing"
            )

    def validate_price(self, price: Optional[Decimal]) -> None:
        """Validate a limit or trigger price against the contract tick size."""
        if price is None:
            return
        if price < 0:
            raise ValueError("price cannot be negative")
        if self.tick_size <= 0:
            raise ValueError("instrument tick_size must be positive")
        ticks = price / self.tick_size
        if ticks != ticks.to_integral_value():
            raise ValueError(f"price {price} is not aligned to tick size {self.tick_size}")


@dataclass(frozen=True)
class MarketQuote:
    """Normalized quote/event emitted by a data adapter."""

    instrument_key: str
    timestamp: datetime
    last_price: Optional[Decimal]
    previous_close: Optional[Decimal] = None
    last_quantity: Optional[int] = None
    bid: Optional[Decimal] = None
    ask: Optional[Decimal] = None
    bid_quantity: Optional[int] = None
    ask_quantity: Optional[int] = None
    open_price: Optional[Decimal] = None
    high_price: Optional[Decimal] = None
    low_price: Optional[Decimal] = None
    volume: Optional[int] = None
    open_interest: Optional[int] = None
    implied_volatility: Optional[Decimal] = None
    delta: Optional[Decimal] = None
    gamma: Optional[Decimal] = None
    theta: Optional[Decimal] = None
    vega: Optional[Decimal] = None
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False)

    @property
    def is_stale_timestamp(self) -> bool:
        """Return whether the event timestamp is in the future or malformed."""
        now = datetime.now(timezone.utc)
        timestamp = self.timestamp
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        return timestamp > now


@dataclass(frozen=True)
class MarketStatus:
    """Market-segment status emitted when a stream connects."""

    timestamp: datetime
    segments: Mapping[str, str]
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False)


@dataclass(frozen=True)
class OrderRequest:
    """Provider-neutral order intent.

    The live adapter rejects this object unless the caller explicitly enables
    live execution and supplies a matching risk policy.
    """

    instrument_key: str
    side: Side
    quantity: int
    order_type: OrderType
    product: str = "D"
    validity: str = "DAY"
    price: Optional[Decimal] = None
    trigger_price: Optional[Decimal] = None
    tag: Optional[str] = None
    disclosed_quantity: int = 0
    slice: bool = False
    market_protection: int = -1
    metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class OrderUpdate:
    """Canonical order update used for audit logs and reconciliation."""

    broker_order_id: str
    status: OrderStatus
    timestamp: datetime
    instrument_key: Optional[str] = None
    filled_quantity: int = 0
    average_price: Optional[Decimal] = None
    message: Optional[str] = None
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False)


@dataclass(frozen=True)
class Position:
    """A normalized net position used by risk checks."""

    instrument_key: str
    quantity: int
    average_price: Optional[Decimal] = None
    realized_pnl: Decimal = Decimal("0")
    unrealized_pnl: Decimal = Decimal("0")


@dataclass(frozen=True)
class RiskLimits:
    """Conservative default limits for the initial paper/live boundary."""

    max_order_quantity: int = 0
    max_open_orders: int = 0
    max_net_lots: int = 0
    max_daily_loss: Decimal = Decimal("0")
    max_notional: Decimal = Decimal("0")
    max_quote_age_seconds: float = 3.0
    allow_market_orders: bool = False


class RiskViolation(ValueError):
    """Raised when a proposed order violates configured risk limits."""


@dataclass(frozen=True)
class StrategySignal:
    """Strategy output before it becomes an order intent."""

    instrument_key: str
    side: Side
    quantity: int
    reason: str
    confidence: Optional[Decimal] = None
    metadata: Mapping[str, Any] = field(default_factory=dict)


def utc_now() -> datetime:
    """Return an aware UTC timestamp for audit records."""
    return datetime.now(timezone.utc)


def as_decimal(value: Any) -> Optional[Decimal]:
    """Convert broker values to Decimal without losing financial precision."""
    if value is None or value == "":
        return None
    return Decimal(str(value))


def first_present(mapping: Mapping[str, Any], *paths: Sequence[str]) -> Any:
    """Return the first non-null nested value from a mapping."""
    for path in paths:
        current: Any = mapping
        try:
            for key in path:
                if not isinstance(current, Mapping):
                    raise KeyError(key)
                current = current[key]
        except (KeyError, TypeError):
            continue
        if current is not None:
            return current
    return None
