# Licensed under the MIT License.
"""Paper and Upstox execution adapters for Indian derivatives."""

from __future__ import annotations

import json
import os
import threading
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Mapping, Optional
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .models import (
    DerivativeInstrument,
    MarketQuote,
    OrderRequest,
    OrderStatus,
    OrderUpdate,
    Position,
    Side,
    as_decimal,
    utc_now,
)
from .risk import RiskEngine


UPSTOX_ORDER_BASE = "https://api-hft.upstox.com/v3/order"
UPSTOX_API_BASE = "https://api.upstox.com/v2"


class BrokerError(RuntimeError):
    """Raised when a broker request fails."""


class LiveTradingDisabled(BrokerError):
    """Raised when live order placement has not been explicitly activated."""


class PaperBroker:
    """Deterministic in-memory broker for live-market paper trading.

    Orders are filled against the most recent quote supplied through
    :meth:`update_quote`.  This is intentionally simple and auditable; a
    production paper environment can later be replaced with a persistent
    event-driven simulator without changing strategy code.
    """

    def __init__(self, instruments: Mapping[str, DerivativeInstrument], risk: Optional[RiskEngine] = None):
        self.instruments = dict(instruments)
        self.risk = risk
        self.quotes: Dict[str, MarketQuote] = {}
        self.orders: Dict[str, OrderUpdate] = {}
        self.positions: Dict[str, Position] = {}
        self._lock = threading.RLock()

    def update_quote(self, quote: MarketQuote) -> List[OrderUpdate]:
        """Store a quote and fill eligible paper orders."""
        updates: List[OrderUpdate] = []
        with self._lock:
            self.quotes[quote.instrument_key] = quote
            for order_id, update in list(self.orders.items()):
                if update.status not in {OrderStatus.OPEN, OrderStatus.PARTIAL}:
                    continue
                if update.instrument_key != quote.instrument_key:
                    continue
                request = update.raw.get("request")
                if not isinstance(request, OrderRequest):
                    continue
                fill_price = self._fill_price(request, quote)
                if fill_price is None:
                    continue
                filled = request.quantity
                self.orders[order_id] = OrderUpdate(
                    broker_order_id=order_id,
                    status=OrderStatus.COMPLETE,
                    timestamp=quote.timestamp,
                    instrument_key=request.instrument_key,
                    filled_quantity=filled,
                    average_price=fill_price,
                    message="paper fill",
                    raw={"request": request, "quote": quote},
                )
                self._apply_position(request, filled, fill_price)
                updates.append(self.orders[order_id])
        return updates

    def place_order(self, request: OrderRequest) -> OrderUpdate:
        """Create a paper order, filling immediately when the quote permits."""
        with self._lock:
            instrument = self.instruments[request.instrument_key]
            quote = self.quotes.get(request.instrument_key)
            if self.risk:
                self.risk.validate_order(
                    request,
                    instrument,
                    quote=quote,
                    positions=self.positions,
                    open_orders=self.open_orders_count,
                )
            order_id = f"PAPER-{uuid.uuid4().hex[:16]}"
            fill_price = self._fill_price(request, quote) if quote else None
            if fill_price is not None:
                update = OrderUpdate(
                    broker_order_id=order_id,
                    status=OrderStatus.COMPLETE,
                    timestamp=utc_now(),
                    instrument_key=request.instrument_key,
                    filled_quantity=request.quantity,
                    average_price=fill_price,
                    message="paper fill",
                    raw={"request": request, "quote": quote},
                )
                self._apply_position(request, request.quantity, fill_price)
            else:
                update = OrderUpdate(
                    broker_order_id=order_id,
                    status=OrderStatus.OPEN,
                    timestamp=utc_now(),
                    instrument_key=request.instrument_key,
                    message="paper order open",
                    raw={"request": request},
                )
            self.orders[order_id] = update
            return update

    def cancel_order(self, broker_order_id: str) -> OrderUpdate:
        """Cancel an open paper order."""
        with self._lock:
            current = self.orders[broker_order_id]
            if current.status not in {OrderStatus.OPEN, OrderStatus.PARTIAL}:
                return current
            update = OrderUpdate(
                broker_order_id=broker_order_id,
                status=OrderStatus.CANCELLED,
                timestamp=utc_now(),
                instrument_key=current.instrument_key,
                message="paper cancellation",
                raw=current.raw,
            )
            self.orders[broker_order_id] = update
            return update

    @property
    def open_orders_count(self) -> int:
        return sum(update.status in {OrderStatus.OPEN, OrderStatus.PARTIAL} for update in self.orders.values())

    def _fill_price(self, request: OrderRequest, quote: Optional[MarketQuote]) -> Optional[Decimal]:
        if quote is None:
            return None
        if request.order_type.value == "MARKET":
            return (quote.ask if request.side == Side.BUY else quote.bid) or quote.last_price
        if request.order_type.value != "LIMIT" or request.price is None:
            return None
        if request.side == Side.BUY and quote.ask is not None and quote.ask <= request.price:
            return quote.ask
        if request.side == Side.SELL and quote.bid is not None and quote.bid >= request.price:
            return quote.bid
        return None

    def _apply_position(self, request: OrderRequest, quantity: int, price: Decimal) -> None:
        old = self.positions.get(request.instrument_key)
        signed = quantity if request.side == Side.BUY else -quantity
        old_quantity = old.quantity if old else 0
        new_quantity = old_quantity + signed
        if new_quantity == 0:
            self.positions.pop(request.instrument_key, None)
            return
        if old and old_quantity and old_quantity * signed > 0 and old.average_price is not None:
            average = (abs(old_quantity) * old.average_price + abs(signed) * price) / abs(new_quantity)
        else:
            average = price
        self.positions[request.instrument_key] = Position(
            instrument_key=request.instrument_key,
            quantity=new_quantity,
            average_price=average,
            realized_pnl=old.realized_pnl if old else Decimal("0"),
            unrealized_pnl=Decimal("0"),
        )


class UpstoxBroker:
    """Upstox V3 order adapter with live placement disabled by default."""

    def __init__(
        self,
        access_token: str,
        risk: Optional[RiskEngine] = None,
        live_enabled: bool = False,
        confirmation_phrase: Optional[str] = None,
        order_base: str = UPSTOX_ORDER_BASE,
        api_base: str = UPSTOX_API_BASE,
        timeout: float = 15.0,
    ):
        if not access_token:
            raise ValueError("an Upstox access token is required")
        self.access_token = access_token
        self.risk = risk
        self.live_enabled = live_enabled
        self.confirmation_phrase = confirmation_phrase
        self.order_base = order_base.rstrip("/")
        self.api_base = api_base.rstrip("/")
        self.timeout = timeout

    @classmethod
    def from_env(cls, risk: Optional[RiskEngine] = None) -> "UpstoxBroker":
        """Build the adapter from environment variables without enabling live mode."""
        return cls(
            access_token=os.environ.get("UPSTOX_ACCESS_TOKEN", ""),
            risk=risk,
            live_enabled=os.environ.get("QLIB_UPSTOX_LIVE_ENABLED", "false").lower() == "true",
            confirmation_phrase=os.environ.get("QLIB_UPSTOX_LIVE_CONFIRMATION"),
        )

    def _ensure_live(self) -> None:
        if not self.live_enabled or self.confirmation_phrase != "I_UNDERSTAND_LIVE_RISK":
            raise LiveTradingDisabled(
                "live orders are disabled; set QLIB_UPSTOX_LIVE_ENABLED=true and explicitly provide "
                "QLIB_UPSTOX_LIVE_CONFIRMATION=I_UNDERSTAND_LIVE_RISK"
            )

    def _request_at(
        self, base_url: str, method: str, path: str, body: Optional[Mapping[str, Any]] = None
    ) -> Mapping[str, Any]:
        url = f"{base_url.rstrip('/')}/{path.lstrip('/')}"
        request = Request(
            url,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.access_token}",
            },
            data=json.dumps(body).encode("utf-8") if body is not None else None,
            method=method,
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except Exception as exc:  # pragma: no cover - network-specific
            raise BrokerError(f"Upstox order request failed: {exc}") from exc
        if payload.get("status") != "success":
            raise BrokerError(f"Upstox rejected the request: {payload}")
        return payload

    def _request(self, method: str, path: str, body: Optional[Mapping[str, Any]] = None) -> Mapping[str, Any]:
        return self._request_at(self.order_base, method, path, body)

    def get_order_details(self, broker_order_id: str) -> Mapping[str, Any]:
        """Fetch the latest order state from Upstox's v2 order-details API."""
        self._ensure_live()
        return self._request_at(self.api_base, "GET", f"order/details?{urlencode({'order_id': broker_order_id})}")

    def get_order_history(self, broker_order_id: str) -> Mapping[str, Any]:
        """Fetch the broker's state-transition history for an order."""
        self._ensure_live()
        return self._request_at(self.api_base, "GET", f"order/history?{urlencode({'order_id': broker_order_id})}")

    def reconcile_order(self, broker_order_id: str) -> OrderUpdate:
        """Convert Upstox's latest order state into the canonical order model."""
        payload = self.get_order_details(broker_order_id)
        data = payload.get("data", {})
        status_value = str(data.get("status", "unknown")).upper().replace(" ", "_")
        status_map = {
            "VALIDATION_PENDING": OrderStatus.ACCEPTED,
            "OPEN_PENDING": OrderStatus.OPEN,
            "OPEN": OrderStatus.OPEN,
            "TRIGGER_PENDING": OrderStatus.OPEN,
            "COMPLETE": OrderStatus.COMPLETE,
            "PARTIAL": OrderStatus.PARTIAL,
            "CANCELLED": OrderStatus.CANCELLED,
            "REJECTED": OrderStatus.REJECTED,
        }
        status = status_map.get(status_value, OrderStatus.UNKNOWN)
        timestamp = utc_now()
        return OrderUpdate(
            broker_order_id=str(data.get("order_id", broker_order_id)),
            status=status,
            timestamp=timestamp,
            instrument_key=data.get("instrument_token"),
            filled_quantity=int(data.get("filled_quantity") or 0),
            average_price=as_decimal(data.get("average_price")),
            message=data.get("status_message") or data.get("status_message_raw"),
            raw={"response": payload, "order": data},
        )

    def place_order(
        self,
        request: OrderRequest,
        instrument: DerivativeInstrument,
        quote: Optional[MarketQuote] = None,
        positions: Optional[Mapping[str, Position]] = None,
        open_orders: int = 0,
    ) -> OrderUpdate:
        """Place a documented Upstox V3 order only after explicit safety gates."""
        self._ensure_live()
        if self.risk:
            self.risk.validate_order(
                request,
                instrument,
                quote=quote,
                positions=positions,
                open_orders=open_orders,
            )
        body = {
            "quantity": request.quantity,
            "product": request.product,
            "validity": request.validity,
            "price": float(request.price or Decimal("0")),
            "tag": request.tag or "qlib-india",
            "instrument_token": request.instrument_key,
            "order_type": request.order_type.value,
            "transaction_type": request.side.value,
            "disclosed_quantity": request.disclosed_quantity,
            "trigger_price": float(request.trigger_price or Decimal("0")),
            "is_amo": False,
            "slice": request.slice,
            "market_protection": request.market_protection,
        }
        payload = self._request("POST", "place", body)
        order_ids = payload.get("data", {}).get("order_ids", [])
        if not order_ids:
            raise BrokerError(f"Upstox returned no order ID: {payload}")
        order_id = str(order_ids[0])
        return OrderUpdate(
            broker_order_id=order_id,
            status=OrderStatus.ACCEPTED,
            timestamp=utc_now(),
            instrument_key=request.instrument_key,
            message="accepted by Upstox; fill requires reconciliation",
            raw={"request": request, "response": payload},
        )

    def modify_order(self, broker_order_id: str, body: Mapping[str, Any]) -> Mapping[str, Any]:
        """Modify an open order after live mode is explicitly enabled."""
        self._ensure_live()
        payload = dict(body)
        payload["order_id"] = broker_order_id
        return self._request("PUT", "modify", payload)

    def cancel_order(self, broker_order_id: str) -> Mapping[str, Any]:
        """Cancel an open order after live mode is explicitly enabled."""
        self._ensure_live()
        return self._request("DELETE", f"cancel?{urlencode({'order_id': broker_order_id})}")
