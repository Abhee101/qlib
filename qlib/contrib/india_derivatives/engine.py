# Licensed under the MIT License.
"""Live-market orchestration for data, strategy, risk, and execution."""

from __future__ import annotations

import json
import logging
import threading
from dataclasses import asdict
from pathlib import Path
from typing import Callable, Iterable, Mapping, Optional, Protocol, Sequence

from .broker import PaperBroker, UpstoxBroker
from .models import (
    DerivativeInstrument,
    MarketQuote,
    MarketStatus,
    OrderRequest,
    OrderUpdate,
    Position,
)
from .risk import RiskEngine
from .stream import UpstoxMarketDataStream


LOGGER = logging.getLogger(__name__)


class OrderBroker(Protocol):
    """Minimal broker protocol required by the engine."""

    def place_order(self, request: OrderRequest, *args, **kwargs) -> OrderUpdate:
        ...


StrategyCallback = Callable[[MarketQuote, Mapping[str, MarketQuote]], Iterable[OrderRequest]]


class LiveMarketEngine:
    """Connect a live quote stream to a strategy and a paper/live broker.

    The engine does not contain a trading strategy.  It invokes the supplied
    callback after each normalized quote, making the strategy independently
    testable and allowing the same callback to be used in paper mode and, only
    after explicit activation, through the Upstox adapter.
    """

    def __init__(
        self,
        stream: UpstoxMarketDataStream,
        broker: object,
        instruments: Mapping[str, DerivativeInstrument],
        strategy: StrategyCallback,
        risk: Optional[RiskEngine] = None,
        audit_path: Optional[str | Path] = None,
    ):
        self.stream = stream
        self.broker = broker
        self.instruments = dict(instruments)
        self.strategy = strategy
        self.risk = risk
        self.audit_path = Path(audit_path) if audit_path else None
        self.quotes: dict[str, MarketQuote] = {}
        self.status: Optional[MarketStatus] = None
        self.order_updates: list[OrderUpdate] = []
        self._audit_lock = threading.Lock()
        self.stream.on_quote = self.on_quote
        self.stream.on_status = self.on_status
        self.stream.on_error = self.on_error

    def start(self, blocking: bool = True) -> None:
        """Start the market stream."""
        self.stream.connect(blocking=blocking)

    def stop(self) -> None:
        """Stop the market stream."""
        self.stream.stop()

    def on_status(self, status: MarketStatus) -> None:
        self.status = status
        self._audit("market_status", status)

    def on_error(self, error: Exception) -> None:
        LOGGER.error("market engine stream error: %s", error)
        self._audit("stream_error", {"message": str(error)})

    def on_quote(self, quote: MarketQuote) -> None:
        """Process one quote and route any strategy order intents."""
        self.quotes[quote.instrument_key] = quote
        self._audit("quote", quote)

        if isinstance(self.broker, PaperBroker):
            for update in self.broker.update_quote(quote):
                self._record_order_update(update)

        requests = list(self.strategy(quote, dict(self.quotes)))
        for request in requests:
            self._process_order(request, quote)

    def _process_order(self, request: OrderRequest, quote: MarketQuote) -> None:
        instrument = self.instruments.get(request.instrument_key)
        if instrument is None:
            self._audit("order_rejected", {"reason": "unknown instrument", "request": request})
            return
        try:
            if self.risk:
                positions = getattr(self.broker, "positions", {})
                open_orders = int(getattr(self.broker, "open_orders_count", 0))
                self.risk.validate_order(
                    request,
                    instrument,
                    quote=self.quotes.get(request.instrument_key, quote),
                    positions=positions,
                    open_orders=open_orders,
                )
            if isinstance(self.broker, PaperBroker):
                update = self.broker.place_order(request)
            elif isinstance(self.broker, UpstoxBroker):
                update = self.broker.place_order(
                    request,
                    instrument,
                    quote=self.quotes.get(request.instrument_key, quote),
                    positions=getattr(self.broker, "positions", {}),
                    open_orders=int(getattr(self.broker, "open_orders_count", 0)),
                )
            else:
                update = self.broker.place_order(request)
            self._record_order_update(update)
        except Exception as exc:
            LOGGER.warning("order intent rejected: %s", exc)
            self._audit("order_rejected", {"reason": str(exc), "request": request})

    def _record_order_update(self, update: OrderUpdate) -> None:
        self.order_updates.append(update)
        self._audit("order_update", update)

    def _audit(self, event_type: str, payload: object) -> None:
        if not self.audit_path:
            return
        self.audit_path.parent.mkdir(parents=True, exist_ok=True)
        if hasattr(payload, "__dataclass_fields__"):
            record = asdict(payload)
        elif isinstance(payload, dict):
            record = dict(payload)
        else:
            record = {"value": str(payload)}
        record["event_type"] = event_type
        with self._audit_lock, self.audit_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, default=str, sort_keys=True) + "\n")
