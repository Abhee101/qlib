# Licensed under the MIT License.
"""Live Upstox Market Stream Feed V3 adapter."""

from __future__ import annotations

import json
import logging
import threading
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable, Dict, Iterable, Mapping, Optional, Sequence

from .models import MarketQuote, MarketStatus, as_decimal, first_present


LOGGER = logging.getLogger(__name__)


class UpstoxMarketDataStream:
    """Normalize Upstox's MarketDataStreamerV3 events.

    The SDK is imported lazily, so Qlib can still be installed and used for
    offline work without installing the broker SDK.  This class does not place
    orders and can safely be used in paper-trading or data-capture processes.
    """

    def __init__(
        self,
        access_token: str,
        instrument_keys: Optional[Sequence[str]] = None,
        mode: str = "full",
        on_quote: Optional[Callable[[MarketQuote], None]] = None,
        on_status: Optional[Callable[[MarketStatus], None]] = None,
        on_error: Optional[Callable[[Exception], None]] = None,
        sdk_client: Any = None,
    ):
        if not access_token:
            raise ValueError("an Upstox access token is required")
        if mode not in {"ltpc", "full", "option_greeks", "full_d30"}:
            raise ValueError(f"unsupported Upstox subscription mode: {mode}")
        self.access_token = access_token
        self.instrument_keys = list(instrument_keys or [])
        self.mode = mode
        self.on_quote = on_quote
        self.on_status = on_status
        self.on_error = on_error
        self._sdk_client = sdk_client
        self._streamer: Any = None
        self._connected = threading.Event()
        self._stopped = threading.Event()

    @property
    def connected(self) -> bool:
        """Whether the adapter has received the SDK open event."""
        return self._connected.is_set()

    def _build_streamer(self) -> Any:
        try:
            import upstox_client
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise RuntimeError(
                "Upstox live streaming requires the optional 'upstox-python-sdk' dependency"
            ) from exc

        configuration = upstox_client.Configuration()
        configuration.access_token = self.access_token
        api_client = self._sdk_client or upstox_client.ApiClient(configuration)
        streamer = upstox_client.MarketDataStreamerV3(api_client, self.instrument_keys, self.mode)
        streamer.on("open", self._on_open)
        streamer.on("message", self._on_message)
        streamer.on("error", self._on_error)
        streamer.on("close", self._on_close)
        return streamer

    def connect(self, blocking: bool = True) -> None:
        """Connect and optionally block until :meth:`stop` is called."""
        if self._streamer is not None:
            raise RuntimeError("stream is already connected or has been initialized")
        self._stopped.clear()
        self._streamer = self._build_streamer()
        try:
            self._streamer.auto_reconnect(True, 3, 20)
        except (AttributeError, TypeError):
            LOGGER.debug("Upstox SDK does not expose auto_reconnect with this signature")
        self._streamer.connect()
        if blocking:
            self._stopped.wait()

    def stop(self) -> None:
        """Disconnect the stream and release the blocking loop."""
        self._stopped.set()
        self._connected.clear()
        if self._streamer is not None:
            try:
                self._streamer.disconnect()
            finally:
                self._streamer = None

    disconnect = stop

    def subscribe(self, instrument_keys: Iterable[str], mode: Optional[str] = None) -> None:
        """Subscribe to additional instruments after connection."""
        if self._streamer is None:
            raise RuntimeError("connect the stream before subscribing")
        keys = list(instrument_keys)
        if not keys:
            return
        self._streamer.subscribe(keys, mode or self.mode)
        self.instrument_keys = sorted(set(self.instrument_keys).union(keys))

    def unsubscribe(self, instrument_keys: Iterable[str]) -> None:
        """Stop updates for instruments after connection."""
        if self._streamer is None:
            raise RuntimeError("connect the stream before unsubscribing")
        keys = list(instrument_keys)
        self._streamer.unsubscribe(keys)
        self.instrument_keys = [key for key in self.instrument_keys if key not in set(keys)]

    def _on_open(self, *_args: Any, **_kwargs: Any) -> None:
        self._connected.set()
        LOGGER.info("Connected to Upstox market-data stream")

    def _on_close(self, *args: Any, **kwargs: Any) -> None:
        self._connected.clear()
        LOGGER.warning("Upstox market-data stream closed: %s %s", args, kwargs)

    def _on_error(self, error: Any = None, *args: Any, **kwargs: Any) -> None:
        exception = error if isinstance(error, Exception) else RuntimeError(str(error or args or kwargs))
        LOGGER.error("Upstox market-data stream error: %s", exception)
        if self.on_error:
            self.on_error(exception)

    def _on_message(self, message: Any) -> None:
        try:
            payload = self._coerce_payload(message)
            if payload.get("type") == "market_info":
                status = self._normalize_status(payload)
                if self.on_status:
                    self.on_status(status)
                return
            for instrument_key, feed in (payload.get("feeds") or {}).items():
                quote = self._normalize_quote(str(instrument_key), feed, payload)
                if self.on_quote and quote is not None:
                    self.on_quote(quote)
        except Exception as exc:  # pragma: no cover - broker payload dependent
            self._on_error(exc)

    @staticmethod
    def _coerce_payload(message: Any) -> Mapping[str, Any]:
        if isinstance(message, Mapping):
            return message
        if isinstance(message, bytes):
            message = message.decode("utf-8")
        if isinstance(message, str):
            return json.loads(message)
        if hasattr(message, "to_dict"):
            return message.to_dict()
        raise TypeError(f"unsupported Upstox message type: {type(message)!r}")

    @staticmethod
    def _timestamp(payload: Mapping[str, Any], feed: Mapping[str, Any]) -> datetime:
        value = first_present(feed, ("ltpc", "ltt"), ("currentTs",), ("timestamp",))
        if value is None:
            value = payload.get("currentTs")
        try:
            millis = int(value)
            return datetime.fromtimestamp(millis / 1000.0, tz=timezone.utc)
        except (TypeError, ValueError, OverflowError):
            return datetime.now(timezone.utc)

    @classmethod
    def _normalize_status(cls, payload: Mapping[str, Any]) -> MarketStatus:
        value = payload.get("currentTs")
        try:
            timestamp = datetime.fromtimestamp(int(value) / 1000.0, tz=timezone.utc)
        except (TypeError, ValueError, OverflowError):
            timestamp = datetime.now(timezone.utc)
        market_info = payload.get("marketInfo") or {}
        return MarketStatus(timestamp=timestamp, segments=market_info.get("segmentStatus", {}), raw=payload)

    @classmethod
    def _normalize_quote(
        cls, instrument_key: str, feed: Mapping[str, Any], payload: Mapping[str, Any]
    ) -> Optional[MarketQuote]:
        if not isinstance(feed, Mapping):
            return None
        ltpc = feed.get("ltpc") or {}
        market_level = feed.get("marketLevel") or {}
        bid_ask = market_level.get("bidAskQuote") or market_level.get("bidAskQuotes") or []
        first_level = bid_ask[0] if isinstance(bid_ask, list) and bid_ask else {}
        greeks = feed.get("optionGreeks") or feed.get("option_greeks") or {}
        ohlc = feed.get("ohlc") or {}
        quote = MarketQuote(
            instrument_key=instrument_key,
            timestamp=cls._timestamp(payload, feed),
            last_price=as_decimal(ltpc.get("ltp")),
            previous_close=as_decimal(ltpc.get("cp")),
            last_quantity=int(ltpc["ltq"]) if ltpc.get("ltq") is not None else None,
            bid=as_decimal(first_present(first_level, ("bidP",), ("bidPrice",), ("bid",))),
            ask=as_decimal(first_present(first_level, ("askP",), ("askPrice",), ("ask",))),
            bid_quantity=int(first_present(first_level, ("bidQ",), ("bidQuantity",)) or 0) or None,
            ask_quantity=int(first_present(first_level, ("askQ",), ("askQuantity",)) or 0) or None,
            open_price=as_decimal(first_present(ohlc, ("open",), ("openPrice",))),
            high_price=as_decimal(first_present(ohlc, ("high",), ("highPrice",))),
            low_price=as_decimal(first_present(ohlc, ("low",), ("lowPrice",))),
            volume=int(feed["volume"]) if feed.get("volume") is not None else None,
            open_interest=int(feed["oi"]) if feed.get("oi") is not None else None,
            implied_volatility=as_decimal(first_present(greeks, ("iv",), ("impliedVolatility",))),
            delta=as_decimal(greeks.get("delta")),
            gamma=as_decimal(greeks.get("gamma")),
            theta=as_decimal(greeks.get("theta")),
            vega=as_decimal(greeks.get("vega")),
            raw=dict(feed),
        )
        if quote.last_price is None and all(value is None for value in (quote.bid, quote.ask, quote.open_interest)):
            return None
        return quote
