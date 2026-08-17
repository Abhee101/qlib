# Licensed under the MIT License.
"""Indian index-derivatives adapters for Qlib.

The initial implementation targets NIFTY futures and options through Upstox
for live market data, paper execution, and a safety-gated live-order path.
"""

from .broker import BrokerError, LiveTradingDisabled, PaperBroker, UpstoxBroker
from .engine import LiveMarketEngine
from .instruments import UpstoxAPIError, UpstoxInstrumentCatalog, write_instrument_csv
from .models import (
    DerivativeInstrument,
    InstrumentType,
    MarketQuote,
    MarketStatus,
    OrderRequest,
    OrderStatus,
    OrderType,
    OrderUpdate,
    Position,
    RiskLimits,
    RiskViolation,
    Side,
    StrategySignal,
)
from .risk import RiskEngine
from .stream import UpstoxMarketDataStream

__all__ = [
    "BrokerError",
    "DerivativeInstrument",
    "InstrumentType",
    "LiveMarketEngine",
    "LiveTradingDisabled",
    "MarketQuote",
    "MarketStatus",
    "OrderRequest",
    "OrderStatus",
    "OrderType",
    "OrderUpdate",
    "PaperBroker",
    "Position",
    "RiskEngine",
    "RiskLimits",
    "RiskViolation",
    "Side",
    "StrategySignal",
    "UpstoxAPIError",
    "UpstoxBroker",
    "UpstoxInstrumentCatalog",
    "UpstoxMarketDataStream",
    "write_instrument_csv",
]
