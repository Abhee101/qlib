# NIFTY 50 Futures and Options with Upstox

This Qlib contribution provides a foundation for a full Indian derivatives system focused on NIFTY 50 futures and options. It separates contract discovery, live market data, strategy signals, risk validation, paper execution, and broker execution so the same strategy can be evaluated offline, monitored against the live market, and eventually routed through Upstox without rewriting the research layer.

> **Important:** The implementation defaults to paper execution. Live order placement is deliberately blocked unless it is enabled through an explicit environment flag and confirmation phrase. This code is an engineering foundation, not investment advice or a profitability claim.

## Current architecture

| Layer | Component | Responsibility |
|---|---|---|
| Contract metadata | `UpstoxInstrumentCatalog` | Searches and normalizes current NIFTY futures/options, including expiry, lot size, tick size, freeze quantity, strike, and instrument key. |
| Market data | `UpstoxMarketDataStream` | Consumes Upstox Market Stream Feed V3 and emits normalized quotes and market-status events. |
| Strategy boundary | `StrategySignal` and `OrderRequest` | Keeps strategy output independent of Upstox-specific SDK objects. |
| Risk | `RiskEngine` | Checks lot alignment, tick alignment, quantity, notional, quote age, open orders, position limits, and market-order policy. |
| Paper execution | `PaperBroker` | Fills orders against the latest live quote in memory and tracks positions and order updates. |
| Live execution | `UpstoxBroker` | Maps an approved order intent to the documented Upstox V3 order schema. Disabled by default. |
| Audit and capture | JSONL/CSV examples | Persists normalized live quotes and instrument snapshots for inspection and later research ingestion. |

Upstox documents free access to its trading and market-data APIs and provides a WebSocket feed for live updates. The feed uses Protobuf internally, while the official Python SDK exposes `MarketDataStreamerV3` and decodes the stream for Python consumers [1] [2]. The live feed is authenticated and subject to account permissions, connection limits, subscription limits, rate limits, and broker or exchange policy; it should not be treated as an anonymous public data source.

## Installation

From the root of the fork, install the optional India-market dependencies:

```bash
pip install -e '.[india]'
```

Set only the access token required for market-data access:

```bash
export UPSTOX_ACCESS_TOKEN='your_access_token'
```

The token should be supplied through a secret manager or protected environment in any persistent deployment. It should never be committed to the repository, written into notebooks, or printed in logs.

## Capture live NIFTY data

The included monitor discovers current NIFTY options and futures through Upstox and records normalized events without placing orders:

```bash
python examples/india_derivatives/live_monitor.py \
  --expiry current_week \
  --mode full \
  --output data/nifty_live.jsonl \
  --instrument-output data/nifty_instruments.csv
```

The stream begins with market-status information, receives an initial snapshot, and then receives live updates. The capture process should be supervised in production, restarted on disconnect, and checked for stale quotes before a strategy is allowed to emit an order intent [1].

## Paper trading workflow

A strategy should first emit an `OrderRequest`, not call Upstox directly. The paper broker can receive the latest `MarketQuote`, apply the same risk engine used by the future live adapter, fill eligible orders, and update normalized positions. This makes the strategy testable without exposing credentials or sending an order to the exchange.

```python
from decimal import Decimal

from qlib.contrib.india_derivatives import (
    OrderRequest,
    OrderType,
    PaperBroker,
    RiskEngine,
    RiskLimits,
    Side,
)

risk = RiskEngine(
    RiskLimits(
        max_order_quantity=750,
        max_open_orders=5,
        max_net_lots=10,
        max_daily_loss=Decimal('10000'),
        max_notional=Decimal('1000000'),
        max_quote_age_seconds=3,
        allow_market_orders=False,
    )
)

# Build an instrument map from UpstoxInstrumentCatalog and pass it to PaperBroker.
# Feed every live MarketQuote into broker.update_quote(quote).
# Submit only validated, lot-aligned OrderRequest objects to broker.place_order().
```

The default policy rejects market orders, requires positive configured limits, and refuses stale quotes. The exact limits should be chosen and reviewed for the account, contract, strategy, and operational environment rather than copied blindly.

## Live execution boundary

The `UpstoxBroker` maps an `OrderRequest` to Upstox Place Order V3. Upstox requires the current instrument token, quantity in valid contract units, product, validity, price fields, transaction type, and order type; auto-slicing is available when a quantity exceeds the exchange freeze quantity [3]. A successful placement response gives an order identifier, but it is not proof that the exchange filled the order. The adapter therefore also exposes `get_order_details`, `get_order_history`, and `reconcile_order` against Upstox’s documented v2 endpoints [4]. A production worker must poll or subscribe to updates, persist every transition, reconcile startup state, and treat broker-reported fills—not placement acknowledgements—as authoritative.

Live mode stays blocked unless both gates are satisfied:

```bash
export QLIB_UPSTOX_LIVE_ENABLED=true
export QLIB_UPSTOX_LIVE_CONFIRMATION='I_UNDERSTAND_LIVE_RISK'
```

These flags are intentionally inconvenient. Before enabling them, the system still needs persistent audit logs, order-state reconciliation, a kill switch, a daily loss limit, maximum position and notional limits, stale-data detection, idempotent order tags, startup position reconciliation, shutdown behavior, alerting, and a tested broker sandbox workflow. The first live deployment should use the smallest permitted size and should be monitored manually.

## Persistent market-data monitor

The repository includes `deploy/india-market-monitor.service` and `deploy/india-market-monitor.env.example` as a starting point for a persistent Linux service. The template runs the data-only monitor, restarts after process failures, keeps the access token in an external environment file, and writes only to a designated data directory. It does not enable order placement. For a production deployment, use a machine that remains online through the NSE derivatives session, protect the environment file, rotate tokens according to broker policy, and add monitoring for disconnects, stale timestamps, disk usage, and process health.

## Development status

The current implementation includes the provider-neutral models, Upstox instrument catalog, live stream normalizer, live-market orchestration engine, risk engine, paper broker, disabled-by-default Upstox order adapter with documented reconciliation methods, a live quote-capture example, and offline tests. It does not yet include a production strategy, persistent database, web dashboard, automated deployment, or a continuously running portfolio/order reconciliation worker. Those are the next implementation layers.

| Validation | Result |
|---|---|
| New module compilation | Passed |
| Offline unit tests | 6 passed |
| Live Upstox connection | Not run because no access token was supplied |
| Live order placement | Not run and disabled by default |

## References

[1]: https://upstox.com/developer/api-documentation/v3/get-market-data-feed/ "Upstox Market Data Feed V3"
[2]: https://github.com/upstox/upstox-python "Official Upstox Python SDK"
[3]: https://upstox.com/developer/api-documentation/v3/place-order/ "Upstox Place Order V3"
[4]: https://upstox.com/developer/api-documentation/get-order-details/ "Upstox Get Order Details"
[5]: https://upstox.com/developer/api-documentation/example-code/orders/get-order-history/ "Upstox Get Order History"
[6]: https://upstox.com/developer/api-documentation/rate-limiting "Upstox API Rate Limits"
[7]: https://www.nseindia.com/static/products-services/equity-derivatives-contract-specifications "NSE Equity Derivatives Contract Specifications"
