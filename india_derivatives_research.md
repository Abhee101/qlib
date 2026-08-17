# Indian Derivatives System Research Notes

## Official NSE rules checked on 2026-08-18

Source: https://www.nseindia.com/static/products-services/equity-derivatives-contract-specifications

- Nifty 50 index futures have three consecutive monthly contracts: near-month, mid-month, and far-month.
- Nifty 50 index options have four weekly expiries excluding monthly contracts and three monthly expiries.
- Nifty 50 options also have three quarterly expiries and longer-term half-yearly expiries.
- The current NSE page states that Nifty 50 index contracts expire on Tuesday of the expiry period, with the previous trading day used when Tuesday is a holiday.
- The same page reports index tick-size bands based on the index level: 0.05 for 0–15,000, 0.10 for above 15,000–30,000, and 0.20 above 30,000. These rules must be versioned by effective date rather than hardcoded as permanent assumptions.

Source: https://www.nseindia.com/static/market-data/market-timings

- The NSE equity-derivatives normal market session is listed as 09:15 to 15:40, with trade modification ending at 16:15.
- Trading-calendar and holiday handling must be explicit in the instrument master and backtest engine.

## Broker adapter candidates checked on 2026-08-18

Zerodha Kite Connect: https://kite.trade/docs/connect/v3/orders/

- Supports order placement, modification, cancellation, order/trade retrieval, and multiple order varieties.
- The API distinguishes order registration from confirmed execution; execution status must be reconciled through order history, trades, or asynchronous updates.
- It exposes NSE and derivatives exchange values and supports futures/options products such as NRML and MIS.

Upstox Developer API: https://upstox.com/developer/api-documentation/api-overview/

- Provides order lifecycle APIs, portfolio/funds, live and historical market data, option chains, expired instruments, WebSocket streaming, and order webhooks.
- Provides a sandbox for place, modify, and cancel order testing without touching the live market.
- The documented workflow includes lot-size validation, confirmation, and limit-by-default guardrails in its agent-skill material.

DhanHQ API: https://dhanhq.co/docs/v2/

- Provides order, portfolio, and live-market-data APIs with a Python client.
- The documentation describes explicit access-token authentication and rate limits.

## Initial architectural implications

1. Separate research, paper trading, and live execution behind a common broker/execution interface.
2. Use a versioned instrument master keyed by exchange, segment, symbol, expiry, strike, option type, lot size, tick size, and effective dates.
3. Treat futures rollover, option expiry, holiday adjustments, corporate actions, contract changes, and expired instruments as first-class data problems.
4. Every order should pass pre-trade checks for instrument validity, lot size, price tick, quantity limits, margin, max loss, exposure, duplicate intent, trading session, and kill-switch state.
5. Live orders should remain disabled by default and require an explicit environment, confirmation, and risk-policy gate.
6. Backtests must model brokerage, exchange charges, STT, GST, stamp duty, slippage, latency, and partial fills as configurable assumptions, with an audit trail.

## References

[1]: https://www.nseindia.com/static/products-services/equity-derivatives-contract-specifications
[2]: https://www.nseindia.com/static/market-data/market-timings
[3]: https://kite.trade/docs/connect/v3/orders/
[4]: https://upstox.com/developer/api-documentation/api-overview/
[5]: https://dhanhq.co/docs/v2/

## Upstox live-data findings checked on 2026-08-18

Source: https://upstox.com/developer/api-documentation/v3/get-market-data-feed/

- Upstox Market Stream Feed V3 provides real-time updates over WebSocket using Protobuf.
- The feed supports LTPC, option Greeks, full market data, and (under Plus) full 30-level depth modes.
- Documented normal limits include up to 2 WebSocket connections per user, 5,000 instrument keys for LTPC per connection, 3,000 for option Greeks, and combined limits when multiple modes are used. These limits must be respected when subscribing to NIFTY option chains.
- The feed sends market status, an initial snapshot, and subsequent live updates. The system must handle reconnects, stale data, sequence/state recovery, and market-status transitions.

Source: https://upstox.com/developer/api-documentation/instrument-search/

- Upstox provides instrument search and downloadable instrument data. Search can filter by exchange, segment, instrument type, expiry, and ATM offset.
- Futures and options responses expose instrument key, expiry, trading symbol, tick size, lot size, freeze quantity, underlying key, and strike/option-type fields.
- The instrument master should be refreshed and persisted daily, while historical contract metadata must remain immutable for reproducible backtests.

Source: https://upstox.com/trading-api/

- Upstox advertises free access to trading and market-data APIs, including real-time market data and WebSocket tick-by-tick data. Actual access remains subject to account, authentication, platform terms, and documented API limits.

Source: https://upstox.com/developer/api-documentation/rate-limiting

- The documentation lists regular-algo order limits of 10 requests per second, 500 per minute, and 2,000 per 30 minutes, with separate standard API limits of the same order for retail use. The system must implement a rate limiter and exponential backoff rather than assume unlimited access.
- Upstox's documentation references the May 5, 2025 NSE circular concerning retail algo-trading rate limits. Regulatory and broker rules must be rechecked before enabling live order placement.

## Free-data conclusion

The most practical free live-data path for this project is the authenticated Upstox WebSocket feed, not scraping NSE web pages. NSE public pages are useful for reference and validation but are not a robust production feed. The initial system should use Upstox Market Stream Feed V3 for live NIFTY futures/options monitoring and Upstox instrument search/files for contract discovery, while keeping a provider interface so another licensed data source can be added later if historical depth or reliability requirements exceed the free feed.

## Additional references

[6]: https://upstox.com/developer/api-documentation/v3/get-market-data-feed/
[7]: https://upstox.com/developer/api-documentation/instrument-search/
[8]: https://upstox.com/trading-api/
[9]: https://upstox.com/developer/api-documentation/rate-limiting

## Official Upstox Python SDK findings checked on 2026-08-18

Sources: https://upstox.com/developer/api-documentation/installing-sdk/ and https://github.com/upstox/upstox-python

- Official installation uses `pip install --upgrade upstox-python-sdk` and imports `upstox_client`.
- The official SDK exposes `MarketDataStreamerV3` for real-time market updates and `PortfolioDataStreamer` for order/portfolio updates.
- The SDK documents `ltpc`, `full`, `option_greeks`, and `full_d30` subscription modes, plus subscribe/unsubscribe/change-mode and automatic reconnect controls.
- The official SDK repository recommends the Upstox sandbox for testing. The sandbox supports order testing without touching the live market.
- The official order examples use `OrderApiV3` and expose an explicit sandbox configuration, which supports a staged execution architecture.

## Implementation decision

Use the official Upstox Python SDK as the first live-data and execution adapter. Build a provider-neutral interface around it so the rest of Qlib never depends directly on broker SDK classes. Start with live market data plus paper trading; keep broker order methods present but blocked unless the runtime environment, explicit configuration, risk policy, and user confirmation all permit them.

## Upstox order API findings checked on 2026-08-18

Sources: https://upstox.com/developer/api-documentation/v3/place-order/, https://upstox.com/developer/api-documentation/v3/modify-order/, https://upstox.com/developer/api-documentation/v3/cancel-order/

- Place Order V3 uses `https://api-hft.upstox.com/v3/order/place` and requires quantity, product, validity, price, instrument_token, order_type, transaction_type, disclosed_quantity, and trigger_price, with optional tag, is_amo, slice, and market_protection.
- The documented product values are `I`, `D`, and `MTF`; order types include MARKET, LIMIT, SL, and SL-M; validities include DAY and IOC.
- For non-commodity futures and options, quantity is in units and must be in multiples of the contract lot size. The instrument token must come from the current instrument master.
- Upstox says order placement returns an order identifier but execution still requires order-state reconciliation. A successful API response is not proof of a fill.
- Auto-slicing can split quantities based on the instrument freeze quantity. The system should validate lot size and freeze quantity before allowing an order intent through.
- Upstox documents market-protection values for market orders and notes that market orders can be blocked by exchange restrictions. The first live adapter should default to limit orders and never silently convert a rejected market order.
- Modify and cancel endpoints are sandbox-enabled in the documentation and require explicit order IDs. These operations must be separately audited and risk-checked.
- Upstox documents account restrictions such as static-IP requirements and API-access restrictions for some accounts; the deployment checklist must verify the user's account and app permissions before live activation.

## Upstox reconciliation endpoints checked on 2026-08-18

Sources: https://upstox.com/developer/api-documentation/get-order-details/ and https://upstox.com/developer/api-documentation/example-code/orders/get-order-history/

- Latest order status is available from `GET https://api.upstox.com/v2/order/details?order_id=...`.
- The response includes status, instrument token, quantity, order type, transaction type, average price, filled quantity, pending quantity, status messages, and timestamps.
- Order transition history is available from `GET https://api.upstox.com/v2/order/history?order_id=...`.
- Reconciliation must use these endpoints or the official portfolio stream; an accepted place-order response alone is not a confirmed fill.
- Order details are retained for one trading day according to the documentation, so the application should persist its own audit records and reconcile throughout the session.
