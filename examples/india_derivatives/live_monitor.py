# Licensed under the MIT License.
"""Capture live NIFTY futures/options quotes from Upstox.

Run with:

    pip install -e '.[india]'
    UPSTOX_ACCESS_TOKEN=... python examples/india_derivatives/live_monitor.py \
        --expiry current_week --output data/nifty_live.jsonl

This example only consumes market data. It never places orders.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
from dataclasses import asdict
from pathlib import Path
from typing import List

from qlib.contrib.india_derivatives import (
    DerivativeInstrument,
    UpstoxInstrumentCatalog,
    UpstoxMarketDataStream,
    write_instrument_csv,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expiry", default="current_week", help="Upstox expiry keyword or YYYY-MM-DD")
    parser.add_argument("--strikes", type=int, default=20, help="Maximum option contracts to stream")
    parser.add_argument("--output", type=Path, default=Path("data/nifty_live.jsonl"))
    parser.add_argument("--instrument-output", type=Path, default=Path("data/nifty_instruments.csv"))
    parser.add_argument("--mode", choices=["ltpc", "full", "option_greeks", "full_d30"], default="full")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    token = os.environ.get("UPSTOX_ACCESS_TOKEN")
    if not token:
        raise SystemExit("UPSTOX_ACCESS_TOKEN is required")

    catalog = UpstoxInstrumentCatalog(token)
    options = catalog.search_all_pages(query="NIFTY", expiry=args.expiry, instrument_types=["CE", "PE"])
    futures = catalog.search_all_pages(query="NIFTY", expiry="current_month", instrument_types=["FUT"])
    instruments: List[DerivativeInstrument] = (futures + options)[: args.strikes + len(futures)]
    instruments = catalog.filter_tradeable_nifty(instruments)
    if not instruments:
        raise SystemExit("No current NIFTY derivative instruments were returned by Upstox")

    write_instrument_csv(instruments, args.instrument_output)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    output = args.output.open("a", encoding="utf-8")

    def on_quote(quote) -> None:
        record = asdict(quote)
        record["timestamp"] = quote.timestamp.isoformat()
        for key, value in list(record.items()):
            if hasattr(value, "to_eng_string"):
                record[key] = value.to_eng_string()
        output.write(json.dumps(record, default=str) + "\n")
        output.flush()
        print(f"{quote.timestamp.isoformat()} {quote.instrument_key} ltp={quote.last_price} oi={quote.open_interest}", flush=True)

    def stop(*_args) -> None:
        stream.stop()
        output.close()

    stream = UpstoxMarketDataStream(
        token,
        instrument_keys=[instrument.instrument_key for instrument in instruments],
        mode=args.mode,
        on_quote=on_quote,
        on_status=lambda status: print(f"market status: {dict(status.segments)}", flush=True),
        on_error=lambda error: print(f"stream error: {error}", flush=True),
    )
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    print(f"Streaming {len(instruments)} NIFTY instruments; writing to {args.output}", flush=True)
    try:
        stream.connect(blocking=True)
    finally:
        output.close()


if __name__ == "__main__":
    main()
