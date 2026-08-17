# Licensed under the MIT License.
"""Upstox instrument discovery and NIFTY derivatives normalization."""

from __future__ import annotations

import csv
import gzip
import json
import os
import tempfile
from dataclasses import asdict
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .models import DerivativeInstrument, InstrumentType, as_decimal


UPSTOX_API_BASE = "https://api.upstox.com/v2"


class UpstoxAPIError(RuntimeError):
    """Raised for non-successful Upstox REST responses."""


class UpstoxInstrumentCatalog:
    """Discover and persist Upstox derivative contract metadata.

    The catalog is deliberately independent from Qlib's binary data store. It
    can be used by a live process, a data-ingestion job, or a backtest builder.
    Snapshots are stored as JSON Lines so the exact contract metadata used by a
    run can be retained for later reconciliation.
    """

    def __init__(self, access_token: str, api_base: str = UPSTOX_API_BASE, timeout: float = 15.0):
        if not access_token:
            raise ValueError("an Upstox access token is required")
        self.access_token = access_token
        self.api_base = api_base.rstrip("/")
        self.timeout = timeout

    @classmethod
    def from_env(cls, api_base: str = UPSTOX_API_BASE) -> "UpstoxInstrumentCatalog":
        """Create a catalog from ``UPSTOX_ACCESS_TOKEN``."""
        return cls(os.environ.get("UPSTOX_ACCESS_TOKEN", ""), api_base=api_base)

    def _request_json(self, path: str, params: Optional[Mapping[str, Any]] = None) -> Mapping[str, Any]:
        url = f"{self.api_base}/{path.lstrip('/')}"
        if params:
            url = f"{url}?{urlencode({k: v for k, v in params.items() if v is not None})}"
        request = Request(
            url,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.access_token}",
            },
            method="GET",
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except Exception as exc:  # pragma: no cover - network-specific
            raise UpstoxAPIError(f"failed to request {path}: {exc}") from exc
        if payload.get("status") != "success":
            raise UpstoxAPIError(f"Upstox returned an unsuccessful response for {path}: {payload}")
        return payload

    def search(
        self,
        query: str = "NIFTY",
        expiry: Optional[str] = None,
        instrument_types: Optional[Sequence[str]] = None,
        page_number: int = 1,
        records: int = 30,
    ) -> List[DerivativeInstrument]:
        """Search NSE futures/options and return normalized contract models."""
        params: Dict[str, Any] = {
            "query": query,
            "exchanges": "NSE",
            "segments": "FO",
            "expiry": expiry,
            "instrument_types": ",".join(instrument_types) if instrument_types else None,
            "page_number": page_number,
            "records": min(records, 30),
        }
        payload = self._request_json("instruments/search", params)
        return [self._normalize(item) for item in payload.get("data", [])]

    def search_all_pages(
        self,
        query: str = "NIFTY",
        expiry: Optional[str] = None,
        instrument_types: Optional[Sequence[str]] = None,
    ) -> List[DerivativeInstrument]:
        """Search all pages without assuming a fixed contract count."""
        instruments: List[DerivativeInstrument] = []
        page = 1
        while True:
            page_items = self.search(query, expiry, instrument_types, page_number=page, records=30)
            instruments.extend(page_items)
            if len(page_items) < 30:
                break
            page += 1
        return instruments

    @staticmethod
    def _normalize(item: Mapping[str, Any]) -> DerivativeInstrument:
        instrument_type = str(item.get("instrument_type", "")).upper()
        try:
            normalized_type = InstrumentType(instrument_type)
        except ValueError as exc:
            raise UpstoxAPIError(f"unsupported derivative instrument type: {instrument_type}") from exc

        expiry = item.get("expiry")
        expiry_dt = datetime.fromisoformat(expiry).replace(tzinfo=None) if expiry else None
        return DerivativeInstrument(
            instrument_key=str(item["instrument_key"]),
            trading_symbol=str(item.get("trading_symbol", "")),
            name=str(item.get("name", "")),
            exchange=str(item.get("exchange", "NSE")),
            segment=str(item.get("segment", "NSE_FO")),
            instrument_type=normalized_type,
            expiry=expiry_dt,
            lot_size=int(item.get("lot_size", 0)),
            tick_size=as_decimal(item.get("tick_size")) or Decimal("0"),
            freeze_quantity=int(item["freeze_quantity"]) if item.get("freeze_quantity") is not None else None,
            underlying_key=item.get("underlying_key"),
            underlying_symbol=item.get("underlying_symbol"),
            strike_price=as_decimal(item.get("strike_price")),
            weekly=item.get("weekly"),
            raw=dict(item),
        )

    @staticmethod
    def write_snapshot(instruments: Iterable[DerivativeInstrument], path: os.PathLike[str] | str) -> Path:
        """Atomically write normalized instruments as JSON Lines."""
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=target.parent, delete=False) as handle:
            temp_path = Path(handle.name)
            for instrument in instruments:
                row = asdict(instrument)
                row["instrument_type"] = instrument.instrument_type.value
                row["expiry"] = instrument.expiry.isoformat() if instrument.expiry else None
                row["tick_size"] = str(instrument.tick_size)
                row["strike_price"] = str(instrument.strike_price) if instrument.strike_price is not None else None
                handle.write(json.dumps(row, sort_keys=True, default=str) + "\n")
        temp_path.replace(target)
        return target

    @staticmethod
    def read_snapshot(path: os.PathLike[str] | str) -> List[DerivativeInstrument]:
        """Read a normalized JSONL snapshot produced by :meth:`write_snapshot`."""
        instruments: List[DerivativeInstrument] = []
        with Path(path).open("r", encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    instruments.append(UpstoxInstrumentCatalog._normalize(json.loads(line)))
        return instruments

    @staticmethod
    def filter_tradeable_nifty(
        instruments: Iterable[DerivativeInstrument],
        as_of: Optional[date] = None,
        include_expired: bool = False,
    ) -> List[DerivativeInstrument]:
        """Filter contracts to NIFTY index derivatives that are valid as of a date."""
        as_of = as_of or date.today()
        result = []
        for instrument in instruments:
            symbol = (instrument.underlying_symbol or instrument.name or "").upper()
            if "NIFTY" not in symbol or instrument.segment != "NSE_FO":
                continue
            if not include_expired and instrument.expiry and instrument.expiry.date() < as_of:
                continue
            result.append(instrument)
        return sorted(
            result,
            key=lambda item: (
                item.expiry or datetime.max,
                item.instrument_type.value,
                item.strike_price or Decimal("0"),
            ),
        )


def write_instrument_csv(instruments: Iterable[DerivativeInstrument], path: os.PathLike[str] | str) -> Path:
    """Write a human-readable contract snapshot for inspection and audit."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "instrument_key",
        "trading_symbol",
        "underlying_symbol",
        "instrument_type",
        "expiry",
        "strike_price",
        "lot_size",
        "tick_size",
        "freeze_quantity",
    ]
    with target.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for instrument in instruments:
            writer.writerow(
                {
                    "instrument_key": instrument.instrument_key,
                    "trading_symbol": instrument.trading_symbol,
                    "underlying_symbol": instrument.underlying_symbol or "",
                    "instrument_type": instrument.instrument_type.value,
                    "expiry": instrument.expiry.date().isoformat() if instrument.expiry else "",
                    "strike_price": instrument.strike_price or "",
                    "lot_size": instrument.lot_size,
                    "tick_size": instrument.tick_size,
                    "freeze_quantity": instrument.freeze_quantity or "",
                }
            )
    return target
