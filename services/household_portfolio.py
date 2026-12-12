"""Household-wide combined portfolio valuation (live quotes & settled NAV).

Provides two account-independent valuation entrypoints for household net-worth
tracking and daily snapshots:

- ``live_portfolio(google_sub)``: values combined holdings across all accounts
  in KRW using the same quote basis as ``/api/portfolio`` (KRW/FX cash,
  domestic/foreign equities, gold/crypto, signed domestic futures, and
  foreign-futures KRW base/PnL rows). Uses user-scoped realtime ticks and the
  shared cached quote service without invoking heavy research or order APIs.
- ``settled_portfolio(google_sub, day)``: reads saved NAV snapshots on or
  before KST ``day`` (never looking ahead, naturally carrying prior trading
  days across weekends/holidays), checks NAV/unit/constituent consistency, and
  flags fallback-priced or overdue regular-close settlements.
"""

from __future__ import annotations

import asyncio
import logging
import math
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable

from core.errors import ExternalServiceError
from domain.broker_assets import is_futures_value
from domain.market_calendar import MarketCalendarUnknown, closing_at
from domain.timeutil import KST, now_kst
from repositories import db as db_repo
from repositories import portfolio as portfolio_repo
from repositories import snapshots as snapshots_repo
from services import stock_quotes
from services.brokers.realtime import quote as namuh_quote
from services.portfolio import quote_service
from services.portfolio.quotes import should_accept_quote_snapshot
from services.realtime.hub import get_hub

logger = logging.getLogger(__name__)

QUOTE_BUDGET_SECONDS = 25.0
SETTLEMENT_GRACE_MINUTES = 10

_UNIT_KRW_CODES = frozenset({"CASH_KRW", "CMA_RP_KRW"})
_NAV_TOLERANCE_KRW = 10.0
_NAV_TOLERANCE_RATIO = 1e-8
_ZERO_UNITS_EPS = 1e-8
_ZERO_VALUE_EPS = 1.0


def _safe_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        return number if math.isfinite(number) else None
    text = str(value).replace(",", "").strip()
    if not text:
        return None
    try:
        number = float(text)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _safe_decimal(value: Any) -> Decimal | None:
    number = _safe_float(value)
    if number is None:
        return None
    try:
        return Decimal(str(number))
    except InvalidOperation:
        return None


def _valid_price(quote: dict[str, Any] | None) -> float | None:
    if not isinstance(quote, dict):
        return None
    price = _safe_float(quote.get("price"))
    if price is None or price <= 0:
        return None
    return price


def _is_unit_krw_asset(code: str) -> bool:
    return code in _UNIT_KRW_CODES or is_futures_value(code)


def _is_non_quotable(code: str) -> bool:
    return code.startswith(quote_service.NON_QUOTABLE_PREFIXES)


def _unique_codes(codes: Iterable[str]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for raw in codes:
        code = str(raw or "").strip()
        if code and code not in seen:
            seen.add(code)
            result.append(code)
    return result


def _active_holdings(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    active: list[dict[str, Any]] = []
    for item in items:
        code = str(item.get("stock_code") or "").strip()
        if not code or _is_non_quotable(code):
            continue
        qty = _safe_float(item.get("quantity"))
        if qty == 0.0:
            continue
        active.append(item)
    return active


def _realtime_quote(google_sub: str, code: str) -> dict[str, Any] | None:
    """Read user-scoped realtime quote without writing private ticks to shared cache."""
    current = get_hub().quote(google_sub, code)
    nh_tick = namuh_quote(google_sub, code)
    if nh_tick and should_accept_quote_snapshot(current, nh_tick):
        current = nh_tick
    return dict(current) if isinstance(current, dict) else None


def _stale_cached_quote(code: str) -> dict[str, Any]:
    quote = stock_quotes.stock_to_quote(stock_quotes.get_stock_cached(code, allow_stale=True))
    if quote:
        quote["_stale"] = True
    return quote or {}


async def _resolve_live_quotes(google_sub: str, codes: list[str]) -> dict[str, dict[str, Any]]:
    quotes: dict[str, dict[str, Any]] = {}
    uncached: list[str] = []

    for code in _unique_codes(codes):
        if _is_unit_krw_asset(code):
            quotes[code] = {"price": 1.0, "source": "unit_krw"}
            continue

        rt_quote = _realtime_quote(google_sub, code)
        cached_quote = quote_service.cached_quote_for_code(code)

        fresh_cached = cached_quote if (_valid_price(cached_quote) is not None and not cached_quote.get("_stale")) else None
        fresh_rt = rt_quote if (_valid_price(rt_quote) is not None and not rt_quote.get("_stale")) else None

        if fresh_cached and fresh_rt:
            quotes[code] = fresh_rt if should_accept_quote_snapshot(fresh_cached, fresh_rt) else fresh_cached
        elif fresh_rt:
            quotes[code] = fresh_rt
        elif fresh_cached:
            quotes[code] = fresh_cached
        else:
            uncached.append(code)

    if uncached:
        try:
            fetched = await asyncio.wait_for(
                quote_service.complete_quotes(uncached),
                timeout=QUOTE_BUDGET_SECONDS,
            )
        except (TimeoutError, ExternalServiceError, OSError) as exc:
            logger.warning("household live_portfolio quotes fallback after error: %s", exc)
            fetched = {code: _stale_cached_quote(code) for code in uncached}

        for code in uncached:
            quotes[code] = fetched.get(code) or {}

    return quotes


async def live_portfolio(google_sub: str) -> dict[str, Any]:
    """Value combined holdings across all accounts in KRW using live/cached quotes."""
    as_of = now_kst().isoformat()
    items = await portfolio_repo.get_portfolio(google_sub)
    active = _active_holdings(items)
    if not active:
        return {
            "value": 0,
            "subtotal": 0,
            "as_of": as_of,
            "status": "ok",
            "missing": [],
            "stale": [],
            "count": 0,
        }

    codes = [str(item["stock_code"]).strip() for item in active]
    quotes = await _resolve_live_quotes(google_sub, codes)

    subtotal_dec = Decimal("0")
    missing: list[str] = []
    stale: list[str] = []

    for item in active:
        code = str(item["stock_code"]).strip()
        qty = _safe_decimal(item.get("quantity"))
        quote = quotes.get(code) or {}
        price = _valid_price(quote)
        if qty is None or price is None:
            missing.append(code)
            continue
        price_dec = _safe_decimal(price)
        if price_dec is None:
            missing.append(code)
            continue
        subtotal_dec += qty * price_dec
        if quote.get("_stale") is True:
            stale.append(code)

    missing = _unique_codes(missing)
    stale = _unique_codes(stale)
    subtotal = int(round(subtotal_dec))
    value = None if missing else subtotal
    if missing:
        status = "partial"
    elif stale:
        status = "stale"
    else:
        status = "ok"

    return {
        "value": value,
        "subtotal": subtotal,
        "as_of": as_of,
        "status": status,
        "missing": missing,
        "stale": stale,
        "count": len(active),
    }


def _parse_kst_day(day: str) -> date:
    if not isinstance(day, str):
        raise ValueError("day must be YYYY-MM-DD")
    parsed = date.fromisoformat(day)
    if parsed.isoformat() != day:
        raise ValueError(f"day must be strict YYYY-MM-DD: {day!r}")
    return parsed


def _expected_settlement_day(target_day: date, now: datetime) -> date:
    """Latest KRX trading day whose regular settlement should exist by ``target_day``."""
    now_local = now.astimezone(KST) if now.tzinfo else now.replace(tzinfo=KST)
    effective_day = min(target_day, now_local.date())
    cursor = effective_day
    while True:
        close_at = closing_at(cursor.isoformat())
        if close_at is not None:
            if cursor < now_local.date():
                return cursor
            if now_local >= close_at + timedelta(minutes=SETTLEMENT_GRACE_MINUTES):
                return cursor
        cursor -= timedelta(days=1)


def _snapshot_as_of(snapshot: dict[str, Any]) -> str | None:
    cutoff = snapshot.get("cashflow_cutoff_at")
    if cutoff:
        try:
            dt = datetime.fromisoformat(str(cutoff).replace("Z", "+00:00"))
            dt = dt.replace(tzinfo=KST) if dt.tzinfo is None else dt.astimezone(KST)
            return dt.isoformat()
        except (TypeError, ValueError):
            pass

    if snapshot.get("price_basis") == "regular_close_v1":
        try:
            close_at = closing_at(snapshot["date"])
        except MarketCalendarUnknown:
            return None
        if close_at is not None:
            return close_at.isoformat()
    return None


def _check_nav_consistency(
    snapshot: dict[str, Any],
    stock_rows: list[dict[str, Any]],
) -> tuple[float | None, str | None]:
    """Validate total_value against per-unit NAV * total_units and stock rows.

    Always uses ``total_value`` as the KRW portfolio total and never falls back
    to per-unit ``nav`` or ``return_nav``.
    """
    total_value = _safe_float(snapshot.get("total_value"))
    if total_value is None:
        return None, "missing_total_value"

    raw_nav_source = snapshot.get("raw_nav") if snapshot.get("linked") else snapshot.get("nav")
    raw_nav = _safe_float(raw_nav_source)
    total_units = _safe_float(snapshot.get("total_units"))
    if raw_nav is None or total_units is None:
        return None, "missing_nav_or_units"
    if total_units < 0:
        return None, "negative_total_units"

    if abs(total_units) <= _ZERO_UNITS_EPS:
        if abs(total_value) > _ZERO_VALUE_EPS:
            return None, "zero_units_nonzero_value"
    else:
        implied_value = raw_nav * total_units
        if not math.isfinite(implied_value):
            return None, "non_finite_nav_product"
        tolerance = max(_NAV_TOLERANCE_KRW, abs(total_value) * _NAV_TOLERANCE_RATIO)
        if abs(implied_value - total_value) > tolerance:
            return None, f"nav_units_mismatch:{implied_value:.2f}!={total_value:.2f}"

    if stock_rows:
        stock_sum = 0.0
        for row in stock_rows:
            market_value = _safe_float(row.get("market_value"))
            if market_value is None:
                return None, "invalid_stock_market_value"
            stock_sum += market_value
        stock_tolerance = max(_NAV_TOLERANCE_KRW, abs(total_value) * _NAV_TOLERANCE_RATIO)
        if abs(stock_sum - total_value) > stock_tolerance:
            return None, f"stock_sum_mismatch:{stock_sum:.2f}!={total_value:.2f}"

    return total_value, None


async def settled_portfolio(google_sub: str, day: str) -> dict[str, Any]:
    """Return saved NAV snapshot KRW total on or before KST ``day``."""
    target_day = _parse_kst_day(day)
    now = now_kst()

    # Keep all SQLite reads sequential inside one read_snapshot so we either
    # share an enclosing write transaction (e.g. household_history.capture_today)
    # or observe one consistent commit state.
    async with db_repo.read_snapshot():
        snapshot = await snapshots_repo.get_snapshot_on_or_before(google_sub, target_day.isoformat())
        items = await portfolio_repo.get_portfolio(google_sub)
        active = _active_holdings(items)
        stock_rows: list[dict[str, Any]] = []
        if snapshot is not None:
            snap_date = str(snapshot["date"])
            raw_rows = await snapshots_repo.get_stock_snapshot_rows_on_or_before(google_sub, snap_date)
            stock_rows = [row for row in raw_rows if row.get("date") == snap_date]

    if snapshot is None:
        if not active:
            return {
                "value": 0,
                "subtotal": 0,
                "date": None,
                "as_of": now.isoformat(),
                "status": "ok",
                "missing": [],
                "stale": [],
                "count": 0,
            }
        missing_codes = _unique_codes(item["stock_code"] for item in active)
        return {
            "value": None,
            "subtotal": 0,
            "date": None,
            "as_of": now.isoformat(),
            "status": "partial",
            "missing": missing_codes,
            "stale": [],
            "count": len(active),
        }

    snap_date = str(snapshot["date"])
    as_of = _snapshot_as_of(snapshot)
    snapshot_codes = _unique_codes(row["stock_code"] for row in stock_rows)
    active_codes = _unique_codes(item["stock_code"] for item in active)

    total_value, inconsistency = _check_nav_consistency(snapshot, stock_rows)
    if inconsistency is not None or total_value is None:
        logger.warning(
            "household settled_portfolio inconsistent NAV snapshot: user=%s date=%s reason=%s",
            google_sub[:8],
            snap_date,
            inconsistency,
        )
        return {
            "value": None,
            "subtotal": 0,
            "date": snap_date,
            "as_of": as_of,
            "status": "partial",
            "missing": snapshot_codes or active_codes,
            "stale": [],
            "count": len(stock_rows) if stock_rows else len(active),
        }

    total_units = _safe_float(snapshot.get("total_units")) or 0.0
    settled_zero_empty = abs(total_value) <= _ZERO_VALUE_EPS and abs(total_units) <= _ZERO_UNITS_EPS and not active
    try:
        expected_day = _expected_settlement_day(target_day, now)
        overdue = snap_date < expected_day.isoformat()
    except MarketCalendarUnknown:
        # Preserve the saved value and date, without assuming an unverified close.
        overdue = True
    overdue = overdue and not settled_zero_empty
    fallback_codes = _unique_codes(row["stock_code"] for row in stock_rows if row.get("priced_from_fallback"))

    if overdue:
        stale_codes = snapshot_codes or active_codes
    else:
        stale_codes = fallback_codes

    status = "stale" if (overdue or fallback_codes) else "ok"
    value = int(round(total_value))
    if stock_rows:
        count = len(stock_rows)
    elif settled_zero_empty:
        count = 0
    else:
        count = len(active)

    return {
        "value": value,
        "subtotal": value,
        "date": snap_date,
        "as_of": as_of,
        "status": status,
        "missing": [],
        "stale": stale_codes,
        "count": count,
    }
