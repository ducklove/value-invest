"""Name/ticker resolution for portfolio codes.

Resolves what the UI should display for a raw user-entered code: cash and
special assets map to fixed labels, static foreign tickers short-circuit
discovery, Korean codes use the corp table (with Naver fallback inside
``foreign.resolve_name``), domestic search aliases (e.g. "KCC" → 002380) are
preferred over foreign lookups, and everything else goes through the
Reuters/Naver world-stock pipeline.

Moved from routes/portfolio.py (resolve_name handler); the route keeps a thin
HTTP delegator. ``foreign`` is called through the module object so tests can
patch ``services.portfolio.foreign.<fn>``.
"""

from __future__ import annotations

import logging

import httpx

from repositories import corp_codes
from services.brokers import namuh_listing
from services.portfolio import foreign
from services.portfolio.identifiers import (
    CASH_NAMES,
    SPECIAL_ASSETS,
    is_cash_asset,
    is_korean_stock,
    normalize_portfolio_code,
    static_foreign_ticker,
)

logger = logging.getLogger(__name__)


async def search_domestic(query: str) -> list[dict]:
    """Find tradeable domestic codes, including share classes absent from DART."""
    query = normalize_portfolio_code(query)
    if not query:
        return []
    try:
        stock_names = await namuh_listing.nh_stock_names()
    except (httpx.HTTPError, ValueError) as exc:
        logger.debug("NH stock master unavailable for portfolio search: %s", exc)
        stock_names = {}

    exact_name = stock_names.get(query)
    if exact_name:
        return [{"stock_code": query, "corp_name": exact_name}]

    matches = []
    for code, name in stock_names.items():
        normalized_name = name.upper()
        if name and (query in normalized_name or query in code):
            priority = 0 if normalized_name == query else 1 if normalized_name.startswith(query) else 2
            matches.append((priority, len(name), name, code))
    results = {code: {"stock_code": code, "corp_name": name} for _, _, name, code in sorted(matches)[:20]}
    for item in await corp_codes.search_corp(query):
        results.setdefault(item["stock_code"], item)
    if is_korean_stock(query) and query not in results:
        resolved = await resolve_portfolio_name(query)
        if resolved["stock_name"]:
            results[query] = {"stock_code": query, "corp_name": resolved["stock_name"]}
    return list(results.values())[:20]


async def resolve_portfolio_name(code: str) -> dict:
    """Resolve ``code`` to its canonical stock_code / display name payload."""
    code = normalize_portfolio_code(code)
    if is_cash_asset(code):
        return {"stock_code": code, "stock_name": CASH_NAMES.get(code, code)}
    if code in SPECIAL_ASSETS:
        return {"stock_code": code, "stock_name": foreign._SPECIAL_ASSET_NAMES.get(code, code)}
    static = static_foreign_ticker(code)
    if static:
        return {
            "stock_code": static["ticker"],
            "stock_name": static["name"],
            "reuters_code": static["ticker"],
        }
    if is_korean_stock(code):
        name = await foreign.resolve_name(code)
        return {"stock_code": code, "stock_name": name}
    domestic_match = await foreign.resolve_domestic_code_alias(code)
    if domestic_match:
        return {
            "stock_code": domestic_match["stock_code"],
            "stock_name": domestic_match["corp_name"],
        }
    # Foreign: find reuters code
    reuters = await foreign.resolve_foreign_reuters(code)
    if reuters:
        d = await foreign.fetch_naver_world_stock(reuters)
        name = d.get("stockName") or d.get("stockNameEng") if d else None
        return {"stock_code": reuters, "stock_name": name, "reuters_code": reuters}
    return {"stock_code": code, "stock_name": None}
