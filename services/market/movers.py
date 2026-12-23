"""Naver market rankings (시총상위·거래상위·급상승·급하락), 업종 등락, 투자자 매매동향.

Fills the 투자정보 dashboard with dense, Naver-style ranking content. All of it
comes from the m.stock.naver.com JSON API.

Results are TTL-cached so a dashboard refresh doesn't re-hit Naver every time,
and bounded by a semaphore + deadline so a slow upstream can't pin workers.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, timedelta

import httpx

from core.cache import MemoryTTLCache
from core.http import get_http_client
from domain.market_calendar import is_trading_day
from domain.timeutil import KST

logger = logging.getLogger(__name__)
_SCRAPE_ERRORS = (httpx.HTTPError, TimeoutError, ValueError, TypeError, AttributeError)

# 옛 순위 페이지(sise_market_sum 등)는 2026-12 새 사이트로 넘어가며 없어졌다.
_RANKING_URL = "https://m.stock.naver.com/api/stocks/{sort}/{market}?page=1&pageSize=30"
# kind -> (네이버 정렬 키, 보조 지표 필드 또는 None)
_KINDS: dict[str, tuple[str, str | None]] = {
    "market_cap": ("marketValue", "marketValue"),  # 억원
    "volume": ("quantTop", "accumulatedTradingVolume"),
    "rising": ("up", None),
    "falling": ("down", None),
}

_MOVERS_TTL = 90  # seconds — rankings move intraday but not every second
_movers_cache = MemoryTTLCache("market.movers", _MOVERS_TTL)
# 업종 79개가 한 쪽에 다 온다. 옛 sise_group 페이지는 2026-12 새 사이트로 넘어가며 없어졌다.
_SECTORS_URL = "https://m.stock.naver.com/api/stocks/industry?page=1&pageSize=100"
_SECTOR_TTL = 120  # 업종 등락은 더 천천히 움직인다
_sector_cache = MemoryTTLCache("market.sectors", _SECTOR_TTL)
# 옛 investorDealTrendDay 페이지는 HTTP 410만 돌려준다(2026-12 확인).
_TREND_URL = "https://m.stock.naver.com/api/index/{}/trend"
_FLOWS_LOOKBACK_DAYS = 10  # 명절 연휴를 넘길 만큼
_FLOWS_TTL = 600  # 투자자별 매매동향은 장 마감 후 1회 확정 — 길게 캐시
_flows_cache = MemoryTTLCache("market.flows", _FLOWS_TTL)
_SEM = asyncio.Semaphore(3)
_HTTP_TIMEOUT = httpx.Timeout(6.0, connect=3.0)


async def _get_json(url: str) -> dict:
    async with _SEM:
        client = await get_http_client("naver")
        resp = await client.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=_HTTP_TIMEOUT)
        resp.raise_for_status()
    return resp.json()


def _signed_pct(value: object) -> tuple[str, str]:
    """등락률 원값 → (부호 붙은 표시, up/down/flat)."""
    rate = float(str(value).replace(",", ""))
    if not rate:
        return "0.00%", "flat"
    return f"{rate:+.2f}%", "up" if rate > 0 else "down"


def _parse_ranking(payload: dict, metric_field: str | None = None) -> list[dict]:
    """네이버 순위 JSON → {rank, code, name, price, change_pct, direction[, metric]}. Pure."""
    items: list[dict] = []
    for row in payload.get("stocks") or []:
        code, name = str(row.get("itemCode") or ""), str(row.get("stockName") or "").strip()
        if not code or not name or row.get("fluctuationsRatio") in (None, ""):
            continue
        change_pct, direction = _signed_pct(row["fluctuationsRatio"])
        item = {
            "rank": str(len(items) + 1),
            "code": code,
            "name": name,
            "price": str(row.get("closePrice") or ""),
            "change_pct": change_pct,
            "direction": direction,
        }
        if metric_field and row.get(metric_field):
            item["metric"] = str(row[metric_field])
        items.append(item)
    return items


async def fetch_market_movers(kind: str, market: str = "kospi", limit: int = 10) -> list[dict]:
    """Fetch a ranking list (cached, 최대 30개). market: 'kospi' | 'kosdaq'."""
    if kind not in _KINDS:
        kind = "market_cap"
    market = "kosdaq" if market == "kosdaq" else "kospi"
    key = f"{kind}:{market}"
    cached = _movers_cache.get(key)
    if cached is not None:
        return cached[:limit]

    sort, metric = _KINDS[kind]
    try:
        items = _parse_ranking(await _get_json(_RANKING_URL.format(sort=sort, market=market.upper())), metric)
        if items:
            _movers_cache.set(key, items)
        return items[:limit]
    except _SCRAPE_ERRORS as exc:
        logger.warning("market movers fetch failed (%s/%s): %s", kind, market, exc)
        return _stale(_movers_cache, key, limit)


def _stale(cache: MemoryTTLCache, key: str, limit: int) -> list[dict]:
    """Best-effort stale fallback when a live fetch fails."""
    entry = cache.get_entry(key, allow_stale=True) if hasattr(cache, "get_entry") else None
    if entry and getattr(entry, "value", None):
        return list(entry.value)[:limit]
    return []


def _parse_sectors(payload: dict) -> list[dict]:
    """네이버 업종 목록 JSON → {name, code, change_pct, direction}. Pure."""
    items: list[dict] = []
    for row in payload.get("groups") or []:
        name = str(row.get("name") or "").strip()
        if not name or row.get("changeRate") in (None, ""):
            continue
        change_pct, direction = _signed_pct(row["changeRate"])
        items.append({
            "name": name,
            "code": str(row.get("no") or ""),
            "change_pct": change_pct,
            "direction": direction,
        })
    items.sort(key=lambda item: float(item["change_pct"].rstrip("%")), reverse=True)
    return items


async def fetch_sectors(limit: int = 12) -> list[dict]:
    """Fetch 업종별 등락 (cached), 등락률 내림차순."""
    key = "upjong"
    cached = _sector_cache.get(key)
    if cached is not None:
        return cached[:limit]
    try:
        items = _parse_sectors(await _get_json(_SECTORS_URL))
        if items:
            _sector_cache.set(key, items)
        return items[:limit]
    except _SCRAPE_ERRORS as exc:
        logger.warning("sector fetch failed: %s", exc)
        return _stale(_sector_cache, key, limit)


def _flow_dir(value: str) -> str:
    """순매수(+) → up, 순매도(-) → down."""
    v = (value or "").strip()
    if v.startswith("-"):
        return "down"
    if v and v not in ("0", "0.0") and any(c.isdigit() for c in v):
        return "up"
    return "flat"


def _parse_investor_trend(payload: dict) -> dict | None:
    """네이버 지수 투자자별 매매동향 JSON → {date, individual, foreign, institution}. Pure.

    순매수, 단위 억원. 휴장일과 장 시작 전에는 셋 다 0으로 오므로 값이 없는 것으로 본다.
    """
    bizdate = str(payload.get("bizdate") or "")
    # "+"는 표시하는 쪽(브리핑)이 붙인다. 음수 부호만 남긴다.
    values = {
        key: str(payload.get(field) or "").strip().removeprefix("+")
        for key, field in (
            ("individual", "personalValue"),
            ("foreign", "foreignValue"),
            ("institution", "institutionalValue"),
        )
    }
    if len(bizdate) != 8 or not all(values.values()) or all(_flow_dir(v) == "flat" for v in values.values()):
        return None
    return {
        "date": f"{bizdate[2:4]}.{bizdate[4:6]}.{bizdate[6:]}",
        **{key: {"value": value, "direction": _flow_dir(value)} for key, value in values.items()},
    }


async def _fetch_latest_investor_trend(index_code: str, today: date) -> dict | None:
    """오늘부터 거슬러 올라가며 실제 수급이 있는 가장 최근 영업일 값을 찾는다."""
    for offset in range(_FLOWS_LOOKBACK_DAYS):
        day = today - timedelta(days=offset)
        if is_trading_day(day) is False:  # None(달력 없는 연도)이면 조회해 본다
            continue
        row = _parse_investor_trend(await _get_json(f"{_TREND_URL.format(index_code)}?bizdate={day:%Y%m%d}"))
        if row:
            return row
    return None


async def fetch_investor_flows() -> dict:
    """Fetch 코스피·코스닥 투자자별 순매수 (개인/외국인/기관, 최근 영업일).

    장중에는 오늘 누적치, 장 시작 전·휴장일에는 직전 영업일 값이다.
    TTL-cached; stale fallback on upstream failure.
    """
    cached = _flows_cache.get("flows")
    if cached is not None:
        return cached
    today = datetime.now(KST).date()
    out: dict = {}
    try:
        for index_code, key in (("KOSPI", "kospi"), ("KOSDAQ", "kosdaq")):
            row = await _fetch_latest_investor_trend(index_code, today)
            if row:
                out[key] = row
        if out:
            _flows_cache.set("flows", out)
        return out
    except _SCRAPE_ERRORS as exc:
        logger.warning("investor flows fetch failed: %s", exc)
        entry = _flows_cache.get_entry("flows", allow_stale=True) if hasattr(_flows_cache, "get_entry") else None
        if entry and getattr(entry, "value", None):
            return dict(entry.value)
        return out
