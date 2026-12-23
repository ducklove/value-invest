"""Naver market rankings (시총상위·거래상위·급상승·급하락), 업종 등락, 투자자 매매동향.

Fills the 투자정보 dashboard with dense, Naver-style ranking content. Rankings
and sectors come from the m.stock.naver.com JSON API.

Results are TTL-cached so a dashboard refresh doesn't re-hit Naver every time,
and bounded by a semaphore + deadline so a slow upstream can't pin workers.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime

import httpx
from bs4 import BeautifulSoup

from core.cache import MemoryTTLCache
from core.http import get_http_client
from domain.timeutil import KST

logger = logging.getLogger(__name__)
_SCRAPE_ERRORS = (httpx.HTTPError, TimeoutError, ValueError, TypeError, AttributeError)

_BASE = "https://finance.naver.com"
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
_FLOWS_TTL = 600  # 투자자별 매매동향은 장 마감 후 1회 확정 — 길게 캐시
_flows_cache = MemoryTTLCache("market.flows", _FLOWS_TTL)
_SEM = asyncio.Semaphore(3)
_HTTP_TIMEOUT = httpx.Timeout(6.0, connect=3.0)


async def _get_html(url: str) -> str:
    """Fetch a Naver finance page and decode EUC-KR. Bounded by _SEM/timeout."""
    async with _SEM:
        # 공유 "naver" 클라이언트(풀 재사용)에서 per-request timeout 적용.
        client = await get_http_client("naver")
        resp = await client.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=_HTTP_TIMEOUT)
        resp.raise_for_status()
    return resp.content.decode("euc-kr", errors="replace")


def _direction_from_blind(text: str) -> str:
    if text in ("상승", "상한가"):
        return "up"
    if text in ("하락", "하한가"):
        return "down"
    return "flat"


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


def _parse_investor_trend(html: str) -> dict | None:
    """Parse 투자자별 매매동향 (investorDealTrendDay) — most recent business day.

    The page's ``table.type_1`` lists 날짜 · 개인 · 외국인 · 기관계 · … with the
    newest day first. Returns {date, individual, foreign, institution} (순매수,
    단위 억원) for that first data row, or None. Pure (no network).
    """
    soup = BeautifulSoup(html or "", "html.parser")
    table = soup.select_one("table.type_1")
    if not table:
        return None
    for tr in table.find_all("tr"):
        tds = [td.get_text(" ", strip=True) for td in tr.find_all("td")]
        # data rows lead with a date like "26.05.29"
        if len(tds) >= 4 and tds[0] and "." in tds[0] and any(c.isdigit() for c in tds[0]):
            individual, foreign, institution = tds[1], tds[2], tds[3]
            return {
                "date": tds[0],
                "individual": {"value": individual, "direction": _flow_dir(individual)},
                "foreign": {"value": foreign, "direction": _flow_dir(foreign)},
                "institution": {"value": institution, "direction": _flow_dir(institution)},
            }
    return None


async def fetch_investor_flows() -> dict:
    """Fetch 코스피·코스닥 투자자별 순매수 (개인/외국인/기관, 최근 영업일).

    Naver shows the latest business day on/below the given ``bizdate``, so we
    pass today's KST date and the first row is always the most recent session.
    TTL-cached; stale fallback on upstream failure.
    """
    cached = _flows_cache.get("flows")
    if cached is not None:
        return cached
    # bizdate를 미래로 줘도 가장 가까운 과거 영업일을 반환하므로 KST '오늘'이면 충분
    today = datetime.now(KST).strftime("%Y%m%d")
    out: dict = {}
    try:
        for sosok, key in (("01", "kospi"), ("02", "kosdaq")):
            url = f"{_BASE}/sise/investorDealTrendDay.naver?bizdate={today}&sosok={sosok}"
            row = _parse_investor_trend(await _get_html(url))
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
