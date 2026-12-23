"""네이버 증권 주요 뉴스 for the 투자정보 dashboard.

Headline, source, timestamp and a short summary from the mobile news-list JSON
API (옛 ``/news/mainnews.naver`` 페이지는 2026-12 에 없어졌다). Public; no auth
required. TTL-cached behind a semaphore so a slow upstream can't pin workers.
"""

from __future__ import annotations

import asyncio
import html
import logging
import re

from core.cache import FETCH_ERRORS, MemoryTTLCache, cached_fetch_result
from core.http import get_http_client

logger = logging.getLogger(__name__)

_NEWS_URL = "https://m.stock.naver.com/api/news/list?category=mainnews&page=1&pageSize=20"
_ARTICLE_URL = "https://n.news.naver.com/mnews/article/{office}/{article}"
_NEWS_TTL = 180  # seconds — 주요 뉴스는 분 단위로만 바뀐다
_news_cache = MemoryTTLCache("market.news", _NEWS_TTL)
_SEM = asyncio.Semaphore(3)
# Naver 뉴스는 가벼운 GET — 공유 "naver" 클라이언트(기본 8s)에서 per-request
# 로 더 짧은 timeout 을 건다. 커넥션 풀은 앱 매니저가 재사용한다.
_HTTP_TIMEOUT = 6.0
# 뉴스 섹션은 절대 예외를 올리지 않는다 — 네트워크·HTTP·파싱 오류를 모두 흡수.
_NEWS_ERRORS = (*FETCH_ERRORS, AttributeError, LookupError)


def _clean(value: object) -> str:
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", html.unescape(str(value or "")))).strip()


def _parse_news(payload: object) -> list[dict]:
    """뉴스 목록 JSON → {title, url, source, date, summary}. Pure (no network)."""
    items: list[dict] = []
    for row in payload if isinstance(payload, list) else []:
        title = _clean(row.get("tit"))
        office, article = str(row.get("oid") or ""), str(row.get("aid") or "")
        if not title or not office.isdigit() or not article.isdigit():
            continue
        raw = str(row.get("dt") or "")
        date = f"{raw[:4]}-{raw[4:6]}-{raw[6:8]} {raw[8:10]}:{raw[10:12]}:{raw[12:14]}" if len(raw) == 14 else ""
        items.append({
            "title": title,
            "url": _ARTICLE_URL.format(office=office, article=article),
            "source": _clean(row.get("ohnm")),
            "date": date,
            "summary": _clean(row.get("subcontent")),
        })
    return items


async def _load_market_news() -> list[dict]:
    async with _SEM:
        client = await get_http_client("naver")
        resp = await client.get(
            _NEWS_URL,
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=_HTTP_TIMEOUT,
        )
        resp.raise_for_status()
    return _parse_news(resp.json())


async def fetch_market_news(limit: int = 8) -> list[dict]:
    """Fetch 주요 뉴스 (cached). Falls back to stale cache on upstream failure.

    ``cached_fetch``: 동시 cold 요청은 upstream 한 번(single-flight), 실패하거나
    빈 목록이면 마지막 정상 목록(나이 무관)을 돌려준다. 빈 목록은 캐시하지 않는다.
    """
    try:
        result = await cached_fetch_result(
            _news_cache,
            "mainnews",
            _load_market_news,
            stale_ttl=float("inf"),
            is_valid=bool,
            errors=_NEWS_ERRORS,
        )
    except _NEWS_ERRORS as exc:
        logger.warning("market news fetch failed: %s", exc)
        return []
    if result.error is not None:
        logger.warning("market news fetch failed: %s", result.error)
    return list(result.value)[:limit]
