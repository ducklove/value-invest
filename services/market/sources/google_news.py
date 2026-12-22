"""Google 뉴스 RSS 검색 provider — 종목명으로 최근 기사 제목을 찾는다.

네이버 종목 뉴스는 중소형주·우선주에서 당일 기사가 비는 일이 잦다. 언론사의
"[특징주] …" 제목은 등락 원인을 직접 말해 주므로 검색으로 보완한다. 키가 필요 없고
기사 본문은 받지 않는다(제목·언론사·시각만).
"""

from __future__ import annotations

import logging
import re
import xml.etree.ElementTree as ET
from datetime import datetime
from email.utils import parsedate_to_datetime

import httpx

from core.cache import MemoryTTLCache, cached_fetch
from core.http import get_http_client
from domain.timeutil import KST

logger = logging.getLogger(__name__)

SEARCH_URL = "https://news.google.com/rss/search"
_TTL_S = 600.0
_cache = MemoryTTLCache("google_news.search", _TTL_S)
_ERRORS = (httpx.HTTPError, TimeoutError, ET.ParseError, ValueError, TypeError, AttributeError)


def parse_rss(xml_text: str) -> list[dict]:
    """RSS → ``{title, outlet, published_at(KST datetime|None)}``. 순수 함수."""
    rows: list[dict] = []
    for item in ET.fromstring(xml_text).iter("item"):
        outlet = (item.findtext("source") or "").strip()
        title = re.sub(r"\s+", " ", item.findtext("title") or "").strip()
        if outlet and title.endswith(f" - {outlet}"):
            title = title[: -len(outlet) - 3].rstrip()
        if not title:
            continue
        published: datetime | None
        try:
            published = parsedate_to_datetime(item.findtext("pubDate") or "").astimezone(KST)
        except (TypeError, ValueError):
            published = None
        rows.append({"title": title, "outlet": outlet, "published_at": published})
    return rows


async def _load(query: str) -> list[dict]:
    client = await get_http_client("google_news")
    resp = await client.get(
        SEARCH_URL,
        params={"q": query, "hl": "ko", "gl": "KR", "ceid": "KR:ko"},
        headers={"User-Agent": "Mozilla/5.0"},
        follow_redirects=True,
    )
    resp.raise_for_status()
    return parse_rss(resp.text)


async def search(query: str, limit: int = 10) -> list[dict]:
    """검색 결과(관련도순). 실패하면 빈 목록."""
    try:
        rows = await cached_fetch(_cache, query, lambda: _load(query), errors=_ERRORS)
    except _ERRORS as exc:
        logger.info("google news search failed: %s", exc)
        return []
    return (rows or [])[:limit]
