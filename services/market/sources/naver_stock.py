"""네이버 모바일 증권 종목 요약 provider — 업종 코드·동종업계 등락·투자자별 수급·해외 뉴스."""

from __future__ import annotations

import logging
import re
from datetime import datetime
from typing import Any

import httpx

from core.http import get_http_client
from domain.timeutil import KST

logger = logging.getLogger(__name__)

DOMESTIC_URL = "https://m.stock.naver.com/api/stock/{code}/integration"
BASIC_URL = "https://m.stock.naver.com/api/stock/{code}/basic"
WORLD_URL = "https://api.stock.naver.com/stock/{code}/integration"
WORLD_NEWS_URL = "https://api.stock.naver.com/news/worldStock/{code}?pageSize={size}"
_ERRORS = (httpx.HTTPError, TimeoutError, ValueError, TypeError, AttributeError, KeyError)


async def _get_json(url: str) -> Any:
    client = await get_http_client("naver")
    resp = await client.get(
        url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://m.stock.naver.com/"}, timeout=8.0
    )
    resp.raise_for_status()
    return resp.json()


def _peers(rows: Any, own_code: str) -> list[dict]:
    out = []
    for row in rows or []:
        name = str(row.get("stockName") or "").strip()
        ratio = str(row.get("fluctuationsRatio") or "").strip()
        code = str(row.get("reutersCode") or row.get("itemCode") or "")
        if name and ratio and code != own_code:
            out.append({"code": code, "name": name, "change_pct": ratio})
    return out


def parse_profile(payload: dict, code: str) -> dict:
    """종목 요약 응답 → ``{industry_code, peers, flows}``. 순수 함수."""
    compare = payload.get("industryCompareInfo")
    if isinstance(compare, dict):  # 해외 종목은 {globalStocks: [...]}
        compare = compare.get("globalStocks")
    flows = [
        {
            "date": str(row.get("bizdate") or ""),
            "foreign": str(row.get("foreignerPureBuyQuant") or "-"),
            "institution": str(row.get("organPureBuyQuant") or "-"),
            "individual": str(row.get("individualPureBuyQuant") or "-"),
        }
        for row in payload.get("dealTrendInfos") or []
    ]
    return {
        "industry_code": str(payload.get("industryCode") or ""),
        "peers": _peers(compare, code),
        "flows": flows,
    }


async def fetch_profile(code: str, *, world: bool = False) -> dict:
    """종목 요약. 실패하면 빈 dict."""
    try:
        return parse_profile(await _get_json((WORLD_URL if world else DOMESTIC_URL).format(code=code)), code)
    except _ERRORS as exc:
        logger.info("naver stock profile failed for %s: %s", code, exc)
        return {}


async def fetch_basic(code: str) -> dict:
    """국내 종목의 ``{name, market}`` (market: KOSPI | KOSDAQ). 실패하면 빈 dict."""
    try:
        payload = await _get_json(BASIC_URL.format(code=code))
        name = str(payload.get("stockName") or "").strip()
        if not name:
            return {}
        return {"name": name, "market": "KOSDAQ" if str(payload.get("sosok")) == "1" else "KOSPI"}
    except _ERRORS as exc:
        logger.info("naver stock basic failed for %s: %s", code, exc)
        return {}


def parse_world_news(payload: Any) -> list[dict]:
    rows = []
    for item in payload if isinstance(payload, list) else []:
        title = re.sub(r"\s+", " ", str(item.get("tit") or "")).strip()
        if not title:
            continue
        try:
            published = datetime.strptime(str(item.get("dt") or ""), "%Y%m%d%H%M%S").replace(tzinfo=KST)
        except ValueError:
            published = None
        rows.append({
            "title": title,
            "outlet": str(item.get("ohnm") or ""),
            "published_at": published,
            "snippet": re.sub(r"\s+", " ", str(item.get("subcontent") or "")).strip()[:160],
        })
    return rows


async def fetch_world_news(code: str, limit: int = 10) -> list[dict]:
    """해외 종목의 번역 뉴스(로이터 등). 실패하면 빈 목록."""
    try:
        return parse_world_news(await _get_json(WORLD_NEWS_URL.format(code=code, size=limit)))
    except _ERRORS as exc:
        logger.info("naver world news failed for %s: %s", code, exc)
        return []
