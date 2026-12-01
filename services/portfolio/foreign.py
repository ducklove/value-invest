"""Foreign-stock quotes and name/ticker resolution.

Extracted verbatim from ``routes/portfolio.py`` so the foreign-quote +
name-resolution cluster lives in one cohesive module instead of being
interleaved with HTTP handlers in a ~2,700-line file. Behavior, caches and
concurrency bounds are preserved exactly from the original implementation;
only the function names were promoted from ``_private`` to module-public.

Dependency direction: this module imports ``cache``, ``cache_layer``,
``services.market.sources.kis_proxy``, ``httpx``, ``yfinance`` (lazily) and the sibling
``services.portfolio`` modules (``fx``, ``currencies``, ``identifiers``).
It must never import ``routes`` — the router depends on this module, not the
other way around.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
import sqlite3
from datetime import date, datetime
from functools import partial
from zoneinfo import ZoneInfo

import httpx

from core.cache import MemoryTTLCache
from core.errors import DBError, ExternalServiceError
from core.http import get_http_client
from domain.market_calendar import previous_us_equity_session
from domain.portfolio_codes import is_hong_kong_rmb_counter, is_korean_listing
from repositories import corp_codes
from repositories import portfolio as portfolio_repo
from repositories import ticker_map as ticker_map_repo
from services.market.sources import kis_proxy as kis_proxy_client
from services.market.sources import yahoo, yfinance_runner
from services.portfolio import currencies, fx
from services.portfolio.identifiers import (
    CASH_NAMES as _CASH_NAMES,
)
from services.portfolio.identifiers import (
    is_korean_stock as _is_korean_stock,
)
from services.portfolio.identifiers import (
    is_plain_us_ticker as _is_plain_us_ticker,
)
from services.portfolio.identifiers import (
    is_special_asset as _is_special_asset,
)
from services.portfolio.identifiers import (
    normalize_portfolio_code as _normalize_portfolio_code,
)
from services.portfolio.identifiers import (
    static_foreign_ticker as _static_foreign_ticker,
)
from services.portfolio.identifiers import (
    yahoo_symbol as _yahoo_symbol,
)

logger = logging.getLogger(__name__)

_YFINANCE_BASE_ERRORS: tuple[type[BaseException], ...] = (
    yfinance_runner.YFinanceUnavailable,
    TimeoutError,
    ImportError,
    OSError,
    ValueError,
    TypeError,
    KeyError,
    AttributeError,
    IndexError,
    ZeroDivisionError,
    NotImplementedError,
)


def _yfinance_errors(yf_module=None) -> tuple[type[BaseException], ...]:
    exc_mod = getattr(yf_module, "exceptions", None)
    yf_exc = getattr(exc_mod, "YFException", None)
    if isinstance(yf_exc, type) and issubclass(yf_exc, BaseException):
        return (*_YFINANCE_BASE_ERRORS, yf_exc)
    return _YFINANCE_BASE_ERRORS

# Backward-compatible module export; the rule itself lives with the other
# currency mappings so history and quote paths cannot drift apart.
infer_yf_currency = currencies.infer_yf_currency


_SPECIAL_ASSET_NAMES = {"KRX_GOLD": "KRX 금현물", "CMA_RP_KRW": "CMA 원화RP", "CRYPTO_BTC": "비트코인", "CRYPTO_ETH": "이더리움", "CRYPTO_USDT": "테더"}

_EXCHANGE_SUFFIXES = (
    "", ".O", ".K", ".N", ".HM", ".HN", ".HK", ".T", ".SS", ".SZ", ".L", ".AX",
    ".DE", ".F", ".PA", ".AS", ".MI", ".MC", ".SW", ".ST", ".CO", ".HE",
)

_YFINANCE_SUFFIXES = (
    "", ".DE", ".F", ".PA", ".AS", ".MI", ".MC", ".L", ".AX", ".T",
    ".HK", ".SS", ".SZ", ".SW", ".ST", ".CO",
)

# --- Concurrency bounds & deadlines for external calls ---
# Limits how many in-flight calls can hit each external dependency at once,
# so a slow upstream cannot pin every uvicorn worker thread.
_NAVER_SEM = asyncio.Semaphore(6)
_YF_CALL_TIMEOUT = 8.0
_NAVER_HTTP_TIMEOUT = httpx.Timeout(5.0, connect=3.0)
_YAHOO_SEARCH_TIMEOUT = httpx.Timeout(4.0, connect=2.0)
# Yahoo chart·search 는 services.market.sources.yahoo 의 호스트 단위 한도를 공유한다.
_INSIGHT_QUOTE_TIMEOUT = 8.5
_STATIC_FOREIGN_QUOTE_TIMEOUT = 3.0
_KIS_FOREIGN_QUOTE_TIMEOUT = 4.0
_FOREIGN_SEARCH_QUOTE_TYPES = {"EQUITY", "ETF", "MUTUALFUND"}

# Negative cache: tickers we just failed to fetch/resolve via yfinance —
# avoids re-running the 16-suffix probe loop on every quote refresh. TTL'd
# (not a permanent set) so a transient Yahoo error or rate-limit can no longer
# block a ticker until the next server restart; it self-heals after the TTL.
_FAILED_YF_TTL = 300
_failed_yf_cache = MemoryTTLCache("portfolio.failed_yf", _FAILED_YF_TTL, evict_expired_after=0)

# 미국식 티커(AAPL, BRK-B)의 미국 상장 "없음"이 확인된 코드. 이때만 해외 접미사
# 매핑(…DE, …L)을 허용한다 — 미국 조회가 시간 초과·429 로 실패했을 뿐인데 해외
# 접미사로 넘어가 AAPL → AAPL.DE 가 영구 저장됐던 사고를 막는다.
_us_listing_absent_cache = MemoryTTLCache("portfolio.us_listing_absent", _FAILED_YF_TTL, evict_expired_after=0)
# ticker_map 자가 치유. 저장된 매핑 티커가 시세 체인 전체 실패 + Yahoo "없음"으로
# 두 번(최소 간격 _MAPPING_STRIKE_MIN_GAP, 창 _MAPPING_STRIKE_WINDOW 안) 확인되면
# 매핑을 지운다. 지운 티커는 _DEAD_TICKER_TTL 동안 재해석 후보에서 뺀다(되돌이 방지).
_MAPPING_STRIKE_WINDOW = 1800
_MAPPING_STRIKE_MIN_GAP = 120
# "없음" 증거는 방금 실패한 시세 체인이 남긴 것만 센다(체인 전체 상한 ≈ 30초).
# 자가 치유 판단과, 미국식 티커의 미국 상장 없음 판단(_us_listing_known_absent)이 같이 쓴다.
_MAPPING_EVIDENCE_MAX_AGE = 60
_mapping_strike_cache = MemoryTTLCache("portfolio.ticker_map_strike", _MAPPING_STRIKE_WINDOW, evict_expired_after=0)
_DEAD_TICKER_TTL = 24 * 3600
_dead_ticker_cache = MemoryTTLCache("portfolio.ticker_map_dead", _DEAD_TICKER_TTL, evict_expired_after=0)
# 미국식 티커의 미국 상장 여부를 모를 때 네이버 폴백이 받아도 되는 접미사(미국 거래소).
_NAVER_US_SUFFIXES = ("", ".O", ".K", ".N")
# yfinance 접미사 탐색이 찾은 티커(메모리 전용). 이름 조회·검색어 해석은 여기까지만
# 남기고 ticker_map(DB)에 쓰지 않는다 — 예전에는 검색창 입력 조각마다 resolve-name 이
# 매핑을 저장해 2026-06-18 하룻밤에 TSL·QQ→QQ.L·GOL→GOL.L 같은 행 수십 개가 쌓였다.
# DB 저장은 보유 종목일 때만: 보유 등록 직후(save_holding_ticker)와 보유 종목 시세가
# 매핑 티커로 풀렸을 때(remember_quote_ticker·note_mapped_quote_ok).
_LOOKUP_TICKER_TTL = 6 * 3600
_lookup_ticker_cache = MemoryTTLCache("portfolio.ticker_lookup", _LOOKUP_TICKER_TTL, evict_expired_after=0)


_ticker_map: dict[str, str] = {}  # stock_code -> resolved ticker (e.g., A200 -> A200.AX)
_ticker_map_loaded = False
# _ticker_map 중 DB 에 없는(시세 경로가 보유하지 않은 코드로 푼) 매핑의 코드.
_unsaved_ticker_codes: set[str] = set()


def _is_pseudo_code(code: str | None) -> bool:
    """외부 종목 조회 대상이 아닌 허브 가상 코드(현금·금·RP·코인·선물 평가)인가.

    이런 코드는 어느 거래소에도 없으므로 해외 종목 조회 진입점마다 이걸로 즉시
    끊는다 — 예전에는 CASH_CNY 하나가 접미사 탐색으로 네이버 22회·yfinance 16회·
    Yahoo chart 조회를 알림 패스마다 반복했다."""
    return _is_special_asset(code)


async def fetch_naver_stock_name(stock_code: str) -> str | None:
    try:
        async with _NAVER_SEM:
            client = await get_http_client("naver")
            resp = await client.get(
                f"https://finance.naver.com/item/main.naver?code={stock_code}",
                timeout=_NAVER_HTTP_TIMEOUT,
            )
        m = re.search(r"<title>\s*(.+?)\s*:\s*N", resp.text)
        return m.group(1).strip() if m else None
    except (httpx.HTTPError, TimeoutError, UnicodeError, ValueError) as exc:
        logger.debug("Naver stock name fetch failed (%s): %s", stock_code, exc)
        return None


async def resolve_name(stock_code: str) -> str | None:
    stock_code = _normalize_portfolio_code(stock_code)
    if stock_code in _SPECIAL_ASSET_NAMES:
        return _SPECIAL_ASSET_NAMES[stock_code]
    if stock_code in _CASH_NAMES:
        return _CASH_NAMES[stock_code]
    if _is_pseudo_code(stock_code):
        return None
    static = _static_foreign_ticker(stock_code)
    if static:
        return static["name"]
    if _is_korean_stock(stock_code):
        name = await corp_codes.resolve_stock_name(stock_code)
        if name:
            return name
        return await fetch_naver_stock_name(stock_code)
    domestic_match = await resolve_domestic_code_alias(stock_code)
    if domestic_match:
        return domestic_match["corp_name"]
    return await resolve_foreign_name(stock_code)


async def resolve_domestic_code_alias(stock_code: str) -> dict | None:
    stock_code = _normalize_portfolio_code(stock_code)
    if (
        not stock_code
        or _is_special_asset(stock_code)
        or _is_korean_stock(stock_code)
        or _static_foreign_ticker(stock_code)
    ):
        return None
    return await corp_codes.resolve_corp_search_query(stock_code)


async def fetch_naver_world_stock(reuters_code: str) -> dict | None:
    """Fetch foreign stock info from Naver world stock API."""
    if _is_pseudo_code(reuters_code):
        return None
    try:
        async with _NAVER_SEM:
            client = await get_http_client("naver")
            resp = await client.get(
                f"https://api.stock.naver.com/stock/{reuters_code}/basic",
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=_NAVER_HTTP_TIMEOUT,
            )
        if resp.status_code != 200:
            return None
        d = resp.json()
        if not d.get("stockName"):
            return None
        return d
    except (httpx.HTTPError, TimeoutError, ValueError, TypeError, AttributeError) as exc:
        logger.debug("Naver world stock fetch failed (%s): %s", reuters_code, exc)
        return None


def yf_marked_failed(ticker: str) -> bool:
    return bool(_failed_yf_cache.get(ticker))


def yf_mark_failed(ticker: str) -> None:
    _failed_yf_cache.set(ticker, True)


async def yf_run(fn):
    """Run a synchronous yfinance call on the shared yfinance runner (dedicated
    pool + concurrency limit) with a hard wall-clock deadline. Raises on timeout."""
    return await yfinance_runner.run(fn, timeout=_YF_CALL_TIMEOUT)


async def resolve_foreign_name(ticker: str) -> str | None:
    """Try yfinance first, then Naver as fallback."""
    if _is_pseudo_code(ticker):
        return None
    static = _static_foreign_ticker(ticker)
    if static:
        return static["name"]
    name = await yfinance_resolve_name(ticker)
    if name:
        return name
    # Naver fallback
    upper = ticker.upper()
    if "." in upper:
        d = await fetch_naver_world_stock(upper)
        if d:
            return d.get("stockName") or d.get("stockNameEng")
    for suffix in _EXCHANGE_SUFFIXES:
        code = upper + suffix if suffix else upper
        d = await fetch_naver_world_stock(code)
        if d:
            return d.get("stockName") or d.get("stockNameEng")
    return None


async def yfinance_find_ticker(ticker: str) -> str | None:
    """Find a working yfinance ticker, trying various exchange suffixes.
    Bounded by the yfinance runner and a per-call timeout; results (positive and negative)
    are cached to avoid re-running the suffix loop on every quote refresh.

    미국식 티커(AAPL, BRK-B)는 Yahoo chart 로 미국 상장부터 확인한다. 있으면 그
    심볼, 확실히 없을 때(404·빈 결과)만 해외 접미사를 찾고, 모르면(시간 초과·
    5xx·429·쿨다운) 아무것도 기억하지 않고 실패 TTL 뒤에 다시 본다.

    찾은 티커는 메모리(``_lookup_ticker_cache``)에만 둔다. 이름 조회·통화 판별·
    검색어 해석도 이 함수를 거치므로, 여기서 DB 에 쓰면 아무도 보유하지 않은
    입력 조각이 ticker_map 에 영구히 남는다."""
    if _is_pseudo_code(ticker):
        return None
    static = _static_foreign_ticker(ticker)
    if static:
        return static["ticker"]
    if ticker in _ticker_map:
        return _ticker_map[ticker]
    looked_up = _lookup_ticker_cache.get(ticker)
    if looked_up and not ticker_known_dead(looked_up):
        return looked_up
    if yf_marked_failed(ticker):
        return None
    candidates = _yfinance_candidates(ticker)
    if _is_plain_us_ticker(ticker):
        us_symbol = _yahoo_symbol(ticker)
        if _us_listing_known_absent(ticker):
            status = yahoo.LISTING_ABSENT
        else:
            status = await yahoo.probe_listing(us_symbol)
        if status == yahoo.LISTING_PRESENT:
            _lookup_ticker_cache.set(ticker, us_symbol)
            return us_symbol
        if status != yahoo.LISTING_ABSENT:
            yf_mark_failed(ticker)
            return None
        _us_listing_absent_cache.set(ticker, True)
        candidates = [c for c in candidates if _yahoo_symbol(c) != us_symbol]
    candidates = [c for c in candidates if not ticker_known_dead(c)]
    try:
        import yfinance as yf

        def _probe(cand):
            t = yf.Ticker(cand)
            info = t.info
            if info.get("shortName") or info.get("longName"):
                return cand
            return None

        for candidate in candidates:
            try:
                hit = await yf_run(partial(_probe, candidate))
                if hit:
                    _lookup_ticker_cache.set(ticker, hit)
                    return hit
            except _yfinance_errors(yf):
                continue
    except (ImportError, OSError) as exc:
        logger.debug("yfinance ticker probe unavailable (%s): %s", ticker, exc)
    yf_mark_failed(ticker)
    return None


def _yfinance_candidates(ticker: str) -> list[str]:
    ticker = (ticker or "").strip()
    if not ticker:
        return []
    if "." not in ticker:
        return [ticker + suffix for suffix in _YFINANCE_SUFFIXES]
    # Yahoo 표기(GOOGL.O → GOOGL, BRK.B → BRK-B)를 먼저, 원래 표기는 그다음에.
    return list(dict.fromkeys([_yahoo_symbol(ticker), ticker]))


async def yfinance_resolve_name(ticker: str) -> str | None:
    static = _static_foreign_ticker(ticker)
    if static:
        return static["name"]
    yf = None
    try:
        import yfinance as yf
        found = await yfinance_find_ticker(ticker)
        if not found:
            return None

        def _name(c):
            info = yf.Ticker(c).info
            return info.get("shortName") or info.get("longName")

        return await yf_run(partial(_name, found))
    except _yfinance_errors(yf) as exc:
        logger.debug("yfinance name resolve failed (%s): %s", ticker, exc)
        return None


async def resolve_foreign_reuters(ticker: str) -> str | None:
    """Find a working yfinance ticker, or fall back to Naver reuters code."""
    if _is_pseudo_code(ticker):
        return ticker
    # yfinance first — more reliable for foreign stocks
    static = _static_foreign_ticker(ticker)
    if static:
        return static["ticker"]
    found = await yfinance_find_ticker(ticker)
    if found:
        return found
    # Naver fallback — 자가 치유가 방금 내린 티커는 받지 않는다(지운 매핑을 같은
    # 주기에 다시 저장해 지움·저장을 되풀이하지 않게).
    upper = ticker.upper()
    if "." in upper:
        d = await fetch_naver_world_stock(upper)
        if d:
            reuters = d.get("reutersCode") or upper
            if not ticker_known_dead(reuters):
                return reuters
    # 미국식 티커는 미국 상장 "없음"이 확인됐을 때만 해외 거래소 접미사를 받는다.
    suffixes = _EXCHANGE_SUFFIXES
    if _is_plain_us_ticker(ticker) and not _us_listing_known_absent(ticker):
        suffixes = _NAVER_US_SUFFIXES
    for suffix in suffixes:
        code = upper + suffix if suffix else upper
        d = await fetch_naver_world_stock(code)
        if d:
            reuters = d.get("reutersCode") or code
            if not ticker_known_dead(reuters):
                return reuters
    return ticker


def guess_kis_exchanges(ticker: str) -> list[str]:
    """Guess KIS exchange codes from ticker suffix."""
    upper = ticker.upper()
    if upper.endswith(".HK"):
        return ["HKS"]
    if upper.endswith((".T",)):
        return ["TSE"]
    if upper.endswith((".SS",)):
        return ["SHS"]
    if upper.endswith((".SZ",)):
        return ["SZS"]
    # Suffixes that indicate non-KIS markets (AUS, Germany, etc.)
    # 베트남(.HM/.HN 네이버, .VN Yahoo)도 여기다 — 미국 거래소로 흘리면 같은 심볼의
    # 미국 종목(VNM.VN → NYSE Arca VNM ETF)을 시세로 잡는다.
    if upper.endswith((".AX", ".DE", ".F", ".PA", ".AS", ".MI", ".MC", ".SW", ".ST", ".CO", ".HE", ".L",
                       ".HM", ".HN", ".VN")):
        return []
    # US-listed: try AMS (NYSE Arca), NAS, NYS
    return ["AMS", "NAS", "NYS"]


async def kis_fetch_foreign_quote(ticker: str) -> dict:
    """Try fetching quote from KIS overseas API. Returns {} on failure."""
    exchanges = guess_kis_exchanges(ticker)
    if not exchanges:
        return {}
    # Strip exchange suffix for KIS symbol
    symbol = ticker.split(".")[0].upper()
    for excd in exchanges:
        try:
            data = await asyncio.wait_for(
                kis_proxy_client.get_overseas_quote(symbol, excd),
                timeout=_KIS_FOREIGN_QUOTE_TIMEOUT,
            )
            s = data.get("summary", {})
            price = s.get("price")
            if price is not None:
                nation = {"NAS": "USA", "NYS": "USA", "AMS": "USA", "HKS": "HKG", "TSE": "JPN", "SHS": "CHN", "SZS": "CHN"}.get(excd, "USA")
                if is_hong_kong_rmb_counter(ticker):
                    nation = "CHN"
                price_krw = await fx.fx_to_krw(nation, price)
                change = s.get("change") or 0
                change_krw = await fx.fx_to_krw(nation, change)
                return {
                    "price": round(price_krw),
                    "original_price": price,
                    "original_currency": currencies.NATION_TO_CURRENCY.get(nation, "KRW"),
                    "change": round(change_krw),
                    "change_pct": s.get("change_pct"),
                }
        except (
            TimeoutError,
            kis_proxy_client.KISProxyError,
            ExternalServiceError,
            httpx.HTTPError,
            ValueError,
            TypeError,
            KeyError,
            AttributeError,
            OverflowError,
        ) as exc:
            logger.debug("KIS overseas quote failed (%s/%s): %s", excd, symbol, exc)
    return {}


async def fetch_foreign_quote(reuters_code: str) -> dict:
    if _is_pseudo_code(reuters_code):
        return {}
    # 베트남 거래소 식별자는 Naver 형식이다. Yahoo의 미국 종목으로 재해석하지 않는다.
    if reuters_code.upper().endswith((".HM", ".HN")):
        return await fetch_naver_foreign_quote(reuters_code)
    static = _static_foreign_ticker(reuters_code)
    if static:
        try:
            q = await asyncio.wait_for(
                yfinance_fetch_quote_fast(static["ticker"]),
                timeout=_STATIC_FOREIGN_QUOTE_TIMEOUT,
            )
        except (TimeoutError, ExternalServiceError, httpx.HTTPError, ValueError, TypeError, KeyError) as exc:
            logger.warning(
                "static foreign quote fast path failed (%s): %s",
                static["ticker"],
                exc,
            )
            q = {}
        if q and q.get("price") is not None:
            return q
        return {}

    # 1. KIS proxy — fastest and most reliable for US/HK stocks
    q = await kis_fetch_foreign_quote(reuters_code)
    if q and q.get("price") is not None:
        return q

    # 2. yfinance via the Yahoo chart API (httpx + browser UA) — far more
    #    reliable from a server IP than fast_info, which Yahoo rate-limits.
    #    This is the same path static ETFs use; without it a non-static
    #    foreign ticker (e.g. AAA.AX on the ASX, which KIS does not serve)
    #    had only fast_info and could fail repeatedly, leaving its value blank.
    q = await yfinance_fetch_quote_fast(reuters_code)
    if q and q.get("price") is not None:
        return q

    # 2b. fast_info fallback
    q = await yfinance_fetch_quote(reuters_code)
    if q and q.get("price") is not None:
        return q

    # 3. Naver fallback
    return await fetch_naver_foreign_quote(reuters_code)


async def fetch_naver_foreign_quote(reuters_code: str) -> dict:
    upper_code = reuters_code.upper()
    d = await fetch_naver_world_stock(upper_code)
    if d and d.get("closePrice"):
        try:
            price_str = str(d["closePrice"]).replace(",", "")
            price = float(price_str)
            change_str = str(d.get("compareToPreviousClosePrice", "0")).replace(",", "")
            change = float(change_str)
            ratio = d.get("fluctuationsRatio")
            change_pct = float(ratio) if ratio not in (None, "") else (
                round(change / (price - change) * 100, 2) if price > change else None
            )
            nation = d.get("nationType", "")
            if is_hong_kong_rmb_counter(reuters_code):
                nation = "CHN"
            price_krw = await fx.fx_to_krw(nation, price)
            change_krw = await fx.fx_to_krw(nation, change)
            return {
                "price": round(price_krw),
                "original_price": price,
                "original_currency": currencies.NATION_TO_CURRENCY.get(nation, "KRW"),
                "change": round(change_krw),
                "change_pct": change_pct,
                "nation": d.get("nationName", ""),
            }
        except (TypeError, ValueError, OverflowError, fx.FXUnavailableError) as exc:
            logger.warning("해외주식 시세 파싱 실패(%s): %s", reuters_code, exc)

    return {}


async def yfinance_fetch_quote(ticker: str) -> dict:
    if _is_pseudo_code(ticker) or yf_marked_failed(ticker):
        return {}
    yf = None
    try:
        import yfinance as yf

        def _snap(c):
            t = yf.Ticker(c)
            fi = t.fast_info
            return fi.last_price, fi.previous_close, fi.currency or "USD"

        try:
            price, prev, quoted_currency = await yf_run(partial(_snap, _yahoo_symbol(ticker)))
        except asyncio.TimeoutError:
            logger.warning("yfinance 시세 타임아웃(%s)", ticker)
            return {}
        # fast_info 도 런던 종목을 펜스(GBp)로 준다 — Yahoo provider 의 표로 주 통화 단위로.
        currency, factor = yahoo.minor_currency_unit(quoted_currency) or (quoted_currency.upper(), 1)
        if price:
            price /= factor
        if prev:
            prev /= factor
        change = round(price - prev, 4) if price and prev else 0
        change_pct = round(change / prev * 100, 2) if prev else None
        nation = currencies.CURRENCY_TO_NATION.get(currency, "USA")
        price_krw = await fx.fx_to_krw(nation, price)
        change_krw = await fx.fx_to_krw(nation, change)
        return {
            "price": round(price_krw),
            "original_price": price,
            "original_currency": currency,
            "change": round(change_krw),
            "change_pct": change_pct,
        }
    except (*_yfinance_errors(yf), ExternalServiceError, httpx.HTTPError, OverflowError) as exc:
        logger.warning("yfinance 시세 조회 실패(%s): %s", ticker, exc)
        yf_mark_failed(ticker)
        return {}


def yfinance_direct_ticker(code: str) -> str:
    """Normalize a portfolio code into a direct yfinance ticker.

    ``domain.portfolio_codes.yahoo_symbol`` 위임 — Reuters 미국 거래소 접미사
    제거(GOOGL.O → GOOGL), .HM → .VN, 클래스 주식 대시(BRK.B → BRK-B), Yahoo
    거래소 접미사(7203.T, BP.L)는 유지.
    """
    return _yahoo_symbol(code)


def _looks_like_direct_foreign_ticker(query: str) -> bool:
    raw = (query or "").strip()
    if not raw or len(raw) > 24 or any(ch.isspace() for ch in raw):
        return False
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9./-]*", raw):
        return False
    return raw == raw.upper() or any(ch in raw for ch in ".-/")


def _foreign_search_fallback(query: str) -> dict | None:
    if not _looks_like_direct_foreign_ticker(query):
        return None
    ticker = yfinance_direct_ticker(_normalize_portfolio_code(query))
    if not ticker:
        return None
    return {
        "stock_code": ticker,
        "ticker": ticker,
        "stock_name": ticker,
        "exchange": "",
        "quote_type": "TICKER",
        "currency": infer_yf_currency(ticker),
        "source": "direct",
    }


def _normalize_yahoo_search_quote(raw: dict) -> dict | None:
    if not isinstance(raw, dict):
        return None
    symbol = _normalize_portfolio_code(raw.get("symbol"))
    if not symbol or len(symbol) > 30:
        return None
    if symbol.startswith("^") or symbol.endswith("=X"):
        return None
    quote_type = _normalize_portfolio_code(raw.get("quoteType") or raw.get("typeDisp"))
    if quote_type and quote_type not in _FOREIGN_SEARCH_QUOTE_TYPES:
        return None
    name = (
        str(raw.get("shortname") or "").strip()
        or str(raw.get("longname") or "").strip()
        or str(raw.get("name") or "").strip()
        or symbol
    )
    exchange = (
        str(raw.get("exchDisp") or "").strip()
        or str(raw.get("fullExchangeName") or "").strip()
        or str(raw.get("exchange") or "").strip()
    )
    currency = yahoo.major_currency(raw.get("currency")) or infer_yf_currency(symbol)
    return {
        "stock_code": symbol,
        "ticker": symbol,
        "stock_name": name,
        "exchange": exchange,
        "quote_type": quote_type or "EQUITY",
        "currency": currency,
        "source": "yahoo",
    }


async def search_foreign_tickers(query: str, *, limit: int = 8) -> list[dict]:
    """Fast Yahoo-style ticker suggestions for the portfolio add box.

    The UI should not ask users for Reuters suffixes such as ``.O``. Yahoo
    symbols (AAPL, BRK-B, 7203.T) are what our chart path already understands,
    so suggestions return those directly and fall back to a direct ticker only
    when the user clearly typed one.
    """
    raw = str(query or "").strip()
    if not raw:
        return []

    results: list[dict] = []
    static = _static_foreign_ticker(raw)
    if static:
        results.append({
            "stock_code": static["ticker"],
            "ticker": static["ticker"],
            "stock_name": static["name"],
            "exchange": "",
            "quote_type": "EQUITY",
            "currency": static["currency"],
            "source": "static",
        })

    try:
        async with yahoo.host_limit():
            client = await get_http_client("yahoo")
            resp = await client.get(
                "https://query1.finance.yahoo.com/v1/finance/search",
                params={
                    "q": raw,
                    "quotesCount": max(12, limit * 3),
                    "newsCount": 0,
                    "enableFuzzyQuery": "true",
                },
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=_YAHOO_SEARCH_TIMEOUT,
            )
            resp.raise_for_status()
        for quote_row in (resp.json() or {}).get("quotes") or []:
            item = _normalize_yahoo_search_quote(quote_row)
            if item:
                results.append(item)
    except (httpx.HTTPError, TimeoutError, ValueError, TypeError, AttributeError) as exc:
        logger.debug("Yahoo ticker search failed (%s): %s", raw, exc)

    fallback = _foreign_search_fallback(raw)
    if fallback:
        results.append(fallback)

    deduped: list[dict] = []
    seen: set[str] = set()
    for item in results:
        code = item.get("stock_code")
        if not code or code in seen:
            continue
        seen.add(code)
        deduped.append(item)
        if len(deduped) >= limit:
            break
    return deduped


async def fetch_yahoo_chart(ticker: str, *, range_: str = "1y", interval: str = "1d") -> dict:
    """``{rows: [{date, session_date, close}], currency, meta}`` — 공용 Yahoo
    chart provider 위임. 테스트가 이 모듈 이름을 patch 하므로 래퍼로 남긴다.
    허브 코드(GOOGL.O, FUEVFVND.HM)는 Yahoo 심볼로 바꿔 요청한다."""
    return await yahoo.fetch_close_series(
        _yahoo_symbol(ticker), range_=range_, interval=interval, currency_fallback=infer_yf_currency,
    )


async def yfinance_fetch_quote_fast(ticker: str, *, require_regular_session: bool = False) -> dict:
    # No negative-cache gate here: the chart API is a single cheap, reliable
    # call, so it must not be skipped just because the unreliable fast_info
    # path marked this ticker as failed (that is exactly when we want it).
    if _is_pseudo_code(ticker):
        return {}
    try:
        payload = await asyncio.wait_for(fetch_yahoo_chart(ticker, range_="5d"), timeout=7.0)
        rows = [row for row in payload.get("rows") or [] if row.get("close") is not None]
        meta = payload.get("meta") or {}
        regular_price = meta.get("regularMarketPrice")
        stamp, zone = meta.get("regularMarketTime"), meta.get("exchangeTimezoneName")
        latest = rows[-1] if rows else {}
        price = float(regular_price or latest.get("close") or 0)
        if not math.isfinite(price) or price <= 0:
            return {}

        session_date = None
        if regular_price and stamp and zone:
            session_date = datetime.fromtimestamp(stamp, tz=ZoneInfo(zone)).date().isoformat()
        elif require_regular_session:
            return {}
        elif latest and math.isclose(float(latest["close"]), price, rel_tol=0, abs_tol=5e-7):
            session_date = latest.get("session_date") or latest.get("date")

        reference = {}
        if session_date:
            if zone == "America/New_York":
                expected = previous_us_equity_session(date.fromisoformat(session_date))
                if expected:
                    reference = next((row for row in rows if row.get("session_date") == expected.isoformat()), {})
            else:
                # Yahoo can publish a current regular-market price while its daily bar is null.
                by_session = {row.get("session_date") or row.get("date"): row for row in rows}
                prior = max((day for day in by_session if day and day < session_date), default=None)
                reference = by_session[prior] if prior else {}
        prev = float(reference.get("close") or 0)
        if not math.isfinite(prev) or prev <= 0:
            if require_regular_session:
                return {}
            prev = None
        change = price - prev if prev is not None else None
        change_pct = round(change / prev * 100, 2) if prev is not None else None
        currency = (payload.get("currency") or infer_yf_currency(ticker)).upper()
        fx_rate = await fx.fx_rate_for_currency(currency)
        return {
            "price": round(price * fx_rate),
            "original_price": price,
            "original_currency": currency,
            "original_previous_close": prev,
            "previous_close": round(prev * fx_rate) if prev is not None else None,
            "change": round(change * fx_rate) if change is not None else None,
            "change_pct": change_pct,
            "reference_session": session_date,
            "reference_date": (reference.get("session_date") or reference.get("date")) if prev is not None else None,
            "reference_source": "yahoo_daily" if prev is not None else None,
        }
    except (
        TimeoutError,
        ExternalServiceError,
        httpx.HTTPError,
        OSError,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        OverflowError,
    ) as exc:
        logger.warning("fast yfinance quote failed (%s): %s", ticker, exc)
        return {}


async def ensure_ticker_map():
    """Load ticker_map from DB on first access."""
    global _ticker_map_loaded
    if _ticker_map_loaded:
        return
    try:
        saved = await ticker_map_repo.load_ticker_map()
        _ticker_map.update(saved)
        logger.info("Ticker map loaded: %d entries from DB", len(saved))
    except (DBError, sqlite3.Error, OSError) as exc:
        logger.warning("Ticker map load failed: %s", exc)
    _ticker_map_loaded = True


async def save_ticker(stock_code: str, resolved: str):
    """Save a resolved ticker to both memory and DB."""
    _ticker_map[stock_code] = resolved
    _unsaved_ticker_codes.discard(stock_code)
    try:
        await ticker_map_repo.save_ticker(stock_code, resolved)
    except (DBError, sqlite3.Error, OSError) as exc:
        logger.warning("Ticker map save failed (%s -> %s): %s", stock_code, resolved, exc)


async def is_held_code(stock_code: str) -> bool:
    """누군가 보유한 코드인가. 조회가 실패하면 False(=DB 에 쓰지 않음)."""
    try:
        return await portfolio_repo.is_code_held(stock_code)
    except (DBError, sqlite3.Error) as exc:
        logger.warning("보유 종목 확인 실패(%s): %s", stock_code, exc)
        return False


async def remember_quote_ticker(stock_code: str, resolved: str, *, quote_ok: bool) -> bool:
    """시세 경로가 ``stock_code`` 를 ``resolved`` 로 다시 풀었다.

    다음 조회가 바로 그 티커로 가고 자가 치유가 판단할 수 있게 메모리 매핑은
    항상 남긴다. DB 에는 그 티커로 시세를 실제로 받았고(``quote_ok``) 누군가
    보유한 코드일 때만 저장한다 — 분석 화면·벤치마크처럼 보유하지 않은 코드의
    매핑은 재시작과 함께 사라진다. 저장했으면 True."""
    if quote_ok and await is_held_code(stock_code):
        await save_ticker(stock_code, resolved)
        return True
    _ticker_map[stock_code] = resolved
    _unsaved_ticker_codes.add(stock_code)
    return False


async def save_holding_ticker(stock_code: str) -> bool:
    """보유 종목으로 막 등록된 코드의 해석 결과를 ticker_map 에 저장한다.

    등록 흐름의 이름 조회·통화 판별이 메모리에 남긴 값만 쓰고 새로 조회하지
    않는다. 이미 저장된 매핑, 원래 코드와 같은 값(자기 매핑)은 건너뛴다.
    resolve-name 이 정식 코드(SGO → SGO.PA)를 돌려줘 그 코드로 등록한 경우에는
    입력 조각(SGO)의 매핑이 필요 없으므로 저장되지 않는다. 저장했으면 True."""
    code = _normalize_portfolio_code(stock_code)
    if code in _unsaved_ticker_codes:
        resolved = _ticker_map.get(code)
    elif code in _ticker_map:
        return False
    else:
        resolved = _lookup_ticker_cache.get(code)
    if not resolved or resolved == code or ticker_known_dead(resolved):
        return False
    await save_ticker(code, resolved)
    return True


def reset_resolution_state() -> None:
    """테스트용: 해석·자가 치유의 단기 관측(미국 없음·실패 관측·죽은 티커)과
    메모리 전용 해석 결과를 지운다."""
    _us_listing_absent_cache.clear()
    _mapping_strike_cache.clear()
    _dead_ticker_cache.clear()
    _lookup_ticker_cache.clear()
    _unsaved_ticker_codes.clear()


def _us_listing_known_absent(ticker: str) -> bool:
    """미국식 티커의 미국 상장 "없음"을 아는가 — 상장 확인(``probe_listing``) 결과,
    또는 방금 시세 체인의 Yahoo chart 가 남긴 없음 증거(404·Not Found·빈 껍데기,
    ``_MAPPING_EVIDENCE_MAX_AGE`` 이내). 시세 경로는 fast_info 실패 표시 때문에
    ``yfinance_find_ticker`` 가 상장 확인 전에 돌아가므로, 체인 증거가 없으면 미국에
    없는 종목(호찌민 HPG 등)을 네이버 폴백으로도 영영 못 푼다. 시간 초과·5xx·429 는
    증거를 남기지 않으므로 AAPL → AAPL.DE 같은 오매핑으로 이어지지 않는다."""
    if _us_listing_absent_cache.get(ticker):
        return True
    return yahoo.symbol_missing(_yahoo_symbol(ticker), max_age_seconds=_MAPPING_EVIDENCE_MAX_AGE)


def ticker_known_dead(ticker: str) -> bool:
    """자가 치유로 최근 매핑에서 내린 티커인가 — 재해석 후보에서 뺀다."""
    return bool(_dead_ticker_cache.get(_yahoo_symbol(ticker)))


async def drop_ticker(stock_code: str, resolved: str) -> bool:
    """``stock_code → resolved`` 매핑을 메모리와 DB 에서 지운다. 그 사이 다른
    경로가 새 값을 저장했으면 그 값은 두고 False."""
    if _ticker_map.get(stock_code) == resolved:
        del _ticker_map[stock_code]
        _unsaved_ticker_codes.discard(stock_code)
    try:
        return await ticker_map_repo.delete_ticker(stock_code, expected_ticker=resolved)
    except DBError as exc:
        logger.warning("Ticker map delete failed (%s -> %s): %s", stock_code, resolved, exc)
        return False


async def note_mapped_quote_ok(stock_code: str) -> None:
    """매핑 티커로 시세를 받았다 — 쌓인 실패 관측을 지우고, 메모리에만 있던
    매핑이면 그사이 보유 종목이 됐을 때 저장한다."""
    _mapping_strike_cache.delete(stock_code)
    if stock_code not in _unsaved_ticker_codes or not await is_held_code(stock_code):
        return
    resolved = _ticker_map.get(stock_code)  # 확인하는 사이 치유가 지웠을 수 있다
    if resolved and stock_code in _unsaved_ticker_codes:
        await save_ticker(stock_code, resolved)


async def heal_stale_mapping(stock_code: str, mapped: str) -> bool:
    """매핑 티커로 시세 체인(KIS·Yahoo·네이버)이 전부 실패한 직후 부른다.

    매핑이 원래 코드와 다른 Yahoo 심볼을 가리키고, 방금 그 심볼의 chart 가
    "없음"(404·빈 결과)이었다면 실패 관측으로 센다. 관측이 최소 간격
    ``_MAPPING_STRIKE_MIN_GAP`` 이상 떨어져 창 ``_MAPPING_STRIKE_WINDOW`` 안에서
    두 번 쌓이면 매핑을 지우고 True — 호출부는 원래 코드로 다시 조회·해석한다.
    판단은 방금 실패한 조회가 남긴 증거만 쓰므로 업스트림 호출을 더 하지 않는다.
    시간 초과·5xx·429 같은 모름 실패는 세지 않고, 지운 티커는
    ``_DEAD_TICKER_TTL`` 동안 재해석 후보에서 빠져 같은 매핑으로 되돌지 않는다.
    """
    if not mapped or _ticker_map.get(stock_code) != mapped:
        return False
    symbol = _yahoo_symbol(mapped)
    if symbol == _yahoo_symbol(stock_code):
        return False
    if not yahoo.symbol_missing(symbol, max_age_seconds=_MAPPING_EVIDENCE_MAX_AGE):
        return False
    if _mapping_strike_cache.get(stock_code) != mapped:
        _mapping_strike_cache.set(stock_code, mapped)
        logger.info("ticker_map 매핑 실패 관측 1회: %s → %s (Yahoo 에 없음)", stock_code, mapped)
        return False
    if (_mapping_strike_cache.age_seconds(stock_code) or 0.0) < _MAPPING_STRIKE_MIN_GAP:
        return False
    _mapping_strike_cache.delete(stock_code)
    _dead_ticker_cache.set(symbol, True)
    await drop_ticker(stock_code, mapped)
    logger.warning("ticker_map 자가 치유: %s → %s 매핑 삭제 (Yahoo 에 없음, 시세 연속 실패)", stock_code, mapped)
    return True


async def detect_currency(stock_code: str) -> str:
    if is_korean_listing(stock_code):
        return "KRW"
    if _is_pseudo_code(stock_code):
        code = _normalize_portfolio_code(stock_code)
        return code.removeprefix("CASH_") if code.startswith("CASH_") else "KRW"
    if is_hong_kong_rmb_counter(stock_code):
        return "CNY"
    static = _static_foreign_ticker(stock_code)
    if static:
        return static["currency"]
    # yfinance first
    yf = None
    try:
        import yfinance as yf
        found = await yfinance_find_ticker(stock_code)
        if found:
            def _curr(c):
                return yahoo.major_currency(yf.Ticker(c).fast_info.currency) or "USD"
            return await yf_run(partial(_curr, found))
    except _yfinance_errors(yf) as exc:
        logger.debug("yfinance currency detect failed (%s): %s", stock_code, exc)
    # Naver fallback
    d = await fetch_naver_world_stock(stock_code.upper())
    if d:
        nation = d.get("nationType", "")
        return currencies.NATION_TO_CURRENCY.get(nation, "USD")
    return "USD"
