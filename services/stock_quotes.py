"""현재가 조회의 단일 진입점 — 국내 주식·해외 주식·특수자산(현금/금/암호화폐).

모든 quote 조회(API route, 배치, 알림 엔진)는 이 모듈의 ``get_stock`` /
``get_quote_snapshot`` / ``get_bulk_quote_snapshots`` 를 거친다. 호출자가
``stock_price`` 나 개별 수집기를 직접 부르지 않아야 캐시·폴백·동시성 제어가
한 곳에서 유지된다.

폴백 정책 (위에서 아래로, 성공하면 멈춤):

1. **메모리 캐시** (``_stock_cache``, TTL 60초) — 코드 무관 공통.
2. **KIS WebSocket 캐시** — 국내 주식, 시장 모드(KRX/NXT/통합)가 일치하고
   ``max_ws_age_seconds`` 이내일 때만.
3. **업스트림 조회**
   - 국내 주식: ``stock_price.fetch_quote_snapshot`` — KIS proxy REST
     (NXT 실패 시 KRX 1회 재시도) → 일봉 히스토리 종가(stale 표기).
     다건은 ``get_bulk_quote_snapshots`` 가 네이버 벌크 API 1회 호출로
     처리하고, 빠진 코드만 위 개별 경로로 흘려보낸다(호출자 책임).
     벌크 결과는 코드별 5초 micro-cache + in-flight 공유로 중복 호출을 막는다.
   - 해외 주식·특수자산: ``register_quote_fetcher`` 로 주입된 외부 fetcher
     (``services.portfolio.quote_service`` — 현금/FX 환율 스크레이프,
     KRX 금, 암호화폐, 해외는 ticker 해석 후 yfinance/Naver).
4. **dead-stock 캐시 + last-known** — 업스트림 실패 시 5분간 재시도를
   막고(_dead_stock_cache) 마지막으로 성공한 시세를 stale 로 반환.
"""

from __future__ import annotations

import asyncio
import copy
import inspect
import math
from dataclasses import dataclass, replace
from datetime import date, datetime
from typing import Any, Awaitable, Callable

from core.cache import MemoryTTLCache
from domain.market_calendar import previous_us_equity_session
from domain.portfolio_codes import normalize_portfolio_code, yahoo_symbol
from services import stock_price
from services.market.sources import kis_ws as kis_ws_manager
from services.portfolio.quotes import should_accept_quote_snapshot

STOCK_CACHE_TTL_SECONDS = 60
DEAD_STOCK_TTL_SECONDS = 300
STOCK_CONT_POLL_SECONDS = 5.0
BULK_MICRO_CACHE_SECONDS = 5.0


@dataclass(frozen=True)
class Stock:
    code: str
    current_price: float
    previous_close: float | None
    volume: float | None
    created_at: datetime
    source: str | None = None
    market: str | None = None
    trade_value: float | None = None
    stale: bool = False
    as_of: str | None = None
    quote_date: str | None = None
    original_price: float | None = None
    original_currency: str | None = None
    original_previous_close: float | None = None
    native_change_pct: float | None = None
    reference_session: str | None = None
    reference_date: str | None = None
    reference_source: str | None = None

    @property
    def price(self) -> float:
        return self.current_price


StockCallback = Callable[[Stock | None], None | Awaitable[None]]
QuoteFetcher = Callable[[str], Awaitable[dict[str, Any]]]


class StockSubscription:
    def __init__(self, task: asyncio.Task):
        self._task = task

    def cancel(self) -> None:
        self._task.cancel()

    @property
    def done(self) -> bool:
        return self._task.done()


_stock_cache = MemoryTTLCache("stock.current", STOCK_CACHE_TTL_SECONDS)
_dead_stock_cache = MemoryTTLCache("stock.current.dead", DEAD_STOCK_TTL_SECONDS, evict_expired_after=0)
# 벌크(네이버) 결과의 코드별 micro-cache + in-flight 공유. 수 초 안에 겹치는
# 페이지 로드·기기 폴링·배치가 같은 벌크 호출을 반복하지 않게 한다.
_bulk_micro_cache = MemoryTTLCache("stock.bulk.micro", BULK_MICRO_CACHE_SECONDS, evict_expired_after=0)
_bulk_inflight: dict[str, asyncio.Future] = {}
_last_known: dict[str, Stock] = {}
# 체결만 전달하는 실시간 공급원(Toss)에는 누적 거래대금이 없다. 벌크 조회에서 받은 값을
# 거래일과 함께 보관해 같은 날의 시세에만 채운다. {code: (YYYY-MM-DD, 원)}
_trade_values: dict[str, tuple[str, float]] = {}
_locks: dict[str, asyncio.Lock] = {}
_locks_guard = asyncio.Lock()
_quote_fetcher: QuoteFetcher | None = None


def register_quote_fetcher(fetcher: QuoteFetcher) -> None:
    global _quote_fetcher
    _quote_fetcher = fetcher


def _normalize_code(code: str | None) -> str:
    return normalize_portfolio_code(code)


def _safe_float(value: Any) -> float | None:
    if value in (None, ""):
        return None
    try:
        number = float(str(value).replace(",", "").strip())
        return number if math.isfinite(number) else None
    except (TypeError, ValueError):
        return None


def _first(mapping: dict[str, Any] | None, *keys: str) -> Any:
    if not isinstance(mapping, dict):
        return None
    for key in keys:
        value = mapping.get(key)
        if value not in (None, ""):
            return value
    return None


def _created_at_from_quote(quote: dict[str, Any]) -> datetime:
    for key in ("created_at", "fetched_at"):
        raw = quote.get(key)
        if raw:
            try:
                return datetime.fromisoformat(str(raw).replace("Z", "+00:00")).replace(tzinfo=None)
            except (TypeError, ValueError):
                pass
    raw_ts = quote.get("ts")
    if raw_ts not in (None, ""):
        try:
            return datetime.fromtimestamp(float(raw_ts))
        except (TypeError, ValueError, OSError):
            pass
    return datetime.now()


def stock_from_quote(code: str, quote: dict[str, Any] | None) -> Stock | None:
    if not isinstance(quote, dict):
        return None
    normalized = _normalize_code(code or quote.get("code"))
    current_price = _safe_float(_first(quote, "current_price", "price", "stck_prpr"))
    if current_price is None:
        return None
    previous_close = _safe_float(_first(quote, "previous_close", "base_price", "stck_sdpr"))
    if previous_close is None:
        change = _safe_float(_first(quote, "change", "price_change", "prdy_vrss"))
        if change is not None:
            previous_close = round(current_price - change, 6)
    volume = _safe_float(_first(quote, "volume", "acml_vol", "acml_volm"))
    trade_value = _safe_float(_first(quote, "trade_value", "acml_tr_pbmn", "trading_value"))
    original_price = _safe_float(quote.get("original_price"))
    original_currency = quote.get("original_currency")
    return Stock(
        code=normalized,
        current_price=current_price,
        previous_close=previous_close,
        volume=volume,
        created_at=_created_at_from_quote(quote),
        source=str(quote.get("source") or quote.get("_source") or "") or None,
        market=quote.get("market"),
        trade_value=trade_value,
        stale=quote.get("_stale") is True,
        as_of=quote.get("as_of"),
        quote_date=quote.get("date"),
        original_price=original_price,
        original_currency=original_currency,
        original_previous_close=_safe_float(quote.get("original_previous_close")),
        native_change_pct=(
            _safe_float(quote.get("change_pct"))
            if original_price is not None and original_currency not in (None, "", "KRW")
            else None
        ),
        reference_session=quote.get("reference_session"),
        reference_date=quote.get("reference_date"),
        reference_source=quote.get("reference_source"),
    )


def _trade_day(quote: dict[str, Any]) -> str:
    text = str(quote.get("date") or "")
    return f"{text[:4]}-{text[4:6]}-{text[6:8]}" if len(text) == 8 and text.isdigit() else text[:10]


def _remember_trade_value(code: str, quote: dict[str, Any]) -> None:
    value, day = _safe_float(quote.get("trade_value")), _trade_day(quote)
    if value is not None and day and quote.get("_stale") is not True:
        _trade_values[_normalize_code(code)] = (day, value)


def fill_trade_value(code: str, quote: dict[str, Any]) -> dict[str, Any]:
    """거래대금이 없는 시세에 같은 거래일의 마지막 조회값을 채운다."""
    if quote.get("trade_value") is None:
        known = _trade_values.get(_normalize_code(code))
        if known and known[0] == _trade_day(quote):
            quote["trade_value"] = known[1]
    return quote


def stock_to_quote(stock: Stock | None) -> dict[str, Any]:
    if stock is None:
        return {}
    change = None
    change_pct = None
    if stock.previous_close not in (None, 0):
        change = round(stock.current_price - stock.previous_close, 2)
        change_pct = round(change / stock.previous_close * 100, 2)
    if stock.native_change_pct is not None:
        change_pct = stock.native_change_pct
    result: dict[str, Any] = {
        "code": stock.code,
        "date": stock.quote_date or stock.created_at.date().isoformat(),
        "price": stock.current_price,
        "previous_close": stock.previous_close,
        "change": change,
        "change_pct": change_pct,
        "volume": stock.volume,
        "trade_value": stock.trade_value,
        "source": stock.source or "stock_service",
        "market": stock.market,
        "fetched_at": stock.created_at.isoformat(),
    }
    if stock.stale:
        result["_stale"] = True
    if stock.as_of:
        result["as_of"] = stock.as_of
    if stock.original_price is not None and stock.original_currency:
        result["original_price"] = stock.original_price
        result["original_currency"] = stock.original_currency
    if stock.reference_session:
        result["reference_session"] = stock.reference_session
        result["reference_date"] = stock.reference_date
        result["reference_source"] = stock.reference_source
        result["original_previous_close"] = stock.original_previous_close
    return fill_trade_value(stock.code, result)


def get_stock_cached(code: str, *, allow_stale: bool = True) -> Stock | None:
    normalized = _normalize_code(code)
    cached = _stock_cache.get(normalized, allow_stale=allow_stale)
    if cached:
        return cached
    return _last_known.get(normalized) if allow_stale else None


async def _lock_for(code: str) -> asyncio.Lock:
    async with _locks_guard:
        lock = _locks.get(code)
        if lock is None:
            lock = asyncio.Lock()
            _locks[code] = lock
        return lock


def _remember(stock: Stock | None) -> Stock | None:
    if stock is None:
        return None
    if stock.stale:
        return stock
    current = _last_known.get(stock.code)
    if current and not should_accept_quote_snapshot(stock_to_quote(current), stock_to_quote(stock)):
        return current
    _dead_stock_cache.delete(stock.code)
    _stock_cache.set(stock.code, stock)
    _last_known[stock.code] = stock
    return stock


def _stale_copy(stock: Stock | None) -> Stock | None:
    if stock is None:
        return None
    return stock if stock.stale else replace(stock, stale=True)


def remember_quote(code: str | None, quote: dict[str, Any] | None) -> Stock | None:
    return _remember(stock_from_quote(_normalize_code(code), quote))


def _get_ws_stock(code: str, *, max_age_seconds: float | None) -> Stock | None:
    from services.realtime.hub import get_hub
    shared = get_hub().quote(None, code)
    if shared and (max_age_seconds is None or datetime.now().timestamp() - float(shared["ts"]) <= max_age_seconds):
        return stock_from_quote(code, shared)
    if not kis_ws_manager.ws_cache_matches_rest_market():
        return None
    quote = kis_ws_manager.get_cached_quote(code)
    if not quote or quote.get("price") is None:
        return None
    if quote.get("market") not in (None, kis_ws_manager.active_market_code()):
        return None
    if max_age_seconds is not None:
        try:
            ts = float(quote["ts"])
        except (KeyError, TypeError, ValueError):
            return None
        if (datetime.now().timestamp() - ts) > max_age_seconds:
            return None
    return stock_from_quote(code, quote)


async def _fetch_upstream_quote(
    code: str,
    *,
    use_ws_cache: bool,
    max_ws_age_seconds: float | None,
) -> dict[str, Any]:
    if kis_ws_manager.is_korean_stock(code) or _quote_fetcher is None:
        return await stock_price.fetch_quote_snapshot(
            code,
            use_ws_cache=use_ws_cache,
            max_ws_age_seconds=max_ws_age_seconds,
        )
    return await _quote_fetcher(code)


async def get_stock(
    code: str,
    *,
    force_refresh: bool = False,
    use_ws_cache: bool = True,
    max_ws_age_seconds: float | None = stock_price.WS_QUOTE_MAX_AGE_SECONDS,
) -> Stock | None:
    normalized = _normalize_code(code)
    if not normalized:
        return None
    if not force_refresh:
        cached = _stock_cache.get(normalized)
        if cached:
            return cached
        # WS realtime takes priority over a stale dead-stock marker so a
        # single REST failure does not blind us to live ticks for 5 minutes.
        if use_ws_cache:
            ws_stock = _get_ws_stock(normalized, max_age_seconds=max_ws_age_seconds)
            if ws_stock:
                return _remember(ws_stock)
        if _dead_stock_cache.get(normalized):
            return _stale_copy(_last_known.get(normalized))

    lock = await _lock_for(normalized)
    async with lock:
        if not force_refresh:
            cached = _stock_cache.get(normalized)
            if cached:
                return cached
            if use_ws_cache:
                ws_stock = _get_ws_stock(normalized, max_age_seconds=max_ws_age_seconds)
                if ws_stock:
                    return _remember(ws_stock)
            if _dead_stock_cache.get(normalized):
                return _stale_copy(_last_known.get(normalized))

        quote = await _fetch_upstream_quote(
            normalized,
            use_ws_cache=use_ws_cache,
            max_ws_age_seconds=max_ws_age_seconds,
        )
        stock = stock_from_quote(normalized, quote)
        if stock and not stock.stale:
            return _remember(stock)
        _dead_stock_cache.set(normalized, True)
        return _stale_copy(_last_known.get(normalized)) or stock


async def get_quote_snapshot(code: str, **kwargs: Any) -> dict[str, Any]:
    return stock_to_quote(await get_stock(code, **kwargs))


async def get_daily_reference(code: str, currency: str, session: str) -> dict[str, Any]:
    """Public daily base in native currency, independent of the live price cache."""
    def positive(value):
        number = _safe_float(value)
        return number if number is not None and number > 0 else None

    if currency == "KRW":
        cached = stock_to_quote(get_stock_cached(code))
        if cached.get("date") != session or cached.get("_stale") or not positive(cached.get("previous_close")):
            cached = (await stock_price.fetch_bulk_quotes_kr([code])).get(code, {})
        base = positive(cached.get("previous_close"))
        if base and cached.get("date") == session and not cached.get("_stale"):
            return {"price": base, "currency": currency, "session": session, "date": None, "source": "naver_daily"}
        return {}
    if currency != "USD":
        return {}
    from services.portfolio.foreign import fetch_yahoo_chart

    previous_session = previous_us_equity_session(date.fromisoformat(session))
    if previous_session is None:
        return {}
    reference_date = previous_session.isoformat()
    ticker = yahoo_symbol(code)
    series = await fetch_yahoo_chart(ticker, range_="5d")
    symbol = (series.get("meta") or {}).get("symbol")
    if series.get("currency") != "USD" or (symbol and symbol.upper() != ticker.upper()):
        return {}
    for row in series.get("rows") or []:
        # A delayed chart can omit the expected date even on an ordinary trading day.
        # An older row would otherwise be cached as the reference for the entire session.
        if row.get("session_date") == reference_date and (base := positive(row.get("close"))):
            return {"price": base, "currency": currency, "session": session, "date": reference_date, "source": "yahoo_daily"}
    return {}


async def _fetch_bulk_uncached(codes: list[str]) -> dict[str, dict[str, Any]]:
    bulk = await stock_price.fetch_bulk_quotes_kr(codes)
    results: dict[str, dict[str, Any]] = {}
    for code, quote in bulk.items():
        # 더 새로운 체결가 때문에 이 시세가 버려져도 누적 거래대금은 남긴다.
        _remember_trade_value(code, quote)
        remembered = remember_quote(code, quote)
        results[_normalize_code(code)] = stock_to_quote(remembered) if remembered else quote
    return results


def _resolve_waiter(future: asyncio.Future, value: dict[str, Any] | None) -> None:
    if not future.done():
        # 소유 호출자가 받은 dict 를 변경해도 대기자에게 새지 않게 복사본을 넘긴다.
        future.set_result(copy.deepcopy(value))


def _micro_cached_quote(code: str) -> dict[str, Any] | None:
    """micro-cache 적중 시 돌려줄 시세. 그 사이 WS 틱 등으로 단건 캐시
    (``_last_known``)가 갱신됐으면 더 새로운 그 값을 준다 — 캐시는 업스트림
    호출만 줄이고, 캐시가 없을 때보다 오래된 값을 내놓지 않는다."""
    cached = _bulk_micro_cache.get(code)
    if cached is None:
        return None
    if cached.get("_stale") is not True:
        current = _last_known.get(code)
        if current is not None and not current.stale:
            return stock_to_quote(current)
    return cached


async def get_bulk_quote_snapshots(codes: list[str]) -> dict[str, dict[str, Any]]:
    """국내(KRX) 코드 다건을 한 번의 업스트림 호출로 조회해 캐시에 반영한다.

    Best-effort: 업스트림이 해석하지 못한 코드는 결과에서 빠지므로 호출자는
    빠진 코드를 개별 경로(``get_stock``/``get_quote_snapshot``)로 폴백해야
    한다. 성공한 시세는 단건 경로와 같은 캐시(``remember_quote``)에 기록돼
    이후 단건 조회·cached 조회와 일관된 값을 돌려준다.

    탭·기기·배치 폴링이 수 초 간격으로 겹치므로 코드별 micro-cache
    (``BULK_MICRO_CACHE_SECONDS``)와 in-flight 공유를 둔다. 캐시에 있는 코드는
    업스트림을 치지 않고, 다른 호출이 이미 받고 있는 코드는 그 결과를 기다리며,
    나머지 코드만 한 번의 벌크 호출로 받는다.
    """
    # 업스트림·캐시는 6자리 정본을 공유하되 응답 키는 요청 코드와 맞춘다.
    # 이미 열려 있는 화면이나 과거 정산은 아직 .KS/.KQ로 요청할 수 있다.
    aliases = {(code or "").strip().upper(): _normalize_code(code) for code in codes if code}
    snapshots = await _get_bulk_quote_snapshots(list(aliases.values()))
    return {alias: dict(snapshots[code]) for alias, code in aliases.items() if code in snapshots}


async def _get_bulk_quote_snapshots(codes: list[str]) -> dict[str, dict[str, Any]]:
    normalized = [c for c in dict.fromkeys(codes) if c]
    if not normalized:
        return {}
    results: dict[str, dict[str, Any]] = {}
    waiting: dict[str, asyncio.Future] = {}
    to_fetch: list[str] = []
    for code in normalized:
        cached = _micro_cached_quote(code)
        if cached is not None:
            results[code] = cached
        elif code in _bulk_inflight:
            waiting[code] = _bulk_inflight[code]
        else:
            to_fetch.append(code)

    if to_fetch:
        loop = asyncio.get_running_loop()
        owned = {code: loop.create_future() for code in to_fetch}
        _bulk_inflight.update(owned)
        fetched: dict[str, dict[str, Any]] = {}
        try:
            fetched = await _fetch_bulk_uncached(to_fetch)
            for code, quote in fetched.items():
                if quote:
                    _bulk_micro_cache.set(code, quote)
            results.update(fetched)
        finally:
            # 실패·취소여도 대기자는 풀어 준다(None = 이번 벌크에서 빠짐).
            for code, future in owned.items():
                if _bulk_inflight.get(code) is future:
                    del _bulk_inflight[code]
                _resolve_waiter(future, fetched.get(code))

    for code, future in waiting.items():
        quote = await asyncio.shield(future)
        if quote:
            results[code] = copy.deepcopy(quote)
    return results


def getStock(code: str) -> Stock | None:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(get_stock(code))
    raise RuntimeError("getStock cannot run inside an active event loop; use await get_stock(code)")


def _stock_value_key(stock: Stock | None) -> tuple[Any, ...] | None:
    if stock is None:
        return None
    return (stock.code, stock.current_price, stock.previous_close, stock.volume)


async def _call_callback(callback: StockCallback, stock: Stock | None) -> None:
    result = callback(stock)
    if inspect.isawaitable(result):
        await result


def get_stock_cont(
    code: str,
    callback: StockCallback,
    *,
    interval_seconds: float = STOCK_CONT_POLL_SECONDS,
) -> StockSubscription:
    async def _runner() -> None:
        last_key: tuple[Any, ...] | None = None
        first = True
        while True:
            stock = await get_stock(code)
            current_key = _stock_value_key(stock)
            if first or current_key != last_key:
                await _call_callback(callback, stock)
                last_key = current_key
            first = False
            await asyncio.sleep(max(0.2, float(interval_seconds)))

    task = asyncio.create_task(_runner())
    return StockSubscription(task)


def getStockCont(code: str, callback: StockCallback) -> StockSubscription:
    return get_stock_cont(code, callback)
