import asyncio
import time
from datetime import datetime
from unittest.mock import AsyncMock, patch

import pytest

from repositories import portfolio as portfolio_repo
from routes import portfolio as portfolio_route
from services import stock_quotes
from services.portfolio import foreign, quote_service, quotes


@pytest.fixture(autouse=True)
def isolated_realtime_cache(monkeypatch):
    from services.realtime import hub as module
    hub = module.QuoteHub()
    monkeypatch.setattr(module, "get_hub", lambda: hub)


@pytest.mark.asyncio
async def test_vietnam_quote_uses_naver_and_vnd_conversion_without_yahoo_symbol_probing():
    raw = {"closePrice": "33,810", "compareToPreviousClosePrice": "100", "fluctuationsRatio": "0.30", "nationType": "VNM", "nationName": "베트남"}
    with patch.object(foreign, "fetch_naver_world_stock", AsyncMock(return_value=raw)) as naver, \
         patch.object(foreign.fx, "fx_to_krw", AsyncMock(side_effect=lambda nation, value: value * .05)) as fx, \
         patch.object(foreign, "yfinance_fetch_quote_fast", AsyncMock()) as yahoo, \
         patch.object(foreign, "kis_fetch_foreign_quote", AsyncMock()) as kis:
        quote = await foreign.fetch_foreign_quote("FUEVFVND.HM")
    naver.assert_awaited_once_with("FUEVFVND.HM")
    assert quote["price"] == 1690 and quote["change"] == 5
    assert (quote["original_price"], quote["original_currency"]) == (33810, "VND")
    assert all(call.args[0] == "VNM" for call in fx.await_args_list)
    yahoo.assert_not_awaited()
    kis.assert_not_awaited()


@pytest.mark.asyncio
async def test_authenticated_asset_quotes_prefer_private_nh_without_shared_cache_pollution():
    from repositories import brokers
    from services.brokers import realtime
    tick = {"price": 140000, "source": "namuh_ws"}
    request = object()
    with patch.object(portfolio_route, "get_current_user", AsyncMock(return_value={"google_sub": "owner"})), \
         patch.object(brokers, "has_link", AsyncMock(return_value=True)), \
         patch.object(realtime, "quote", side_effect=lambda user, code: tick if user == "owner" else None), \
         patch.object(stock_quotes, "get_bulk_quote_snapshots", AsyncMock()) as bulk, \
         patch.object(portfolio_route, "_fetch_quote", AsyncMock()) as fetch:
        assert await portfolio_route.asset_quotes_batch({"codes": ["005930", "AAPL", "KRX_GOLD"]}, request) == dict.fromkeys(["005930", "AAPL", "KRX_GOLD"], tick)
        assert await portfolio_route.asset_quote("AAPL", request) == tick
        assert await portfolio_route.asset_quotes_batch({"codes": ["AAPL"], "fresh": False}, request) == {"AAPL": tick}
        bulk.assert_not_awaited()
        fetch.assert_not_awaited()
    for user, linked in ((None, False), ({"google_sub": "other"}, True), ({"google_sub": "owner"}, False)):
        with patch.object(portfolio_route, "get_current_user", AsyncMock(return_value=user)), \
             patch.object(brokers, "has_link", AsyncMock(return_value=linked)), \
             patch.object(realtime, "quote", side_effect=lambda user, code: tick if user == "owner" else None):
            assert await portfolio_route._realtime_quotes_for_request(request, ["AAPL"]) == {}


@pytest.mark.asyncio
async def test_asset_api_keeps_kis_private_and_uses_toss_for_guest_initial_and_fresh_quotes(monkeypatch):
    from services.realtime import hub as module
    from services.realtime.toss import normalize
    from tests.test_realtime_hub import trade
    hub = module.QuoteHub()
    monkeypatch.setattr(module, "get_hub", lambda: hub)
    hub.publish({**normalize(trade(), "005930"), "source": "kis_ws"}, user="owner")
    request = object()
    with patch.object(portfolio_route, "get_current_user", AsyncMock(return_value=None)):
        assert await portfolio_route._realtime_quotes_for_request(request, ["005930"]) == {}
    # Shared Toss ticks are available to a guest's initial and subsequent API calls.
    hub.publish(normalize(trade(price="71000"), "005930"))
    with patch.object(portfolio_route, "get_current_user", AsyncMock(return_value=None)), \
         patch.object(stock_quotes, "get_bulk_quote_snapshots", AsyncMock()) as bulk, \
         patch.object(portfolio_route, "_fetch_quote", AsyncMock()) as fetch:
        for fresh in (False, True):
            result = await portfolio_route.asset_quotes_batch({"codes": ["005930"], "fresh": fresh}, request)
            assert result["005930"]["source"] == "toss_ws" and result["005930"]["price"] == 71000
        assert (await portfolio_route.asset_quote("005930", request))["source"] == "toss_ws"
        bulk.assert_not_awaited()
        fetch.assert_not_awaited()


def test_quote_from_ws_normalizes_realtime_payload():
    assert quotes.quote_from_ws({
        "date": "20260509",
        "price": 1000,
        "previous_close": 990,
        "change": 10,
        "change_pct": 1.01,
        "trade_value": 123456,
        "ts": 123.0,
    }) == {
        "date": "20260509",
        "price": 1000,
        "previous_close": 990,
        "change": 10,
        "change_pct": 1.01,
        "trade_value": 123456,
        "source": "ws",
        "ts": 123.0,
    }
    assert quotes.quote_from_ws({"price": None}) is None
    assert quotes.quote_from_ws(None) is None


def test_should_accept_quote_snapshot_rank_protection_expires_with_age():
    today = datetime.now().date().isoformat()
    now = time.time()
    rest_incoming = {"price": 101, "date": today, "source": "rest", "ts": now}

    # 보호 시간 안의 ws 시세는 낮은 랭크 갱신을 거부한다 (레이스 방지).
    fresh_ws = {"price": 100, "date": today, "source": "ws", "ts": now - 5}
    assert quotes.should_accept_quote_snapshot(fresh_ws, rest_incoming) is False

    # 보호 시간이 지나면 시각 비교로 넘어가 더 새로운 시세를 받아들인다 —
    # WS 틱이 끊긴 종목이 그날 내내 동결되지 않는다.
    aged_ws = {"price": 100, "date": today, "source": "ws", "ts": now - 60}
    assert quotes.should_accept_quote_snapshot(aged_ws, rest_incoming) is True

    # 보호가 끝났어도 더 오래된 시세는 여전히 거부된다.
    older_incoming = {"price": 99, "date": today, "source": "rest", "ts": now - 120}
    assert quotes.should_accept_quote_snapshot(aged_ws, older_incoming) is False

    # 시각 정보가 없는 현재 시세는 보수적으로 보호를 유지한다.
    timeless_ws = {"price": 100, "date": today, "source": "ws"}
    assert quotes.should_accept_quote_snapshot(timeless_ws, rest_incoming) is False


def test_quote_from_ws_rejects_old_payload_when_max_age_requested():
    old = {"price": 1000, "ts": time.time() - 120}

    assert quotes.quote_from_ws(old, max_age_seconds=90) is None
    assert quotes.quote_from_ws({**old, "ts": time.time()}, max_age_seconds=90)["price"] == 1000
    assert quotes.quote_from_ws({"price": 1000}, max_age_seconds=90) is None


def test_portfolio_quote_cache_returns_fresh_copy():
    cache = quotes.PortfolioQuoteCache(ttl_seconds=60)
    assert cache.remember("005930", {"price": 1000, "change_pct": 1.2})

    fresh = cache.get_fresh("005930")
    assert fresh == {"price": 1000, "change_pct": 1.2}

    fresh["price"] = 1
    assert cache.get_fresh("005930") == {"price": 1000, "change_pct": 1.2}


def test_portfolio_quote_cache_marks_expired_fresh_quote_stale():
    cache = quotes.PortfolioQuoteCache(ttl_seconds=0)
    cache.remember("005930", {"price": 1000})

    assert cache.get_fresh("005930") is None
    assert cache.get_cached("005930") == {"price": 1000, "_stale": True}
    assert cache.get_fallback("005930") == {"price": 1000}


def test_portfolio_quote_cache_ignores_empty_or_priceless_quotes():
    cache = quotes.PortfolioQuoteCache()

    assert not cache.remember("005930", {})
    assert not cache.remember("005930", {"price": None})
    assert cache.get_cached("005930") == {}


def test_portfolio_quote_cache_ignores_stale_quotes():
    cache = quotes.PortfolioQuoteCache()

    assert not cache.remember("005930", {"price": 1000, "_stale": True})
    assert cache.get_cached("005930") == {}


def test_portfolio_quote_cache_keeps_rest_quote_over_later_history_fallback():
    # 랭크 보호는 신선한(보호 시간 내) 시세에만 적용되므로 현재 시각 기준
    # 픽스처로 레이스 시나리오(직후 도착한 history 폴백)를 재현한다.
    cache = quotes.PortfolioQuoteCache()
    today = datetime.now().date().isoformat()
    rest_quote = {
        "date": today,
        "price": 1000,
        "source": "rest",
        "fetched_at": datetime.now().isoformat(),
    }

    assert cache.remember("005930", rest_quote)
    assert not cache.remember("005930", {
        "date": today,
        "price": 990,
        "source": "history",
        "fetched_at": datetime.now().isoformat(),
    })
    assert cache.get_fresh("005930") == rest_quote


def test_portfolio_quote_cache_accepts_newer_same_source_quote():
    cache = quotes.PortfolioQuoteCache()

    assert cache.remember("005930", {
        "date": "2026-05-26",
        "price": 1000,
        "source": "rest",
        "fetched_at": "2026-05-26T09:01:00",
    })
    assert cache.remember("005930", {
        "date": "2026-05-26",
        "price": 1010,
        "source": "rest",
        "fetched_at": "2026-05-26T09:02:00",
    })
    assert cache.get_fresh("005930")["price"] == 1010


def test_cached_quote_for_code_ignores_stale_polling_cache():
    with patch.object(quote_service.stock_quotes, "get_stock_cached", return_value=None):
        assert quote_service.cached_quote_for_code("005930") == {}


def test_cached_quote_for_code_reads_stock_service_cache_for_korean_stock():
    stock = stock_quotes.Stock(
        code="000660",
        current_price=1818000,
        previous_close=1745000,
        volume=778872,
        created_at=datetime(2026, 5, 21, 15, 31),
        source="rest",
        market="NX",
    )

    with patch.object(quote_service.stock_quotes, "get_stock_cached", return_value=stock):
        assert quote_service.cached_quote_for_code("000660") == {
            "code": "000660",
            "date": "2026-05-21",
            "price": 1818000,
            "previous_close": 1745000,
            "change": 73000,
            "change_pct": 4.18,
            "volume": 778872,
            "trade_value": None,
            "source": "rest",
            "market": "NX",
            "fetched_at": "2026-05-21T15:31:00",
        }


def test_yfinance_candidates_strip_reuters_suffixes():
    # Yahoo 심볼을 먼저 탐색한다 — Reuters 표기(.O)는 Yahoo 에서 항상 404 다.
    assert foreign._yfinance_candidates("DAX.O") == ["DAX", "DAX.O"]
    assert foreign._yfinance_candidates("BRK.B") == ["BRK-B", "BRK.B"]
    assert foreign._yfinance_candidates("FUEVFVND.HM") == ["FUEVFVND.VN", "FUEVFVND.HM"]
    assert foreign._yfinance_candidates("7203.T") == ["7203.T"]


def test_foreign_search_normalizes_yahoo_quotes_to_portfolio_items():
    item = foreign._normalize_yahoo_search_quote({
        "symbol": "aapl",
        "shortname": "Apple Inc.",
        "quoteType": "EQUITY",
        "exchDisp": "NASDAQ",
        "currency": "USD",
    })

    assert item == {
        "stock_code": "AAPL",
        "ticker": "AAPL",
        "stock_name": "Apple Inc.",
        "exchange": "NASDAQ",
        "quote_type": "EQUITY",
        "currency": "USD",
        "source": "yahoo",
    }
    assert foreign._normalize_yahoo_search_quote({"symbol": "^GSPC", "quoteType": "INDEX"}) is None
    assert foreign._normalize_yahoo_search_quote({"symbol": "EURUSD=X", "quoteType": "CURRENCY"}) is None


def test_foreign_search_direct_fallback_uses_yahoo_ticker_format():
    fallback = foreign._foreign_search_fallback("BRK.B")

    assert fallback["stock_code"] == "BRK-B"
    assert fallback["currency"] == "USD"
    assert foreign._foreign_search_fallback("apple") is None


@pytest.mark.asyncio
async def test_kis_foreign_quote_timeout_returns_empty_for_fallback():
    async def slow_quote(*args, **kwargs):
        await asyncio.sleep(1)
        return {"summary": {"price": 45.5}}

    with patch.object(foreign, "guess_kis_exchanges", return_value=["NAS"]), \
         patch.object(foreign.kis_proxy_client, "get_overseas_quote", new=slow_quote), \
         patch.object(foreign, "_KIS_FOREIGN_QUOTE_TIMEOUT", 0.01):
        result = await foreign.kis_fetch_foreign_quote("DAX")

    assert result == {}


@pytest.mark.asyncio
async def test_yahoo_vietnam_symbol_never_probes_kis_us_exchanges():
    """HOSE 보유종목이 Yahoo 심볼(.VN)로 해석돼도(검색 결과·ticker_map 재해석)
    KIS 미국 거래소에서 같은 심볼(VNM = NYSE Arca 베트남 ETF)을 시세로 잡지 않는다."""
    kis = AsyncMock(return_value={"summary": {"price": 15.0, "change": 0.1, "change_pct": 0.5}})
    chart = AsyncMock(return_value={"rows": [{"date": "2026-09-29", "close": 61000.0}, {"date": "2026-09-30", "close": 61500.0}],
                                    "currency": "VND", "meta": {}})
    assert foreign.guess_kis_exchanges("VNM.VN") == []
    assert foreign.guess_kis_exchanges("SHB.HN") == []
    with patch.object(foreign.kis_proxy_client, "get_overseas_quote", new=kis), \
         patch.object(foreign.yahoo, "fetch_close_series", new=chart), \
         patch.object(foreign.fx, "fx_rate_for_currency", new=AsyncMock(return_value=0.055)):
        quote = await foreign.fetch_foreign_quote("VNM.VN")
    kis.assert_not_awaited()
    assert chart.await_args.args[0] == "VNM.VN"
    assert quote["price"] == round(61500.0 * 0.055)


@pytest.mark.asyncio
async def test_hong_kong_rmb_quote_uses_cny_conversion_for_kis_and_naver():
    async def convert(nation, value):
        assert nation == "CHN"
        return value * 200

    with patch.object(foreign.kis_proxy_client, "get_overseas_quote", AsyncMock(return_value={"summary": {"price": 50, "change": 1, "change_pct": 2}})), \
         patch.object(foreign.fx, "fx_to_krw", AsyncMock(side_effect=convert)):
        result = await foreign.kis_fetch_foreign_quote("83188.HK")
    assert result["price"] == 10000
    assert result["change"] == 200
    assert (result["original_price"], result["original_currency"]) == (50, "CNY")

    with patch.object(foreign, "kis_fetch_foreign_quote", AsyncMock(return_value={})), \
         patch.object(foreign, "yfinance_fetch_quote_fast", AsyncMock(return_value={})), \
         patch.object(foreign, "yfinance_fetch_quote", AsyncMock(return_value={})), \
         patch.object(foreign, "fetch_naver_world_stock", AsyncMock(return_value={"closePrice": "50", "compareToPreviousClosePrice": "1", "nationType": "HKG"})), \
         patch.object(foreign.fx, "fx_to_krw", AsyncMock(side_effect=convert)):
        result = await foreign.fetch_foreign_quote("83199.HK")
    assert result["price"] == 10000
    assert result["change"] == 200
    assert await foreign.detect_currency("83188.HK") == "CNY"


@pytest.mark.asyncio
async def test_yfinance_fast_info_pence_quote_is_valued_in_pounds():
    """yfinance fast_info 도 .L 종목을 펜스(GBp)로 준다 — 파운드로 나눠 GBP 환산."""
    with patch.object(foreign, "yf_run", AsyncMock(return_value=(557.8, 558.5, "GBp"))), \
         patch.object(foreign.fx, "fx_to_krw", AsyncMock(side_effect=lambda nation, amount: amount * 1800)) as fx:
        quote = await foreign.yfinance_fetch_quote("BP.L")
    assert fx.await_args_list[0].args == ("GBR", pytest.approx(5.578))
    assert quote == {"price": 10040, "change": -13, "change_pct": -0.13,
                     "original_price": pytest.approx(5.578), "original_currency": "GBP"}


@pytest.mark.asyncio
async def test_minor_unit_currency_labels_become_major_currencies():
    from types import SimpleNamespace

    for quoted, major in (("GBp", "GBP"), ("ZAc", "ZAR"), ("ILA", "ILS"), ("usd", "USD")):
        item = foreign._normalize_yahoo_search_quote({"symbol": "X.L", "quoteType": "EQUITY", "currency": quoted})
        assert item["currency"] == major

    async def run_now(fn):
        return fn()

    fake_ticker = SimpleNamespace(fast_info=SimpleNamespace(currency="ZAc"))
    with patch.object(foreign, "yfinance_find_ticker", AsyncMock(return_value="NPN.JO")), \
         patch.object(foreign, "yf_run", new=run_now), \
         patch("yfinance.Ticker", return_value=fake_ticker):
        assert await foreign.detect_currency("NPN.JO") == "ZAR"


@pytest.mark.asyncio
async def test_yfinance_fast_quote_uses_adjacent_daily_close_as_previous_close():
    payload = {
        "rows": [
            {"date": "2026-06-23", "close": 58.58},
            {"date": "2026-06-24", "close": 54.42},
            {"date": "2026-06-25", "close": 55.01},
        ],
        "currency": "USD",
        "meta": {
            "regularMarketPrice": 55.01,
            "chartPreviousClose": 63.69,
        },
    }

    with patch.object(foreign, "fetch_yahoo_chart", new=AsyncMock(return_value=payload)), \
         patch.object(foreign.fx, "fx_rate_for_currency", new=AsyncMock(return_value=1.0)):
        result = await foreign.yfinance_fetch_quote_fast("SIVR")

    assert result["price"] == 55
    assert result["change"] == 1
    assert result["change_pct"] == 1.08
    cached = stock_quotes.stock_to_quote(stock_quotes.stock_from_quote("SIVR", result))
    assert (cached["original_price"], cached["original_currency"]) == (55.01, "USD")
    assert cached["change_pct"] == 1.08


@pytest.mark.asyncio
async def test_yahoo_fallback_keeps_hong_kong_change_negative_when_current_daily_bar_is_missing(monkeypatch):
    payload = {
        "currency": "CNY",
        "meta": {
            "regularMarketPrice": 42.34,
            "regularMarketTime": datetime.fromisoformat("2026-12-01T15:57:56+08:00").timestamp(),
            "exchangeTimezoneName": "Asia/Hong_Kong",
        },
        "rows": [
            {"session_date": "2026-11-27", "close": 42.32},
            {"session_date": "2026-11-30", "close": 42.56},
        ],
    }
    monkeypatch.setattr(foreign, "fetch_yahoo_chart", AsyncMock(return_value=payload))
    monkeypatch.setattr(foreign.fx, "fx_rate_for_currency", AsyncMock(return_value=199.34))
    result = await foreign.yfinance_fetch_quote_fast("83188.HK")
    cached = stock_quotes.stock_to_quote(stock_quotes.stock_from_quote("83188.HK", result))
    assert cached["original_price"] == 42.34
    assert cached["original_previous_close"] == 42.56
    assert cached["reference_date"] == "2026-11-30"
    assert cached["change_pct"] == -0.52


@pytest.mark.asyncio
async def test_yahoo_us_fallback_preserves_price_without_an_expected_previous_close(monkeypatch):
    payload = {
        "currency": "USD",
        "meta": {
            "regularMarketPrice": 299.975,
            "regularMarketTime": datetime.fromisoformat("2026-12-01T16:00:00-05:00").timestamp(),
            "exchangeTimezoneName": "America/New_York",
            "chartPreviousClose": 268.00,
        },
        "rows": [
            {"session_date": "2026-11-27", "close": 274.96},
            {"session_date": "2026-12-01", "close": 299.975},
        ],
    }
    monkeypatch.setattr(foreign, "fetch_yahoo_chart", AsyncMock(return_value=payload))
    monkeypatch.setattr(foreign.fx, "fx_rate_for_currency", AsyncMock(return_value=1328.5))
    result = await foreign.yfinance_fetch_quote_fast("GOOGL")
    cached = stock_quotes.stock_to_quote(stock_quotes.stock_from_quote("GOOGL", result))
    assert cached["price"] == round(299.975 * 1328.5)
    assert cached["reference_session"] == "2026-12-01"
    assert cached["reference_date"] is cached["previous_close"] is cached["change_pct"] is None
    assert await foreign.yfinance_fetch_quote_fast("GOOGL", require_regular_session=True) == {}


@pytest.mark.asyncio
async def test_berkshire_class_b_quote_uses_static_yahoo_ticker():
    fast = AsyncMock(return_value={"price": 12345, "change": 10, "change_pct": 0.1})
    kis = AsyncMock(side_effect=AssertionError("KIS should not run for BRK.B alias"))

    with patch.object(foreign, "yfinance_fetch_quote_fast", new=fast), \
         patch.object(foreign, "kis_fetch_foreign_quote", new=kis):
        result = await foreign.fetch_foreign_quote("BRK.B")

    assert result["price"] == 12345
    fast.assert_awaited_once_with("BRK-B")
    kis.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [True, False])
async def test_foreign_quote_resolves_reuters_suffix_after_direct_quote_fails(held):
    with patch.dict(quote_service.foreign._ticker_map, {}, clear=True), \
         patch.object(quote_service.foreign, "ensure_ticker_map", new=AsyncMock()), \
         patch.object(
             quote_service.foreign,
             "fetch_foreign_quote",
             new=AsyncMock(side_effect=[{}, {"price": 68705, "change_pct": 1.87}]),
         ) as fetch_foreign_quote, \
         patch.object(
             quote_service.foreign,
             "resolve_foreign_reuters",
             new=AsyncMock(return_value="DAX"),
         ) as resolve_foreign_reuters, \
         patch.object(quote_service.foreign, "is_held_code", new=AsyncMock(return_value=held)) as is_held_code, \
         patch.object(quote_service.foreign, "save_ticker", new=AsyncMock()) as save_ticker:
        result = await quote_service.fetch_external_quote_for_stock_service("DAX.O")
        mapped = quote_service.foreign._ticker_map.get("DAX.O")

    assert result == {"price": 68705, "change_pct": 1.87}
    assert [call.args[0] for call in fetch_foreign_quote.await_args_list] == ["DAX.O", "DAX"]
    resolve_foreign_reuters.assert_awaited_once_with("DAX.O")
    is_held_code.assert_awaited_once_with("DAX.O")
    if held:
        # 보유 종목 시세가 매핑 티커로 풀렸다 — ticker_map 에 저장한다.
        save_ticker.assert_awaited_once_with("DAX.O", "DAX")
    else:
        # 아무도 보유하지 않은 코드는 이번 프로세스 메모리에만 매핑을 둔다.
        save_ticker.assert_not_awaited()
        assert mapped == "DAX"


@pytest.mark.asyncio
async def test_asset_quotes_batch_fresh_korean_quotes_force_refresh_without_ws_cache():
    # Bulk source unavailable → falls through to the per-code path.
    with patch.object(
        stock_quotes,
        "get_bulk_quote_snapshots",
        new=AsyncMock(return_value={}),
    ), patch.object(
        portfolio_route,
        "_fetch_quote",
        new=AsyncMock(return_value={"price": 2000}),
    ) as fetch_quote:
        result = await portfolio_route.asset_quotes_batch({
            "codes": ["005930"],
            "fresh": True,
        })

    assert result == {"005930": {"price": 2000}}
    fetch_quote.assert_awaited_once_with(
        "005930",
        force_refresh=True,
        use_ws_cache=False,
    )


@pytest.mark.asyncio
async def test_asset_quotes_batch_uses_bulk_for_korean_codes_without_per_code_calls():
    bulk_quote = {
        "price": 318500,
        "previous_close": 299500,
        "change": 19000,
        "change_pct": 6.34,
        "source": "naver",
        "date": "2026-05-29",
        "fetched_at": "2026-05-29T18:59:15",
    }
    remembered = stock_quotes.Stock(
        code="005930",
        current_price=318500,
        previous_close=299500,
        volume=None,
        created_at=datetime(2026, 5, 29, 18, 59, 15),
        source="naver",
    )
    with patch.object(
        stock_quotes.stock_price,
        "fetch_bulk_quotes_kr",
        new=AsyncMock(return_value={"005930": bulk_quote}),
    ), patch.object(
        stock_quotes,
        "remember_quote",
        return_value=remembered,
    ), patch.object(
        portfolio_route,
        "_fetch_quote",
        new=AsyncMock(),
    ) as fetch_quote:
        result = await portfolio_route.asset_quotes_batch({
            "codes": ["005930"],
            "fresh": True,
        })

    assert result["005930"]["price"] == 318500
    # The bulk fast path must satisfy domestic codes without per-code calls.
    fetch_quote.assert_not_awaited()


@pytest.mark.asyncio
async def test_stream_portfolio_quotes_streams_quote_and_benchmark():
    with patch.object(
        portfolio_route,
        "get_current_user",
        new=AsyncMock(return_value={"google_sub": "u1"}),
    ), patch.object(
        portfolio_repo,
        "get_portfolio",
        new=AsyncMock(return_value=[{"stock_code": "005930"}]),
    ), patch.object(
        portfolio_route,
        "_prefetch_market_types",
        new=AsyncMock(),
    ), patch.object(
        portfolio_route,
        "_fetch_quote",
        new=AsyncMock(return_value={"price": 1000}),
    ), patch.object(
        portfolio_route,
        "_resolve_default_benchmark",
        new=AsyncMock(return_value="IDX_KOSPI"),
    ), patch.object(
        portfolio_route,
        "_fetch_benchmark_quote",
        new=AsyncMock(return_value={"change_pct": 1.2}),
    ):
        response = await portfolio_route.stream_portfolio_quotes(object())
        chunks = []
        async for chunk in response.body_iterator:
            chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)

    body = "".join(chunks)
    assert '"stock_code": "005930"' in body
    assert '"price": 1000' in body
    assert '"benchmark_code": "IDX_KOSPI"' in body
    assert '"change_pct": 1.2' in body
    assert body.endswith('data: {"done": true}\n\n')


@pytest.mark.asyncio
async def test_asset_quotes_batch_fresh_non_korean_quotes_keep_normal_cache_path():
    with patch.object(
        portfolio_route,
        "_fetch_quote",
        new=AsyncMock(return_value={"price": 2000}),
    ) as fetch_quote:
        result = await portfolio_route.asset_quotes_batch({
            "codes": ["AAPL"],
            "fresh": True,
        })

    assert result == {"AAPL": {"price": 2000}}
    fetch_quote.assert_awaited_once_with(
        "AAPL",
        force_refresh=False,
        use_ws_cache=True,
    )


@pytest.mark.asyncio
async def test_asset_quotes_batch_returns_stale_fallback_on_fetch_timeout():
    stock = stock_quotes.Stock(
        code="000660",
        current_price=1786000,
        previous_close=None,
        volume=None,
        created_at=datetime(2026, 5, 28, 9, 1),
    )

    with patch.object(portfolio_route.stock_quotes, "get_stock_cached", return_value=stock), \
         patch.object(stock_quotes, "get_bulk_quote_snapshots", new=AsyncMock(return_value={})), \
         patch.object(
             portfolio_route,
             "_fetch_quote",
             new=AsyncMock(side_effect=asyncio.TimeoutError()),
         ):
        result = await portfolio_route.asset_quotes_batch({
            "codes": ["000660"],
            "fresh": True,
        })

    assert result["000660"]["price"] == 1786000
    assert result["000660"]["_stale"] is True


@pytest.mark.asyncio
async def test_asset_quotes_batch_returns_fallback_for_pending_batch_timeout():
    stock = stock_quotes.Stock(
        code="000660",
        current_price=1786000,
        previous_close=None,
        volume=None,
        created_at=datetime(2026, 5, 28, 9, 1),
    )

    async def slow_fetch(*args, **kwargs):
        await asyncio.sleep(1)
        return {"price": 1}

    with patch.object(portfolio_route.stock_quotes, "get_stock_cached", return_value=stock), \
         patch.object(stock_quotes, "get_bulk_quote_snapshots", new=AsyncMock(return_value={})), \
         patch.object(portfolio_route, "_ASSET_QUOTES_BATCH_TIMEOUT", 0.01), \
         patch.object(portfolio_route, "_fetch_quote", new=slow_fetch):
        result = await portfolio_route.asset_quotes_batch({
            "codes": ["000660"],
            "fresh": True,
        })

    assert result["000660"]["price"] == 1786000
    assert result["000660"]["_stale"] is True


@pytest.mark.asyncio
async def test_force_refreshed_rest_quote_returns_even_when_ws_cache_rank_wins():
    rest_quote = {
        "date": "2026-05-27",
        "price": 70100,
        "previous_close": 69500,
        "change": 600,
        "change_pct": 0.86,
        "source": "rest",
        "fetched_at": "2026-05-27T19:45:00",
    }

    stock = stock_quotes.Stock(
        code="005930",
        current_price=70100,
        previous_close=69500,
        volume=None,
        created_at=datetime(2026, 5, 27, 19, 45),
        source="rest",
    )

    with patch.object(portfolio_route.stock_quotes, "get_stock", new=AsyncMock(return_value=stock)) as get_stock:
        result = await portfolio_route._fetch_quote(
            "005930",
            force_refresh=True,
            use_ws_cache=False,
        )

    assert result["price"] == rest_quote["price"]
    assert result["previous_close"] == rest_quote["previous_close"]
    get_stock.assert_awaited_once_with(
        "005930",
        force_refresh=True,
        use_ws_cache=False,
        max_ws_age_seconds=quote_service.WS_QUOTE_MAX_AGE_SECONDS,
    )


@pytest.mark.asyncio
async def test_force_refreshed_stale_quote_keeps_fresh_cache_value():
    fresh_quote = {
        "date": "2026-05-27",
        "price": 27100,
        "change_pct": -1.63,
        "source": "rest",
        "fetched_at": "2026-05-27T20:01:00",
    }
    stock = stock_quotes.Stock(
        code="000950",
        current_price=27100,
        previous_close=27549,
        volume=None,
        created_at=datetime(2026, 5, 27, 20, 1),
        source="rest",
    )

    with patch.object(portfolio_route.stock_quotes, "get_stock", new=AsyncMock(return_value=stock)):
        result = await portfolio_route._fetch_quote(
            "000950",
            force_refresh=True,
            use_ws_cache=False,
        )

    assert result["price"] == fresh_quote["price"]


@pytest.mark.asyncio
async def test_pseudo_codes_never_reach_foreign_symbol_probing():
    """현금·특수자산 가상 코드는 해외 종목 조회/이름 해석에서 외부 호출 없이 끝난다."""
    probes = {
        "yfinance": AsyncMock(return_value=None),
        "yahoo_chart": AsyncMock(return_value={}),
        "http": AsyncMock(),
        "kis_overseas": AsyncMock(return_value={}),
    }
    with patch.object(foreign, "yf_run", new=probes["yfinance"]), \
         patch.object(foreign.yahoo, "fetch_chart_json", new=probes["yahoo_chart"]), \
         patch.object(foreign, "get_http_client", new=probes["http"]), \
         patch.object(foreign.kis_proxy_client, "get_overseas_quote", new=probes["kis_overseas"]), \
         patch.object(foreign, "ensure_ticker_map", new=AsyncMock()):
        for code in ("CASH_CNY", "CASH_SGD", "KRX_GOLD", "CMA_RP_KRW", "CRYPTO_BTC", "FUTURES_BASE_KRW"):
            assert await foreign.resolve_foreign_reuters(code) == code
            assert await foreign.resolve_foreign_name(code) is None
            assert await foreign.yfinance_find_ticker(code) is None
            assert await foreign.fetch_foreign_quote(code) == {}
            assert await foreign.yfinance_fetch_quote_fast(code) == {}
            assert await foreign.yfinance_fetch_quote(code) == {}
        assert await foreign.fetch_naver_world_stock("CASH_CNY.O") is None
        assert await foreign.resolve_name("CASH_CNY") == "중국 위안"
        assert await foreign.resolve_name("CASH_SGD") is None
        assert await foreign.resolve_name("FUTURES_BASE_KRW") is None
        assert await foreign.detect_currency("CASH_CNY") == "CNY"
        assert await foreign.detect_currency("KRX_GOLD") == "KRW"
        assert await quote_service.fetch_external_quote_for_stock_service("CASH_SGD") == {}
        assert await quote_service.fetch_external_quote_for_stock_service("FUTURES_PNL_KRW") == {"price": 1, "change": 0, "change_pct": 0}
    assert {name: m.await_count for name, m in probes.items() if m.await_count} == {}


@pytest.mark.asyncio
async def test_foreign_yahoo_fallbacks_request_yahoo_symbols_for_reuters_codes():
    chart = AsyncMock(return_value={"rows": [{"date": "2026-09-28", "close": 14.0}, {"date": "2026-09-29", "close": 14.28}],
                                    "currency": "USD", "meta": {}})
    with patch.object(foreign.yahoo, "fetch_close_series", new=chart), \
         patch.object(foreign, "kis_fetch_foreign_quote", new=AsyncMock(return_value={})), \
         patch.object(foreign.fx, "fx_rate_for_currency", new=AsyncMock(return_value=1400.0)):
        # KIS 해외시세가 429 여도 Yahoo 차트 폴백이 GOOGL.O 를 GOOGL 로 조회해 채운다.
        quote = await foreign.fetch_foreign_quote("GOOGL.O")
    assert quote["price"] == round(14.28 * 1400)
    assert chart.await_args.args[0] == "GOOGL"
