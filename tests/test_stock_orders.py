"""NH 국내주식 주문: 호가·시간 규칙, 주문 원장, 외부 주문 API 키, 체결 알림·실시간 호가 전달."""

import asyncio
import json
from datetime import datetime
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from _harness import TempDbMixin, seed_user

from core.app_factory import create_app
from domain import stock_orders as rules
from domain.timeutil import KST
from repositories import account_holdings, accounts, brokers, order_api_keys
from repositories import broker_orders as ledger
from repositories.broker_secrets import BrokerError
from routes import broker_orders as order_routes
from services.brokers import namuh, namuh_orders, notifications, realtime, stock_orders
from services.realtime.hub import Client, QuoteHub

NOW = datetime(2026, 12, 9, 10, 0, tzinfo=KST)


def rest_book(code="005930", price=70000, *, etf=False):
    raw = {"iem_cd": code, "iem_nm": "삼성전자", "stck_prpr": price, "stck_prdy_clpr": 69000, "stck_mxpr": 89700,
           "stck_llam": 48300, "total_askp_rsqn": 1000, "total_bidp_rsqn": 2000, "hoga_bsop_hour": "100000",
           "market_status": "1", "scrt_grp_isnm": "ETF" if etf else "코스피"}
    for i in range(1, 11):
        raw[f"askp{i}"], raw[f"askp_rsqn{i}"] = price + i * 100, i * 10
        raw[f"bidp{i}"], raw[f"bidp_rsqn{i}"] = price - (i - 1) * 100, i * 20
    return raw


def execution(number, *, code="005930", side="현금매수", qty=10, price=70000.0, filled=0, remaining=None, original=0):
    return {"itg_orr_no": number, "org_itg_orr_no": original, "iem_cd": code, "iem_nm": "삼성전자", "sby_dit_cd_nm": side,
            "nmn_pr_tp_cd_nm": "보통", "orr_qty": qty, "orr_pr": price, "tot_cns_qty": filled, "cns_avg_uit_pr": price if filled else 0,
            "ny_cns_qty": qty - filled if remaining is None else remaining, "can_qty": 0, "orr_mdi": "MTS",
            "orr_rjt_rsn_cd_nm": "", "rmt_mkt_cd": "KRX"}


class FakeNH:
    def __init__(self):
        self.book = rest_book()
        self.executions, self.orders, self.plan, self.quotes = [], [], [], []
        self.next_no = 5000
        self.nxt = {"005930"}  # NXT 거래 종목. 나머지는 NXT 시세 조회가 오류다(실제 NH 동작).

    async def pages(self, user, cid, path, body, environment="live", *, until=None):
        assert path in namuh.READ_PATHS
        if path == stock_orders.BOOK:
            self.quotes.append((body["market_cd"], body["iem_cd"]))
            if body["market_cd"] == "NXT" and body["iem_cd"] not in self.nxt:
                raise BrokerError("나무에서 조회를 처리하지 못했습니다.")
            return [{"Output_0": {**self.book, "iem_cd": body["iem_cd"], "iem_nm": "*삼성전자", "market_status": body["market_cd"]}}]
        if path == stock_orders.EXECUTIONS:
            return [{"Output_0": [dict(row) for row in self.executions]}]
        if path == stock_orders.SELLABLE:
            return [{"Output_0": {"sll_pbl_qty": 7.0, "bnc_qty": 10}}]
        if path == stock_orders.BUYABLE:
            return [{"Output_0": {"csh_orr_pbl_qty": 12, "csh_orr_pbl_amt": 840000}}]
        raise AssertionError(path)

    async def submit(self, user, cid, environment, path, body):
        assert path in namuh_orders.ORDER_PATHS
        self.orders.append((path, dict(body)))
        spec = self.plan.pop(0) if self.plan else {}
        if isinstance(spec, Exception):
            if spec.args and spec.args[-1] == "recorded":
                self.next_no += 1
                self.executions.append({**execution(self.next_no, side="현금매수" if path.endswith("cashBuy") else "현금매도",
                                                   qty=body["orr_qty"], price=float(body.get("orr_pr", 0))),
                                        "rmt_mkt_cd": body.get("rmt_mkt_cd", "KRX")})
            raise spec
        self.next_no += 1
        children = [str(9000 + self.next_no)] if body.get("rmt_mkt_cd") == "SOR" else []
        return {"order_no": str(self.next_no), "children": children, "code": "00000", "message": "주문이 정상 처리되었습니다."}


# ---- 순수 규칙 ---------------------------------------------------------------

def test_tick_sizes_and_price_checks():
    assert [rules.tick_size(p) for p in (1999, 2000, 4999, 5000, 19990, 20000, 49950, 50000, 199900, 200000, 499500, 500000)] == \
        [1, 5, 5, 10, 10, 50, 50, 100, 100, 500, 500, 1000]
    assert rules.tick_size(10000, etf=True) == 5 and rules.tick_size(1500, etf=True) == 1
    assert rules.on_tick(70100) and not rules.on_tick(70150) and not rules.on_tick(70100.5)
    book = rules.book_from_rest(rest_book(), "005930")
    assert rules.price_error(70100, book) is None
    assert "상한가" in rules.price_error(90000, book)
    assert "하한가" in rules.price_error(48000, book)
    assert "호가단위" in rules.price_error(70150, book)
    assert rules.order_amount(10, None, book, "buy") == 897000  # 시장가 매수는 상한가로 추정
    assert rules.order_amount(10, None, book, "sell") == 700000


def test_session_window_and_holidays():
    at = lambda h, m: datetime(2026, 12, 9, h, m, tzinfo=KST)  # noqa: E731
    assert rules.session_error(at(8, 29), trading_day=True)
    assert rules.session_error(at(8, 30), trading_day=True) is None
    assert rules.session_error(at(15, 29), trading_day=True) is None
    assert rules.session_error(at(15, 30), trading_day=True)
    assert "휴장" in rules.session_error(at(10, 0), trading_day=False)


def test_venue_plan_picks_nxt_outside_regular_hours_sor_inside_and_krx_for_auctions():
    at = lambda h, m, s=0: datetime(2026, 12, 9, h, m, s, tzinfo=KST)  # noqa: E731
    plan = lambda when, listed=True, day=True: rules.venue_plan(when, trading_day=day, nxt_listed=listed)  # noqa: E731
    cases = [((7, 59), None, None), ((8, 0), "NXT", None), ((8, 40), "NXT", "KRX"), ((8, 55), "KRX", "KRX"),
             ((9, 0), "SOR", "KRX"), ((10, 0), "SOR", "KRX"), ((15, 20), "KRX", "KRX"), ((15, 30), "NXT", None),
             ((19, 59), "NXT", None), ((20, 0), None, None)]
    for clock, listed, unlisted in cases:
        assert (plan(at(*clock))["default"], plan(at(*clock), listed=False)["default"]) == (listed, unlisted), clock
    after = plan(at(16, 0))["venues"]
    assert (after["NXT"]["open"], after["NXT"]["limit_only"], after["NXT"]["session"]) == (True, True, "애프터마켓")
    assert after["KRX"]["open"] is False and after["SOR"]["open"] is False
    assert plan(at(10, 0))["venues"]["NXT"]["limit_only"] is False
    assert plan(at(10, 0), listed=False)["venues"]["NXT"]["listed"] is False
    assert plan(at(10, 0), day=False)["default"] is None
    assert "휴장" in rules.closed_message(plan(at(10, 0), day=False))
    assert "NXT 08:00~08:50" in rules.closed_message(plan(at(21, 0)))
    assert "NXT" not in rules.closed_message(plan(at(21, 0), listed=False))
    # NXT 메인마켓은 09:00:30에 연다. 그 전 30초는 SOR·KRX만.
    assert plan(at(9, 0, 10))["venues"]["NXT"]["open"] is False and plan(at(9, 0, 30))["venues"]["NXT"]["open"] is True


def test_session_errors_by_venue_and_order_type():
    at = lambda h, m: datetime(2026, 12, 9, h, m, tzinfo=KST)  # noqa: E731
    assert rules.session_error(at(16, 0), trading_day=True, venue="NXT") is None
    assert "지정가" in rules.session_error(at(16, 0), trading_day=True, venue="NXT", order_type="market")
    assert rules.session_error(at(10, 0), trading_day=True, venue="NXT", order_type="market") is None
    assert "KRX 주문 접수 시간(08:30~15:30)" in rules.session_error(at(16, 0), trading_day=True, venue="KRX")
    assert "통합(SOR) 주문 접수 시간(09:00~15:20)" in rules.session_error(at(15, 25), trading_day=True, venue="SOR")
    assert "NXT에서 거래하지 않는" in rules.session_error(at(10, 0), trading_day=True, venue="SOR", nxt_listed=False)
    assert "SOR·KRX·NXT" in rules.session_error(at(10, 0), trading_day=True, venue="ECN")


def test_books_are_sorted_by_price_from_rest_and_ws():
    book = rules.book_from_rest(rest_book(), "005930")
    assert book["asks"][0] == [70100.0, 10.0] and book["asks"][-1] == [71000.0, 100.0]
    assert book["bids"][0] == [70000.0, 20.0] and book["bids"][-1] == [69100.0, 200.0]
    assert (book["upper"], book["lower"], book["etf"], book["book_time"]) == (89700, 48300, False, "10:00:00")
    assert rules.book_from_rest(rest_book(etf=True), "069500")["etf"] is True
    ws = {"code": "005930", "hotime": "100001", "offer": "70100", "bid": "70000", "offerrem": "5", "bidrem": "6",
          "P_offer": "70200", "P_bid": "69900", "P_offerrem": "7", "P_bidrem": "8", "S10_offer": "71000", "S10_offerrem": "9",
          "T_offerrem": "100", "T_bidrem": "200"}
    tick = rules.book_from_ws(ws)
    assert tick["asks"] == [[70100.0, 5.0], [70200.0, 7.0], [71000.0, 9.0]]
    assert tick["bids"] == [[70000.0, 6.0], [69900.0, 8.0]]
    assert (tick["total_ask"], tick["book_time"]) == (100.0, "10:00:01")
    assert rules.book_from_ws({"code": "bad"}) is None


@pytest.mark.parametrize(("raw", "expected"), [
    ({"wghn_avrg_prc": "70,025.50", "acml_vol": "1,234", "acml_tr_pbmn": "80,000,000",
      "vi_antc_mxpr": "73,000", "vi_antc_llam": "66,500", "mrkt_alrm_code": " 2 ",
      "short_over_code": " 3 ", "sltr_yn": "Y", "invt_epmd_yn": "Y"},
     (70025.5, 1234.0, 80000000.0, 73000.0, 66500.0, "2", "3", True, True)),
    ({"wghn_avrg_prc": "0", "acml_vol": "0", "acml_tr_pbmn": "0", "vi_antc_mxpr": "nan",
      "vi_antc_llam": 0, "mrkt_alrm_code": "  ", "short_over_code": 0, "sltr_yn": "N", "invt_epmd_yn": "N"},
     (None, 0.0, 0.0, None, None, None, "0", False, False)),
    ({}, (None, None, None, None, None, None, None, False, False)),
])
def test_rest_book_exposes_sliced_order_market_fields(raw, expected):
    book = rules.book_from_rest(raw, "005930")
    keys = ("vwap", "volume", "trade_value", "vi_up", "vi_down", "alert_code", "overheat_code", "liquidation", "caution")
    assert tuple(book[key] for key in keys) == expected


def test_fill_notices_need_quantity_and_price_and_never_guess_side():
    body = {"accountno": "12345678901", "orderno": "0005001", "issuecd": "A005930", "issue_nm": "삼성전자", "slbygb": "2",
            "concgty": "3", "concprc": "70100", "conctime": "100512"}
    assert rules.fill_from_notice(body) == {"code": "005930", "name": "삼성전자", "side": "buy", "quantity": 3.0,
                                            "price": 70100.0, "time": "10:05:12", "order_no": "5001", "market": None}
    # SOR 주문은 요청 시장이 SOR, 실제 체결 시장은 전송 시장(snd_mkt_cd)이다.
    assert rules.fill_from_notice({**body, "rmt_mkt_cd": "SOR", "snd_mkt_cd": "NXT", "issue_nm": "*삼성전자"})["market"] == "NXT"
    assert rules.fill_from_notice({**body, "rmt_mkt_cd": "KRX"})["market"] == "KRX"
    assert rules.fill_from_notice({**body, "issue_nm": "*삼성전자"})["name"] == "삼성전자"
    assert rules.fill_from_notice({**body, "slbygb": "1"})["side"] == "sell"
    assert rules.fill_from_notice({**body, "slbygb": "X"})["side"] is None
    assert rules.fill_from_notice({**body, "concgty": "0"}) is None  # 접수·확인 통보
    assert rules.fill_from_notice({**body, "concprc": ""}) is None
    assert rules.fill_from_notice({**body, "issuecd": "KAC96C000"})["code"] == "KAC96C000"


# ---- 서비스 ------------------------------------------------------------------

class StockOrderBase(TempDbMixin):
    async def seed(self):
        await seed_user()
        await seed_user("u2", "other@example.com", "Other")
        await account_holdings.ensure("u1")
        self.aid = (await accounts.create_account("u1", name="NH"))["account_id"]
        self.cid = await brokers.store_credential("u1", "test-stock-key", "test-stock-secret")
        await brokers.link_account("u1", self.aid, self.cid, "12345678901", "live", product="stocks")
        self.fake = FakeNH()
        stock_orders._books.clear()
        stock_orders._executions.clear()
        order_routes._key_calls.clear()
        self.patchers = [patch.object(namuh, "pages", AsyncMock(side_effect=self.fake.pages)),
                         patch.object(namuh_orders, "submit", AsyncMock(side_effect=self.fake.submit)),
                         patch.object(stock_orders, "now_kst", lambda: NOW)]
        for patcher in self.patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

    def request(self, **changes):
        return {"code": "005930", "side": "buy", "order_type": "limit", "quantity": 10, "price": 70100.0,
                "environment": "live", "client_order_id": None, **changes}


class StockOrderTests(StockOrderBase):
    async def test_limit_buy_sends_krx_cash_order_after_writing_ledger(self):
        result = await stock_orders.place("u1", self.aid, self.request(venue="KRX"))
        path, body = self.fake.orders[0]
        self.assertEqual(path, namuh_orders.STOCK_BUY)
        self.assertEqual(body, {"act_no": "12345678901", "iem_cd": "005930", "orr_qty": 10, "nmn_pr_tp_cd": "01",
                                "orr_cnd_dit_cd": "00", "ssl_nmn_pr_dit_cd": "00", "rmt_mkt_cd": "KRX", "sor_mkt_sli_yn": "N",
                                "orr_pr": 70100})
        self.assertIsInstance(body["orr_pr"], int)
        self.assertEqual((result["state"], result["broker_order_no"], result["source"], result["stock_name"], result["venue"]),
                         ("accepted", "5001", "hub", "삼성전자", "KRX"))
        self.assertEqual(self.fake.quotes[-1], ("KRX", "005930"))  # 가격 검사는 주문 시장의 호가로

    async def test_default_venue_is_sor_in_regular_hours_and_nxt_after_hours(self):
        result = await stock_orders.place("u1", self.aid, self.request())
        self.assertEqual((self.fake.orders[-1][1]["rmt_mkt_cd"], self.fake.orders[-1][1]["sor_mkt_sli_yn"], result["venue"]),
                         ("SOR", "N", "SOR"))
        self.assertEqual(self.fake.quotes[-1], ("UNT", "005930"))  # SOR은 통합 호가로 검사
        [row] = await ledger.for_day("u1", self.aid, "20261209")
        self.assertEqual((row["broker_order_no"], row["child_order_nos"]), ("5001", "14001"))
        with patch.object(stock_orders, "now_kst", lambda: datetime(2026, 12, 9, 16, 0, tzinfo=KST)):
            after = await stock_orders.place("u1", self.aid, self.request(price=70200.0))
            with self.assertRaisesRegex(BrokerError, "지정가"):
                await stock_orders.place("u1", self.aid, self.request(order_type="market", price=None))
            with self.assertRaisesRegex(BrokerError, "KRX 주문 접수 시간"):
                await stock_orders.place("u1", self.aid, self.request(venue="KRX"))
        self.assertEqual((self.fake.orders[-1][1]["rmt_mkt_cd"], after["venue"], len(self.fake.orders)), ("NXT", "NXT", 2))

    async def test_stocks_not_on_nxt_use_krx_only(self):
        self.fake.book = rest_book("069500", etf=True)
        book = await stock_orders.book("u1", self.aid, "069500")
        self.assertEqual((book["venue"], book["venues"]["nxt_listed"], book["venues"]["venues"]["SOR"]["listed"]),
                         ("KRX", False, False))
        with self.assertRaisesRegex(BrokerError, "NXT에서 거래하지 않는"):
            await stock_orders.book("u1", self.aid, "069500", venue="NXT")
        with self.assertRaisesRegex(BrokerError, "NXT에서 거래하지 않는"):
            await stock_orders.place("u1", self.aid, self.request(code="069500", price=70100.0, venue="SOR"))
        result = await stock_orders.place("u1", self.aid, self.request(code="069500", price=70100.0))
        self.assertEqual((result["venue"], self.fake.orders[-1][1]["rmt_mkt_cd"]), ("KRX", "KRX"))
        with patch.object(stock_orders, "now_kst", lambda: datetime(2026, 12, 9, 16, 0, tzinfo=KST)), \
             self.assertRaisesRegex(BrokerError, "주문 접수 시간이 아닙니다"):
            await stock_orders.place("u1", self.aid, self.request(code="069500", price=70100.0))
        # NXT 여부는 캐시한다 — 같은 종목의 NXT 조회는 한 번.
        self.assertEqual(self.fake.quotes.count(("NXT", "069500")), 1)

    async def test_book_uses_the_requested_venue_market(self):
        for venue, market in (("SOR", "UNT"), ("KRX", "KRX"), ("NXT", "NXT")):
            book = await stock_orders.book("u1", self.aid, "005930", venue=venue, force=True)
            self.assertEqual((book["venue"], book["market_status"], book["name"]), (venue, market, "삼성전자"))
        self.assertEqual((await stock_orders.book("u1", self.aid, "005930"))["venue"], "SOR")  # 10:00 기본

    async def test_sor_child_numbers_link_fills_and_listing_to_the_hub_order(self):
        placed = await stock_orders.place("u1", self.aid, self.request(venue="SOR"))
        notice = {"orderno": "14001", "issuecd": "005930", "issue_nm": "*삼성전자", "slbygb": "2", "concgty": "1",
                  "concprc": "70100", "conctime": "100100", "rmt_mkt_cd": "SOR", "snd_mkt_cd": "NXT"}
        event = await stock_orders.fill_event("u1", self.aid, "live", notice)
        self.assertEqual((event["origin"], event["market"], event["name"]), ("hub", "NXT", "삼성전자"))
        self.fake.executions = [{**execution(14001, filled=1), "rmt_mkt_cd": "SOR"}]
        [row] = (await stock_orders.today("u1", self.aid, force=True))["orders"]
        self.assertEqual((row["source"], row["order_id"], row["market"]), ("hub", placed["order_id"], "SOR"))

    async def test_market_sell_has_no_price(self):
        result = await stock_orders.place("u1", self.aid, self.request(side="sell", order_type="market", price=None))
        path, body = self.fake.orders[0]
        self.assertEqual((path, body["nmn_pr_tp_cd"]), (namuh_orders.STOCK_SELL, "05"))
        self.assertNotIn("orr_pr", body)
        self.assertEqual(result["state"], "accepted")

    async def test_guards_reject_before_any_ledger_row_or_order(self):
        cases = [(self.request(price=70150.0), "호가단위"), (self.request(price=90000.0), "상한가"),
                 (self.request(environment="mock"), "투자 환경"), (self.request(code="ABC"), "종목코드")]
        for request, message in cases:
            with self.subTest(message=message), self.assertRaisesRegex(BrokerError, message):
                await stock_orders.place("u1", self.aid, request)
        with patch.object(stock_orders, "now_kst", lambda: datetime(2026, 12, 9, 20, 1, tzinfo=KST)), \
             self.assertRaisesRegex(BrokerError, "주문 접수 시간이 아닙니다"):
            await stock_orders.place("u1", self.aid, self.request())
        with patch.object(stock_orders, "now_kst", lambda: datetime(2026, 12, 12, 10, 0, tzinfo=KST)), \
             self.assertRaisesRegex(BrokerError, "휴장"):
            await stock_orders.place("u1", self.aid, self.request())  # 토요일
        self.assertEqual(self.fake.orders, [])
        self.assertEqual(await ledger.for_day("u1", self.aid, "20261209"), [])

    async def test_only_nh_stock_accounts_can_order(self):
        other = (await accounts.create_account("u1", name="NH 선물"))["account_id"]
        await brokers.link_account("u1", other, self.cid, "12345678902", "live", product="krfuture")
        with self.assertRaisesRegex(BrokerError, "NH 주식"):
            await stock_orders.place("u1", other, self.request())
        with self.assertRaises(BrokerError):
            await stock_orders.place("u2", self.aid, self.request())
        self.assertEqual([row["account_id"] for row in await stock_orders.eligible_accounts("u1")], [self.aid])

    async def test_rejection_is_recorded_and_raised(self):
        self.fake.plan.append(BrokerError("NH가 주문을 거절했습니다: 주문가능금액 부족"))
        with self.assertRaisesRegex(BrokerError, "주문가능금액"):
            await stock_orders.place("u1", self.aid, self.request())
        [row] = await ledger.for_day("u1", self.aid, "20261209")
        self.assertEqual((row["state"], row["broker_order_no"]), ("rejected", None))

    async def test_lost_response_is_reconciled_once_and_never_resent(self):
        self.fake.plan.append(namuh_orders.OrderOutcomeUnknown("응답 유실", "recorded"))
        result = await stock_orders.place("u1", self.aid, self.request())
        self.assertEqual(len(self.fake.orders), 1)
        self.assertEqual((result["state"], result["broker_order_no"]), ("accepted", "5001"))
        # 같은 조건(시장 포함)의 미연결 주문이 둘이면 연결하지 않는다. 다른 시장의 주문은 후보가 아니다.
        self.fake.executions.append({**execution(4990, price=70100.0), "rmt_mkt_cd": "SOR"})
        self.fake.plan.append(namuh_orders.OrderOutcomeUnknown("응답 유실", "recorded"))
        result = await stock_orders.place("u1", self.aid, self.request())
        self.assertEqual((result["state"], result["broker_order_no"]), ("unknown", None))
        self.assertEqual(len(self.fake.orders), 2)

    async def test_today_merges_external_orders_and_cancel_targets_remaining(self):
        placed = await stock_orders.place("u1", self.aid, self.request())
        self.fake.executions = [execution(5001, filled=4), execution(4100, side="현금매도", qty=5, price=71000.0, filled=5)]
        listing = await stock_orders.today("u1", self.aid, force=True)
        by_no = {row["order_no"]: row for row in listing["orders"]}
        self.assertEqual((by_no["5001"]["source"], by_no["5001"]["order_id"], by_no["5001"]["remaining"]),
                         ("hub", placed["order_id"], 6))
        self.assertEqual((by_no["4100"]["source"], by_no["4100"]["side"], by_no["4100"]["media"]), ("external", "sell", "MTS"))
        result = await stock_orders.cancel("u1", self.aid, "5001")
        path, body = self.fake.orders[-1]
        self.assertEqual((path, body), (namuh_orders.STOCK_CANCEL, {"act_no": "12345678901", "org_mkt_orr_no": 5001,
                                                                     "all_pat_dit_cd": "1", "iem_cd": "005930"}))
        self.assertEqual(result["order_no"], "5001")
        with self.assertRaisesRegex(BrokerError, "미체결"):
            await stock_orders.cancel("u1", self.aid, "4100")

    async def test_capacity_and_book(self):
        self.assertEqual(await stock_orders.capacity("u1", self.aid, "005930", "sell", None), {"side": "sell", "quantity": 7, "held": 10})
        self.assertEqual((await stock_orders.capacity("u1", self.aid, "005930", "buy", 70100))["quantity"], 12)
        book = await stock_orders.book("u1", self.aid, "005930")
        self.assertEqual((book["tick"], book["asks"][0][0], book["source"]), (100, 70100.0, "rest"))

    async def test_fill_event_labels_hub_and_external_trades(self):
        await stock_orders.place("u1", self.aid, self.request())
        notice = {"accountno": "12345678901", "orderno": "5001", "issuecd": "005930", "issue_nm": "삼성전자", "slbygb": "2",
                  "concgty": "2", "concprc": "70100", "conctime": "100100"}
        event = await stock_orders.fill_event("u1", self.aid, "live", notice)
        self.assertEqual((event["type"], event["origin"], event["account_name"], event["quantity"], event["side"]),
                         ("fill", "hub", "NH", 2.0, "buy"))
        self.assertNotIn("accountno", event)
        # 우리가 낸 주문은 원장의 매매 방향이 정본 — 통보 코드가 다르거나 모르는 값이어도 원장을 따르고 기록한다.
        with self.assertLogs("services.brokers.stock_orders", "INFO") as logs:
            for code in ("1", "S"):
                self.assertEqual((await stock_orders.fill_event("u1", self.aid, "live", {**notice, "slbygb": code}))["side"], "buy")
        self.assertIn("'1' → sell, 원장 buy", logs.output[0])
        self.assertNotIn("12345678901", "".join(logs.output))
        external = await stock_orders.fill_event("u1", self.aid, "live", {**notice, "orderno": "777"})
        self.assertEqual(external["origin"], "external")
        self.assertEqual((await stock_orders.fill_event("u1", self.aid, "live", {**notice, "orderno": "777", "slbygb": "1"}))["side"], "sell")
        self.assertNotEqual(event["id"], external["id"])
        self.assertIsNone(await stock_orders.fill_event("u1", self.aid, "live", {**notice, "concgty": "0"}))


class OrderApiTests(StockOrderBase):
    async def _client(self):
        return httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(), raise_app_exceptions=False), base_url="http://test")

    async def _key(self, **changes):
        options = {"name": "quant", "max_order_amount": 1_000_000, "daily_order_limit": 2, **changes}
        return await order_api_keys.create("u1", self.aid, **options)

    async def test_session_required_and_settings_default_on(self):
        async with await self._client() as client:
            with patch("core.deps.get_current_user", AsyncMock(return_value=None)):
                self.assertEqual((await client.get("/api/orders/accounts")).status_code, 401)
                self.assertEqual((await client.post("/api/orders", json=self.request())).status_code, 401)
            with patch("core.deps.get_current_user", AsyncMock(return_value={"google_sub": "u1"})):
                self.assertEqual(
                    (await client.get("/api/orders/notify-settings")).json(),
                    {"popup": True, "sound": True, "external": True, "suggest": True},
                )
                changed = await client.put("/api/orders/notify-settings", json={"sound": False}, headers={"X-Requested-With": "fetch"})
                self.assertEqual(changed.json(), {"popup": True, "sound": False, "external": True, "suggest": True})
                suggest_off = await client.put("/api/orders/notify-settings", json={"suggest": False}, headers={"X-Requested-With": "fetch"})
                self.assertEqual(suggest_off.json(), {"popup": True, "sound": False, "external": True, "suggest": False})
                self.assertFalse((await client.get("/api/orders/notify-settings")).json()["suggest"])
                suggest_on = await client.put("/api/orders/notify-settings", json={"suggest": True}, headers={"X-Requested-With": "fetch"})
                self.assertTrue(suggest_on.json()["suggest"])
                missing_env = await client.post("/api/orders", json={**self.request(), "environment": None}, headers={"X-Requested-With": "fetch"})
                self.assertEqual(missing_env.status_code, 422)
                placed = await client.post("/api/orders", json={**self.request(), "account_id": self.aid}, headers={"X-Requested-With": "fetch"})
        self.assertEqual(placed.status_code, 200, placed.text)
        self.assertEqual(placed.json()["source"], "hub")

    async def test_api_key_is_scoped_limited_idempotent_and_shown_once(self):
        key = await self._key()
        self.assertTrue(key["key"].startswith("vio_"))
        listed = await order_api_keys.list_for("u1")
        self.assertNotIn("key", listed[0])
        self.assertNotIn(key["key"], json.dumps(listed))
        headers = {"Authorization": "Bearer " + key["key"]}
        body = {"code": "005930", "side": "buy", "quantity": 10, "price": 70100, "client_order_id": "sig-1"}
        async with await self._client() as client:
            first = await client.post("/api/orders", json=body, headers=headers)
            self.assertEqual(first.status_code, 200, first.text)
            self.assertEqual(first.json()["source"], f"api:{key['key_id']}")
            order_routes._key_calls.clear()
            replay = await client.post("/api/orders", json=body, headers=headers)
            self.assertTrue(replay.json()["replayed"])
            self.assertEqual(len(self.fake.orders), 1)  # 같은 client_order_id는 다시 보내지 않는다.
            throttled = await client.post("/api/orders", json={**body, "client_order_id": "sig-2"}, headers=headers)
            self.assertEqual(throttled.status_code, 429)
            order_routes._key_calls.clear()
            too_big = await client.post("/api/orders", json={**body, "quantity": 20, "client_order_id": "sig-3"}, headers=headers)
            self.assertEqual(too_big.status_code, 403)
            self.assertIn("주문당 한도", too_big.json()["detail"])
            order_routes._key_calls.clear()
            await client.post("/api/orders", json={**body, "client_order_id": "sig-4"}, headers=headers)
            order_routes._key_calls.clear()
            over_daily = await client.post("/api/orders", json={**body, "client_order_id": "sig-5"}, headers=headers)
            self.assertEqual(over_daily.status_code, 403)
            self.assertIn("하루 주문 한도", over_daily.json()["detail"])
            other = await client.get("/api/orders", params={"account_id": "acc-other"}, headers=headers)
            self.assertEqual(other.status_code, 403)
            mine = await client.get("/api/orders/accounts", headers=headers)
            self.assertEqual([row["account_id"] for row in mine.json()], [self.aid])
            # 키는 세션 전용 관리 API를 쓸 수 없다.
            with patch("core.deps.get_current_user", AsyncMock(return_value=None)):
                self.assertEqual((await client.get("/api/orders/keys", headers=headers)).status_code, 401)
            await order_api_keys.revoke("u1", key["key_id"])
            revoked = await client.get("/api/orders/accounts", headers=headers)
            self.assertEqual(revoked.status_code, 401)
            bad = await client.get("/api/orders/accounts", headers={"Authorization": "Bearer nope"})
            self.assertEqual(bad.status_code, 401)

    async def test_api_key_cancels_only_its_own_orders(self):
        key = await self._key(daily_order_limit=10)
        headers = {"Authorization": "Bearer " + key["key"]}
        await stock_orders.place("u1", self.aid, self.request())  # 화면 주문 5001
        async with await self._client() as client:
            mine = await client.post("/api/orders", json={"code": "005930", "side": "buy", "quantity": 1, "price": 70100}, headers=headers)
            self.fake.executions = [execution(5001), execution(int(mine.json()["broker_order_no"]), qty=1)]
            order_routes._key_calls.clear()
            denied = await client.post("/api/orders/5001/cancel", json={}, headers=headers)
            self.assertEqual(denied.status_code, 403)
            order_routes._key_calls.clear()
            allowed = await client.post(f"/api/orders/{mine.json()['broker_order_no']}/cancel", json={}, headers=headers)
            self.assertEqual(allowed.status_code, 200, allowed.text)

    async def test_key_creation_requires_session_and_nh_stock_account(self):
        async with await self._client() as client:
            with patch("core.deps.get_current_user", AsyncMock(return_value={"google_sub": "u1"})):
                created = await client.post("/api/orders/keys", json={"account_id": self.aid, "name": "bot", "max_order_amount": 500000},
                                            headers={"X-Requested-With": "fetch"})
                listed = await client.get("/api/orders/keys")
                revoked = await client.delete(f"/api/orders/keys/{created.json()['key_id']}", headers={"X-Requested-With": "fetch"})
            with patch("core.deps.get_current_user", AsyncMock(return_value={"google_sub": "u2"})):
                foreign = await client.post("/api/orders/keys", json={"account_id": self.aid, "name": "x", "max_order_amount": 500000},
                                            headers={"X-Requested-With": "fetch"})
        self.assertEqual(created.status_code, 200, created.text)
        self.assertTrue(created.json()["key"].startswith("vio_"))
        self.assertEqual([row["key_id"] for row in listed.json()], [created.json()["key_id"]])
        self.assertNotIn("key", listed.json()[0])
        self.assertEqual(revoked.status_code, 200)
        self.assertEqual(foreign.status_code, 400)


# ---- 실시간 전달 ---------------------------------------------------------------

def test_hub_delivers_private_events_without_coalescing_fills():
    hub = QuoteHub()
    mine, other = Client("u1"), Client("u2")
    hub.clients.update({mine, other})
    hub.notify("u1", {"type": "fill", "id": "a", "code": "005930"})
    hub.notify("u1", {"type": "fill", "id": "b", "code": "005930"})
    hub.notify("u1", {"type": "orderbook", "code": "005930", "asks": [], "bids": []})
    assert [key for key in mine.pending] == [("fill", "a"), ("fill", "b")]  # 호가는 창을 연 브라우저에만
    assert other.pending == {}
    hub.watch_book(mine, "cid", "005930")
    hub.notify("u1", {"type": "orderbook", "code": "005930", "asks": [[1, 1]], "bids": []})
    hub.notify("u1", {"type": "orderbook", "code": "005930", "asks": [[2, 1]], "bids": []})
    assert mine.pending[("orderbook", "005930")]["asks"] == [[2, 1]]
    assert hub.book_codes("cid") == {("005930", "KRX")} and hub.book_codes("other") == set()
    # 시장을 바꾸면 이전 시장 호가는 버리고 새 시장 호가만 받는다.
    hub.watch_book(mine, "cid", "005930", "NXT")
    assert ("orderbook", "005930") not in mine.pending
    hub.notify("u1", {"type": "orderbook", "code": "005930", "venue": "KRX", "asks": [[3, 1]], "bids": []})
    assert ("orderbook", "005930") not in mine.pending
    hub.notify("u1", {"type": "orderbook", "code": "005930", "venue": "NXT", "asks": [[4, 1]], "bids": []})
    assert mine.pending[("orderbook", "005930")]["asks"] == [[4, 1]]
    assert hub.book_codes("cid") == {("005930", "NXT")}
    hub.subscribe(mine, {})
    assert ("fill", "a") in mine.pending  # 시세 구독 변경이 체결 알림을 지우지 않는다.
    hub.watch_book(mine, None, None)
    assert hub.book_codes("cid") == set()


@pytest.mark.asyncio
async def test_nh_socket_publishes_fills_and_streams_requested_order_book():
    sent, events = [], []
    ready = asyncio.Event()
    hub = QuoteHub()
    viewer = Client("owner")
    hub.clients.add(viewer)
    hub.watch_book(viewer, "cid-fill", "005930")

    class Socket:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def send(self, value):
            body = json.loads(value)
            sent.append((body["header"]["tr_type"], body["body"]["tr_cd"], body["body"]["tr_key"]))
            if body["body"]["tr_cd"] == "ob":
                ready.set()

        async def __aiter__(self):
            await asyncio.wait_for(ready.wait(), 5)
            yield json.dumps({"header": {"tr_cd": "ob", "tr_type": "1", "rsp_cd": "00000"}, "body": {"tr_key": ["005930"]}})
            yield json.dumps({"header": {"tr_cd": "ob", "tr_key": "005930"},
                              "body": {"code": "005930", "hotime": "100001", "offer": "70100", "offerrem": "5", "bid": "70000", "bidrem": "4"}})
            yield json.dumps({"header": {"tr_cd": "d2"}, "body": {"accountno": "12345678901", "orderno": "9", "issuecd": "005930",
                                                                  "issue_nm": "삼성전자", "slbygb": "1", "concgty": "1", "concprc": "70100",
                                                                  "conctime": "100002"}})
            raise asyncio.CancelledError

    async def fill_event(user, aid, environment, body):
        events.append((user, aid, environment))
        return {"type": "fill", "id": "f1", "code": body["issuecd"]}

    with patch.object(realtime.namuh, "token", AsyncMock(return_value="token")), \
         patch.object(realtime.websockets, "connect", return_value=Socket()), \
         patch.object(realtime, "_hub", lambda: hub), \
         patch.object(realtime.stock_orders, "fill_event", side_effect=fill_event), \
         patch.object(notifications, "account_for_message", AsyncMock(return_value="account")):
        with pytest.raises(asyncio.CancelledError):
            await realtime.stream("owner", "cid-fill", [], "live", notice_channels=("d2",), changed=lambda aid: None)
    assert ("1", "ob", "005930") in sent and ("2", "ob", "005930") in sent  # 연결 종료 때 반납한다.
    assert events == [("owner", "account", "live")]
    assert viewer.pending[("orderbook", "005930")]["asks"] == [[70100.0, 5.0]]
    assert viewer.pending[("fill", "f1")]["code"] == "005930"
    assert viewer.pending["orderbook_status"]["state"] == "live"
    notifications._states.clear()


@pytest.mark.asyncio
async def test_rejected_order_book_is_reported_and_not_retried_on_that_socket():
    sent = []
    ready = asyncio.Event()
    hub = QuoteHub()
    viewer = Client("owner")
    hub.clients.add(viewer)
    hub.watch_book(viewer, "cid-reject", "005930")

    class Socket:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def send(self, value):
            body = json.loads(value)
            sent.append((body["header"]["tr_type"], body["body"]["tr_cd"]))
            if body["body"]["tr_cd"] == "ob":
                ready.set()

        async def __aiter__(self):
            await asyncio.wait_for(ready.wait(), 5)
            yield json.dumps({"header": {"tr_cd": "ob", "tr_type": "1", "rsp_cd": "WSS10010"}, "body": {}})
            await asyncio.sleep(1.2)
            raise asyncio.CancelledError

    with patch.object(realtime.namuh, "token", AsyncMock(return_value="token")), \
         patch.object(realtime.websockets, "connect", return_value=Socket()), \
         patch.object(realtime, "_hub", lambda: hub):
        with pytest.raises(asyncio.CancelledError):
            await realtime.stream("owner", "cid-reject", [], "live", notice_channels=("d2",), changed=lambda aid: None)
    assert sent.count(("1", "ob")) == 1
    assert viewer.pending["orderbook_status"] == {"type": "orderbook_status", "code": "005930", "venue": "KRX", "state": "unavailable"}
    assert realtime.status("owner")["state"] != "degraded"  # 호가 거절은 시세 연결 장애가 아니다.
    notifications._states.clear()


@pytest.mark.asyncio
async def test_order_book_feed_switches_channel_with_the_venue():
    sent = []
    ready = asyncio.Event()
    hub = QuoteHub()
    viewer = Client("owner")
    hub.clients.add(viewer)
    hub.watch_book(viewer, "cid-venue", "005930", "NXT")

    class Socket:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def send(self, value):
            body = json.loads(value)
            sent.append((body["header"]["tr_type"], body["body"]["tr_cd"], body["body"]["tr_key"]))
            if body["body"]["tr_cd"] == "nb":
                ready.set()

        async def __aiter__(self):
            await asyncio.wait_for(ready.wait(), 5)
            yield json.dumps({"header": {"tr_cd": "nb", "tr_type": "1", "rsp_cd": "00000"}, "body": {"tr_key": ["005930"]}})
            # 다른 시장(ob) 호가는 등록하지 않았으므로 흘려보낸다.
            yield json.dumps({"header": {"tr_cd": "ob", "tr_key": "005930"},
                              "body": {"code": "005930", "hotime": "160001", "offer": "70900", "offerrem": "1", "bid": "70800", "bidrem": "1"}})
            yield json.dumps({"header": {"tr_cd": "nb", "tr_key": "005930"},
                              "body": {"code": "005930", "hotime": "160002", "offer": "70100", "offerrem": "5", "bid": "70000", "bidrem": "4"}})
            raise asyncio.CancelledError

    with patch.object(realtime.namuh, "token", AsyncMock(return_value="token")), \
         patch.object(realtime.websockets, "connect", return_value=Socket()), \
         patch.object(realtime, "_hub", lambda: hub):
        with pytest.raises(asyncio.CancelledError):
            await realtime.stream("owner", "cid-venue", [], "live", notice_channels=("d2",), changed=lambda aid: None)
    assert ("1", "nb", "005930") in sent and ("2", "nb", "005930") in sent
    assert not any(channel == "ob" for _, channel, _ in sent)
    book = viewer.pending[("orderbook", "005930")]
    assert (book["venue"], book["asks"]) == ("NXT", [[70100.0, 5.0]])
    assert viewer.pending["orderbook_status"] == {"type": "orderbook_status", "code": "005930", "venue": "NXT", "state": "live"}
    notifications._states.clear()
