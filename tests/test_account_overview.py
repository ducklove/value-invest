"""NH 체결 이력 수집과 전체 계좌의 매매·예수금·배당 조회. NH 응답은 합성 자료이며 실제 계좌·금액이 아니다."""

import json
from datetime import date, datetime
from unittest.mock import AsyncMock, patch

import httpx
from _harness import TempDbMixin, seed_user

from core.app_factory import create_app
from core.errors import AppError
from domain.timeutil import KST
from repositories import account_holdings, accounts, broker_trades, brokers
from repositories.broker_secrets import BrokerError
from repositories.db import get_db, transaction
from routes import portfolio_overview as route
from services.brokers import activity, namuh, trade_history
from services.brokers.stock_orders import EXECUTIONS
from services.portfolio import account_overview as service

ACCOUNT = "12345678901"
NOW = datetime(2026, 12, 23, 10, 0, tzinfo=KST)


def order(no, code, side, filled, price, **values):
    return {"itg_orr_no": no, "iem_cd": code, "iem_nm": "*삼성전자", "sby_dit_cd_nm": side, "orr_qty": 100, "tot_cns_qty": filled,
            "cns_avg_uit_pr": price, "ny_cns_qty": 100 - filled, **values}


def overseas(serial, side, symbol="GOOGL US", qty=50, price=267.67, **values):
    return {"trd_dt": "20261216", "ral_trd_dt": "20261216", "trd_sno": serial, "act_trd_tp_nm": side, "sps_cd_nm": "외화증권" + side,
            "iem_cd": symbol, "iem_nm": "알파벳", "cur_cd_nm": "USD", "fc_trd_amt": qty * price, "trd_qty": qty, "trd_uit_pr": price, **values}


class OverviewBase(TempDbMixin):
    async def seed(self):
        await seed_user()
        await seed_user("u2", "second@example.com")
        await account_holdings.ensure("u1")
        self.default = await accounts.get_default_account_id("u1")
        self.aid = (await accounts.create_account("u1", name="NH 위탁"))["account_id"]
        self.cid = await brokers.store_credential("u1", "test-trades-key", "test-trades-secret")
        await brokers.link_account("u1", self.aid, self.cid, ACCOUNT, "live")
        self.link = await brokers.get_link("u1", self.aid)
        self.days, self.calls = {}, []

    async def asyncSetUp(self):
        await super().asyncSetUp()
        for target in (patch.object(namuh, "pages", self.pages), patch.object(broker_trades, "stamp", lambda: "2026-12-23T10:00:00.000000")):
            target.start()
            self.addCleanup(target.stop)

    async def pages(self, user, cid, path, body, environment="live"):
        assert path == EXECUTIONS and path in namuh.READ_PATHS and body["act_no"] == ACCOUNT
        self.calls.append(body["orr_dt"])
        result = self.days.get(body["orr_dt"], [])
        if isinstance(result, Exception):
            raise result
        return [{"rsp_cd": "00166" if result else "11512", "Output_0": result}]

    async def hold(self, aid, code, quantity, currency="KRW"):
        async with transaction() as db:
            await db.execute("INSERT INTO account_holdings VALUES ('u1',?,?,?,?,1,?,?,'2026-12-01','2026-12-01')", (aid, code, code, quantity, currency, currency))

    async def manual_trade(self, side, created_at, **values):
        row = {"account_id": self.default, "side": side, "stock_code": "035720", "stock_name": "카카오", "created_at": created_at, **values}
        async with transaction() as db:
            await db.execute("INSERT INTO portfolio_trades (google_sub,request_id,stock_code,fingerprint,result_json,created_at) VALUES ('u1',?,?,'f',?,?)",
                             (created_at, row["stock_code"], json.dumps(row), created_at))


class TradeHistoryTests(OverviewBase):
    async def collect(self, **kwargs):
        await trade_history.collect_account("u1", self.aid, now=NOW, **kwargs)

    async def test_fills_are_grouped_and_settled_days_are_not_fetched_again(self):
        self.days["20261222"] = [order(1, "A005930", "현금매수", 10, 1000), order(2, "005930", "현금매수", 30, 2000),
                                 order(3, "005930", "현금매도", 5, 3000), order(4, "005930", "현금매수", 0, 0)]
        await self.collect()
        rows = {row["side"]: row for row in await broker_trades.recent("u1")}
        self.assertEqual((rows["buy"]["quantity"], rows["buy"]["amount"], rows["buy"]["fills"]), (40, 70_000, 2))
        self.assertEqual((rows["sell"]["quantity"], rows["sell"]["stock_name"]), (5, "삼성전자"))
        # 새 날짜부터 한 번에 6일, 주말은 건너뛴다.
        self.assertEqual(self.calls, ["20261222", "20261221", "20261218", "20261217", "20261216", "20261215"])
        await self.collect()
        self.assertEqual(len(self.calls), len(set(self.calls)))

    async def test_today_is_replaced_and_fetched_every_time(self):
        self.days["20261223"] = [order(1, "005930", "현금매수", 10, 1000)]
        await self.collect(include_today=True)
        self.days["20261223"] = [order(1, "005930", "현금매수", 25, 1000)]
        await self.collect(include_today=True)
        self.assertEqual(self.calls.count("20261223"), 2)
        self.assertEqual([row["quantity"] for row in await broker_trades.recent("u1")], [25])
        # 장중에 조회한 날은 확정이 아니므로 다음 날 다시 조회한다.
        self.assertNotIn("2026-12-23", await broker_trades.settled_days("u1", self.link["account_fingerprint"], "2026-12-01"))

    async def test_unreadable_response_keeps_rows_and_leaves_day_open(self):
        for page in ({"rsp_cd": "1"}, {"Output_0": [order(1, "005930", "정정", 3, 1000)]}, {"Output_0": [order(1, "005930", "현금매수", 3, 0)]}):
            with self.assertRaises(BrokerError):
                trade_history.fills([page], "2026-12-22")
        self.days["20261222"] = BrokerError("조회 실패")
        with self.assertRaises(BrokerError):
            await self.collect()
        self.assertEqual(await broker_trades.settled_days("u1", self.link["account_fingerprint"], "2026-12-01"), set())

    async def test_refresh_is_scoped_to_owner_and_reports_failures(self):
        self.assertEqual(await trade_history.refresh("u2"), [])
        self.assertEqual(self.calls, [])
        with patch.object(trade_history, "collect_account", AsyncMock(side_effect=BrokerError("한도 초과"))):
            self.assertEqual(await trade_history.refresh("u1"), [{"account_id": self.aid, "message": "한도 초과"}])

    async def test_overseas_rows_come_from_activity_and_replace_the_window(self):
        rows = [overseas(1, "매수"), overseas(2, "매도", qty=20, price=300), overseas(1, "매수"),
                overseas(3, "입금", sps_cd_nm="기타"), overseas(4, "매수", trd_uit_pr=None)]

        async def pages(user, cid, path, body, environment="live"):
            return [{"rsp_cd": "00000", "Output_0": rows if path == activity.GB_DAILY else []}]

        with patch.object(namuh, "pages", pages), patch.object(activity, "resolve_overseas_code", AsyncMock(return_value="GOOGL")):
            batch = await activity.fetch("u1", self.link, date(2026, 12, 1), date(2026, 12, 20))
        for _ in range(2):
            async with transaction() as db:
                await broker_trades.replace_overseas(db, "u1", self.link, batch.stock_trades, batch.start, batch.end)
        stored = {row["side"]: row for row in await broker_trades.recent("u1")}
        self.assertEqual((stored["buy"]["quantity"], stored["buy"]["fills"], stored["buy"]["stock_code"]), (50, 1, "GOOGL"))
        self.assertEqual((stored["sell"]["amount"], stored["sell"]["currency"]), (6000, "USD"))

    async def test_account_with_history_cannot_be_deleted(self):
        await broker_trades.replace_domestic_day("u1", self.link, "2026-12-22", [
            {"date": "2026-12-22", "stock_code": "005930", "side": "buy", "currency": "KRW", "quantity": 1, "amount": 1}])
        async with transaction() as db:
            await db.execute("DELETE FROM broker_account_links")
        with self.assertRaisesRegex(accounts.AccountError, "기록 보존"):
            await accounts.delete_account("u1", self.aid)


class OverviewTests(OverviewBase):
    async def test_trades_merge_broker_manual_and_exchange_rows(self):
        await broker_trades.replace_domestic_day("u1", self.link, "2026-12-22", [
            {"date": "2026-12-22", "stock_code": "005930", "stock_name": "삼성전자", "side": "sell", "currency": "KRW", "quantity": 4, "amount": 4000}])
        # UTC 저장 시각은 한국 날짜로 보여 준다.
        await self.manual_trade("buy", "2026-12-22T20:00:00+00:00", currency="KRW", quantity=2, price=50_000, gross_amount=100_000)
        await self.manual_trade("exchange", "2026-12-20T01:00:00+00:00", stock_code="CASH_KRW", stock_name="KRW → USD", from_currency="KRW",
                                to_currency="USD", amount=1_400_000, received_amount=1000)
        data = await service.trades("u1")
        self.assertEqual([(row["date"], row["side"], row["source"]) for row in data["items"]],
                         [("2026-12-23", "buy", "manual"), ("2026-12-22", "sell", "broker"), ("2026-12-20", "exchange", "manual")])
        self.assertEqual((data["items"][1]["price"], data["items"][1]["account_name"]), (1000, "NH 위탁"))
        self.assertEqual(data["items"][2]["received_amount"], 1000)
        self.assertEqual([row["supported"] for row in data["accounts"]], [True])
        only = await service.trades("u1", self.default)
        self.assertEqual({row["source"] for row in only["items"]}, {"manual"})
        self.assertEqual((await service.trades("u2"))["items"], [])
        with self.assertRaises(AppError):
            await service.trades("u2", self.aid)

    async def test_cash_by_account_matches_holdings_and_flags_missing_rates(self):
        await self.hold(self.default, "CASH_KRW", 1000)
        await self.hold(self.aid, "CASH_KRW", 5000)
        await self.hold(self.aid, "CASH_USD", 10, "USD")
        await self.hold(self.aid, "CASH_EUR", 3, "EUR")
        await self.hold(self.aid, "005930", 7)
        async with transaction() as db:
            await db.execute("UPDATE broker_account_links SET balances_json=?", (json.dumps({"KRW": {"dca": 4000, "nxt2_dd_dca": 5000}}),))

        async def rate(currency):
            if currency == "EUR":
                raise AppError("환율 없음")
            return {"KRW": 1.0, "USD": 1400.0}[currency]

        with patch.object(service.fx, "fx_rate_for_currency", rate):
            data = await service.cash("u1")
        rows = {row["name"]: row for row in data["accounts"]}
        self.assertEqual(rows["NH 위탁"]["total_krw"], 19_000)
        self.assertEqual([row["currency"] for row in rows["NH 위탁"]["balances"]], ["KRW", "USD", "EUR"])
        self.assertEqual(rows["NH 위탁"]["detail"], {"today": 4000, "d2": 5000})
        self.assertEqual((data["total_krw"], data["missing_rates"]), (20_000, ["EUR"]))
        self.assertEqual([(row["currency"], row["amount"]) for row in data["totals"]], [("KRW", 6000), ("USD", 10), ("EUR", 3)])
        self.assertNotIn(ACCOUNT, json.dumps(data))

    async def test_futures_account_shows_deposit_instead_of_synthetic_cash(self):
        await self.hold(self.aid, "CASH_KRW", 780)
        snapshot = {"product": "krfuture", "equity": 270, "details": {"dsg_csh": 260, "drn_pbl_amt": 100}}
        for value, expected, detail in ((snapshot, 260, {"withdrawable": 100, "equity": 270}),
                                        ({"product": "gbfuture", "equity": 9, "details": {}}, 0, {"equity": 9})):
            async with transaction() as db:
                await db.execute("UPDATE portfolio_accounts SET broker_snapshot_json=? WHERE account_id=?", (json.dumps(value), self.aid))
            data = await service.cash("u1", self.aid)
            self.assertEqual((data["total_krw"], data["accounts"][0]["detail"], data["accounts"][0]["futures"]), (expected, detail, True))

    async def test_dividends_do_not_count_a_paired_receipt_twice(self):
        base = {"stock_code": "005930", "symbol": "", "stock_name": "삼성전자", "currency": "KRW", "gross_amount": 1000, "tax_amount": 154,
                "domestic_tax_krw": 0, "fx_rate": 1, "nh_dividend": True}
        entries = [("dividend", 846, {**base, "date": "2026-12-10", "booked_date": "2026-12-10", "net_amount": 846}),
                   ("review", None, {**base, "stock_code": "EUN2.DE", "stock_name": "", "date": "2026-12-01", "booked_date": "2026-12-01", "net_amount": None}),
                   ("dividend", 500, {**base, "date": "2026-03-10", "nh_dividend": False, "adjustment": "tax_refund", "net_amount": 500})]
        receipt = {"account_id": self.aid, "stock_code": "005930", "stock_name": "삼성전자", "currency": "KRW", "received_date": "2026-12-10",
                   "gross_amount": 1000, "tax_amount": 154, "net_amount": 846, "amount_krw": 846}
        other = {**receipt, "account_id": self.default, "stock_code": "035720", "stock_name": "카카오", "received_date": "2026-11-05", "amount_krw": 300}
        async with transaction() as db:
            for index, (kind, income, data) in enumerate(entries):
                await db.execute("INSERT INTO broker_transactions (google_sub,account_id,source_key,source_revision,data_json,kind,baseline,income_krw,created_at,updated_at) "
                                 "VALUES ('u1',?,?,'r',?,?,0,?,'t','t')", (self.aid, str(index), json.dumps(data), kind, income))
            for index, row in enumerate((receipt, other)):
                await db.execute("INSERT INTO portfolio_dividend_receipts (google_sub,request_id,stock_code,fingerprint,result_json,created_at) VALUES ('u1',?,?,'f',?,'t')",
                                 (str(index), row["stock_code"], json.dumps(row)))
        names = AsyncMock(return_value=[{"stock_code": "EUN2.DE", "stock_name": "유로스톡스50"}])
        with patch.object(service, "now_kst", lambda: NOW), patch.object(service.portfolio, "get_portfolio", names):
            data = await service.dividends("u1")
            mine = await service.dividends("u1", self.default)
        self.assertEqual([(row["date"], row["source"]) for row in data["items"]],
                         [("2026-12-10", "broker"), ("2026-12-01", "broker"), ("2026-11-05", "manual"), ("2026-03-10", "broker")])
        self.assertEqual(data["month"], {"net_krw": 846, "count": 2, "unconverted": 1})
        self.assertEqual(data["year"], {"net_krw": 1646, "count": 3, "unconverted": 1})
        self.assertEqual((data["items"][1]["verification"], data["items"][3]["adjustment"]), ("needs_review", True))
        self.assertEqual([row["stock_code"] for row in mine["items"]], ["035720"])
        self.assertEqual(data["items"][1]["stock_name"], "유로스톡스50")

    async def test_routes_require_login_and_return_refresh_errors(self):
        app = create_app()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            for path in ("trades", "cash", "dividends"):
                self.assertEqual((await client.get(f"/api/portfolio/overview/{path}")).status_code, 401)
            with patch.object(route, "_user_id", AsyncMock(return_value="u1")), \
                    patch.object(trade_history, "refresh", AsyncMock(return_value=[{"account_id": self.aid, "message": "x"}])):
                data = await route.refresh_trades(None)
                self.assertEqual((data["errors"][0]["message"], data["items"]), ("x", []))
        rows = await (await (await get_db()).execute("SELECT COUNT(*) AS n FROM broker_trade_fills")).fetchone()
        self.assertEqual(rows["n"], 0)
