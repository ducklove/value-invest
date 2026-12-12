from __future__ import annotations

from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

from _harness import TempDbMixin, seed_user

from domain.timeutil import KST
from repositories import accounts as accounts_repo
from repositories import db as db_repo
from repositories import portfolio as portfolio_repo
from repositories import snapshots as snapshots_repo
from services import household_portfolio, stock_quotes
from services.portfolio import quote_service

SUB = "hh-portfolio-user"
OTHER_SUB = "hh-other-user"


def _clear_quote_caches() -> None:
    stock_quotes._stock_cache.clear()
    stock_quotes._dead_stock_cache.clear()
    stock_quotes._bulk_micro_cache.clear()
    stock_quotes._last_known.clear()


class LiveHouseholdPortfolioTests(TempDbMixin):
    async def seed(self):
        await seed_user(sub=SUB, email="hh@example.com", name="HH")
        await seed_user(sub=OTHER_SUB, email="other@example.com", name="Other")
        _clear_quote_caches()

    async def asyncTearDown(self):
        _clear_quote_caches()
        await super().asyncTearDown()

    async def test_empty_portfolio_returns_zero_ok(self):
        fixed_now = datetime(2026, 12, 13, 10, 30, 0, tzinfo=KST)
        with (
            patch.object(household_portfolio, "now_kst", return_value=fixed_now),
            patch.object(quote_service, "complete_quotes", new=AsyncMock()) as complete_mock,
        ):
            result = await household_portfolio.live_portfolio(SUB)

        complete_mock.assert_not_awaited()
        self.assertEqual(result["value"], 0)
        self.assertIsInstance(result["value"], int)
        self.assertEqual(result["subtotal"], 0)
        self.assertIsInstance(result["subtotal"], int)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["missing"], [])
        self.assertEqual(result["stale"], [])
        self.assertEqual(result["count"], 0)
        self.assertEqual(result["as_of"], fixed_now.isoformat())

    async def test_combined_holdings_across_multiple_accounts_ignores_selected_account(self):
        first = await accounts_repo.create_account(SUB, name="일반 계좌", type="general")
        second = await accounts_repo.create_account(SUB, name="ISA 계좌", type="isa")
        first_id, second_id = first["account_id"], second["account_id"]

        await portfolio_repo.save_portfolio_item(SUB, "005930", "삼성전자", 10, 60_000, "KRW", account_id=first_id)
        await portfolio_repo.save_portfolio_item(SUB, "CASH_KRW", "원화", 2_000_000, 1, "KRW", account_id=first_id)
        await portfolio_repo.save_portfolio_item(SUB, "005930", "삼성전자", 15, 65_000, "KRW", account_id=second_id)
        await portfolio_repo.save_portfolio_item(SUB, "AAPL", "Apple", 5, 200, "USD", account_id=second_id, avg_price_currency="USD")
        await portfolio_repo.save_portfolio_item(SUB, "CASH_USD", "미국 달러", 1_000, 1350, "USD", account_id=second_id)

        combined = await portfolio_repo.get_portfolio(SUB)
        self.assertEqual(next(row["quantity"] for row in combined if row["stock_code"] == "005930"), 25)
        first_only = await portfolio_repo.get_portfolio(SUB, first_id)
        self.assertEqual(len(first_only), 2)

        fake_hub = MagicMock()
        fake_hub.quote.return_value = None
        complete_mock = AsyncMock(
            return_value={
                "005930": {"price": 70_000.0},
                "AAPL": {"price": 320_000.0},
                "CASH_USD": {"price": 1400.5},
            }
        )

        # Even if an account scope is active, live_portfolio must aggregate all accounts.
        from repositories import account_holdings

        token = account_holdings._scope.set((SUB, first_id))
        try:
            with (
                patch.object(household_portfolio, "get_hub", return_value=fake_hub),
                patch.object(household_portfolio, "namuh_quote", return_value=None),
                patch.object(quote_service, "cached_quote_for_code", return_value={}),
                patch.object(quote_service, "complete_quotes", new=complete_mock),
            ):
                result = await household_portfolio.live_portfolio(SUB)
        finally:
            account_holdings._scope.reset(token)

        # 25 * 70,000 (1,750,000) + 2,000,000 + 5 * 320,000 (1,600,000) + 1,000 * 1400.5 (1,400,500)
        expected = 6_750_500
        self.assertEqual(result["value"], expected)
        self.assertEqual(result["subtotal"], expected)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["missing"], [])
        self.assertEqual(result["stale"], [])
        self.assertEqual(result["count"], 4)
        # CASH_KRW is 1:1 KRW so only the 3 non-unit codes should hit complete_quotes.
        called_codes = complete_mock.await_args.args[0]
        self.assertEqual(set(called_codes), {"005930", "AAPL", "CASH_USD"})

    async def test_signed_domestic_and_foreign_futures_cash_and_cma(self):
        fake_items = [
            {"stock_code": "CASH_KRW", "quantity": 20_000_000},
            {"stock_code": "KRFUT_111W4000", "quantity": -100},
            {"stock_code": "FUTURES_BASE_KRW", "quantity": 15_000_000},
            {"stock_code": "FUTURES_PNL_KRW", "quantity": -1_250_000},
            {"stock_code": "CMA_RP_KRW", "quantity": 3_000_000},
            {"stock_code": "IDX_KOSPI", "quantity": 1},
            {"stock_code": "CASH_EUR", "quantity": 0},
        ]
        fake_hub = MagicMock()
        fake_hub.quote.return_value = None
        complete_mock = AsyncMock(return_value={"KRFUT_111W4000": {"price": 75_000.0, "source": "namuh_balance"}})

        with (
            patch.object(portfolio_repo, "get_portfolio", new=AsyncMock(return_value=fake_items)),
            patch.object(household_portfolio, "get_hub", return_value=fake_hub),
            patch.object(household_portfolio, "namuh_quote", return_value=None),
            patch.object(quote_service, "complete_quotes", new=complete_mock),
        ):
            result = await household_portfolio.live_portfolio(SUB)

        # 20,000,000 - 7,500,000 + 15,000,000 - 1,250,000 + 3,000,000 = 29,250,000
        self.assertEqual(result["value"], 29_250_000)
        self.assertEqual(result["subtotal"], 29_250_000)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["missing"], [])
        self.assertEqual(result["stale"], [])
        self.assertEqual(result["count"], 5)
        complete_mock.assert_awaited_once_with(["KRFUT_111W4000"])

    async def test_user_scoped_realtime_isolation_and_shared_fresh_cache_reuse(self):
        fake_items = [{"stock_code": "005930", "quantity": 10}]
        stock_quotes.remember_quote("005930", {"price": 70_000.0, "source": "naver_bulk"})

        other_ticks = {(OTHER_SUB, "005930"): {"price": 999_999.0, "source": "namuh_ws", "as_of": datetime.now(KST).isoformat()}}
        user_ticks = {(SUB, "005930"): {"price": 72_500.0, "source": "namuh_ws", "as_of": datetime.now(KST).isoformat()}}

        fake_hub = MagicMock()
        fake_hub.quote.return_value = None
        complete_mock = AsyncMock()

        # Other user's private tick must NEVER leak to SUB; SUB uses shared cache (70,000) without calling complete_quotes.
        with (
            patch.object(portfolio_repo, "get_portfolio", new=AsyncMock(return_value=fake_items)),
            patch.object(household_portfolio, "get_hub", return_value=fake_hub),
            patch.object(household_portfolio, "namuh_quote", side_effect=lambda u, c: other_ticks.get((u, c))),
            patch.object(quote_service, "complete_quotes", new=complete_mock),
        ):
            res_shared = await household_portfolio.live_portfolio(SUB)

        self.assertEqual(res_shared["value"], 700_000)
        self.assertEqual(res_shared["status"], "ok")
        complete_mock.assert_not_awaited()
        fake_hub.quote.assert_called_with(SUB, "005930")

        # SUB's own live namuh tick overrides cached quote (72,500) without polluting shared cache.
        with (
            patch.object(portfolio_repo, "get_portfolio", new=AsyncMock(return_value=fake_items)),
            patch.object(household_portfolio, "get_hub", return_value=fake_hub),
            patch.object(household_portfolio, "namuh_quote", side_effect=lambda u, c: user_ticks.get((u, c))),
            patch.object(quote_service, "complete_quotes", new=complete_mock),
        ):
            res_private = await household_portfolio.live_portfolio(SUB)

        self.assertEqual(res_private["value"], 725_000)
        self.assertEqual(res_private["status"], "ok")
        self.assertEqual(stock_quotes.get_stock_cached("005930", allow_stale=False).current_price, 70_000.0)

    async def test_stale_quotes_return_stale_status_with_valid_int_value(self):
        fake_items = [
            {"stock_code": "005930", "quantity": 10},
            {"stock_code": "AAPL", "quantity": 5},
        ]
        fake_hub = MagicMock()
        fake_hub.quote.return_value = None
        complete_mock = AsyncMock(
            return_value={
                "005930": {"price": 70_000.0},
                "AAPL": {"price": 300_000.0, "_stale": True},
            }
        )

        with (
            patch.object(portfolio_repo, "get_portfolio", new=AsyncMock(return_value=fake_items)),
            patch.object(household_portfolio, "get_hub", return_value=fake_hub),
            patch.object(household_portfolio, "namuh_quote", return_value=None),
            patch.object(quote_service, "complete_quotes", new=complete_mock),
        ):
            result = await household_portfolio.live_portfolio(SUB)

        self.assertEqual(result["value"], 2_200_000)
        self.assertEqual(result["subtotal"], 2_200_000)
        self.assertEqual(result["status"], "stale")
        self.assertEqual(result["missing"], [])
        self.assertEqual(result["stale"], ["AAPL"])
        self.assertEqual(result["count"], 2)

    async def test_missing_or_invalid_quotes_return_partial_and_none_value(self):
        fake_items = [
            {"stock_code": "005930", "quantity": 10},
            {"stock_code": "AAPL", "quantity": 5},
            {"stock_code": "CASH_USD", "quantity": 100},
            {"stock_code": "KRX_GOLD", "quantity": 2},
        ]
        fake_hub = MagicMock()
        fake_hub.quote.return_value = None
        complete_mock = AsyncMock(
            return_value={
                "005930": {"price": 70_000.0},
                "AAPL": {},
                "CASH_USD": {"price": 0},
                "KRX_GOLD": {"price": 120_000.0, "_stale": True},
            }
        )

        with (
            patch.object(portfolio_repo, "get_portfolio", new=AsyncMock(return_value=fake_items)),
            patch.object(household_portfolio, "get_hub", return_value=fake_hub),
            patch.object(household_portfolio, "namuh_quote", return_value=None),
            patch.object(quote_service, "complete_quotes", new=complete_mock),
        ):
            result = await household_portfolio.live_portfolio(SUB)

        self.assertIsNone(result["value"])
        self.assertEqual(result["subtotal"], 940_000)
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["missing"], ["AAPL", "CASH_USD"])
        self.assertEqual(result["stale"], ["KRX_GOLD"])
        self.assertEqual(result["count"], 4)

    async def test_complete_quotes_timeout_falls_back_to_stale_stock_cache(self):
        fake_items = [{"stock_code": "005930", "quantity": 10}]
        stock_quotes.remember_quote("005930", {"price": 68_000.0, "source": "naver_bulk"})
        # Evict fresh TTL cache while preserving last-known fallback.
        stock_quotes._stock_cache.clear()

        fake_hub = MagicMock()
        fake_hub.quote.return_value = None

        with (
            patch.object(portfolio_repo, "get_portfolio", new=AsyncMock(return_value=fake_items)),
            patch.object(household_portfolio, "get_hub", return_value=fake_hub),
            patch.object(household_portfolio, "namuh_quote", return_value=None),
            patch.object(quote_service, "complete_quotes", new=AsyncMock(side_effect=TimeoutError())),
        ):
            result = await household_portfolio.live_portfolio(SUB)

        self.assertEqual(result["value"], 680_000)
        self.assertEqual(result["subtotal"], 680_000)
        self.assertEqual(result["status"], "stale")
        self.assertEqual(result["stale"], ["005930"])
        self.assertEqual(result["missing"], [])


class SettledHouseholdPortfolioTests(TempDbMixin):
    async def seed(self):
        await seed_user(sub=SUB, email="hh@example.com", name="HH")

    async def test_empty_portfolio_with_no_history_returns_zero_ok(self):
        fixed_now = datetime(2026, 12, 13, 21, 0, 0, tzinfo=KST)
        with patch.object(household_portfolio, "now_kst", return_value=fixed_now):
            result = await household_portfolio.settled_portfolio(SUB, "2026-12-13")

        self.assertEqual(result["value"], 0)
        self.assertEqual(result["subtotal"], 0)
        self.assertIsNone(result["date"])
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["missing"], [])
        self.assertEqual(result["stale"], [])
        self.assertEqual(result["count"], 0)
        self.assertEqual(result["as_of"], fixed_now.isoformat())

    async def test_missing_when_current_holdings_have_no_settlement_on_or_before_day(self):
        await portfolio_repo.save_portfolio_item(SUB, "005930", "삼성전자", 10, 70_000, "KRW")
        await portfolio_repo.save_portfolio_item(SUB, "CASH_KRW", "원화", 1_000_000, 1, "KRW")
        # Future snapshot after target day must NOT be used.
        await snapshots_repo.save_snapshot(
            SUB, "2026-12-11", 1_700_000.0, 1_700_000.0, 1000.0, 1700.0, price_basis="regular_close_v1"
        )

        fixed_now = datetime(2026, 12, 11, 21, 0, 0, tzinfo=KST)
        with patch.object(household_portfolio, "now_kst", return_value=fixed_now):
            result = await household_portfolio.settled_portfolio(SUB, "2026-12-10")

        self.assertIsNone(result["value"])
        self.assertEqual(result["subtotal"], 0)
        self.assertIsNone(result["date"])
        self.assertEqual(result["status"], "partial")
        self.assertEqual(set(result["missing"]), {"005930", "CASH_KRW"})
        self.assertEqual(result["stale"], [])
        self.assertEqual(result["count"], 2)

    async def test_uses_total_value_not_per_unit_nav_and_carries_over_weekends_and_holidays(self):
        await portfolio_repo.save_portfolio_item(SUB, "005930", "삼성전자", 1000, 70_000, "KRW")
        await portfolio_repo.save_portfolio_item(SUB, "CASH_KRW", "원화", 53_456_789, 1, "KRW")
        await snapshots_repo.save_snapshot(
            SUB,
            "2026-12-11",
            123_456_789.0,
            100_000_000.0,
            1234.56789,
            100_000.0,
            cashflow_cutoff_at="2026-12-11T15:30:00.000",
            price_basis="regular_close_v1",
        )
        await snapshots_repo.save_stock_snapshots(
            SUB,
            "2026-12-11",
            [
                {"stock_code": "005930", "market_value": 70_000_000.0, "quantity": 1000, "unit_price": 70_000.0, "priced_from_fallback": False},
                {"stock_code": "CASH_KRW", "market_value": 53_456_789.0, "quantity": 53_456_789, "unit_price": 1.0, "priced_from_fallback": False},
            ],
        )

        # Friday evening (exact trading day)
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 11, 21, 0, 0, tzinfo=KST)):
            friday = await household_portfolio.settled_portfolio(SUB, "2026-12-11")

        self.assertEqual(friday["value"], 123_456_789)
        self.assertEqual(friday["subtotal"], 123_456_789)
        self.assertNotEqual(friday["value"], 1235)  # never per-unit NAV
        self.assertEqual(friday["date"], "2026-12-11")
        self.assertEqual(friday["as_of"], "2026-12-11T15:30:00+09:00")
        self.assertEqual(friday["status"], "ok")
        self.assertEqual(friday["missing"], [])
        self.assertEqual(friday["stale"], [])
        self.assertEqual(friday["count"], 2)

        # Sunday carries prior Friday trading day without flagging overdue
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 13, 21, 0, 0, tzinfo=KST)):
            sunday = await household_portfolio.settled_portfolio(SUB, "2026-12-13")

        self.assertEqual(sunday["value"], 123_456_789)
        self.assertEqual(sunday["date"], "2026-12-11")
        self.assertEqual(sunday["status"], "ok")
        self.assertEqual(sunday["stale"], [])

        # KRX public holiday (2026-12-25 Christmas) carries 2026-12-24 without flagging overdue
        await snapshots_repo.save_snapshot(
            SUB,
            "2026-12-24",
            125_000_000.0,
            100_000_000.0,
            1250.0,
            100_000.0,
            cashflow_cutoff_at="2026-12-24T15:30:00.000",
            price_basis="regular_close_v1",
        )
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 25, 21, 0, 0, tzinfo=KST)):
            holiday = await household_portfolio.settled_portfolio(SUB, "2026-12-25")

        self.assertEqual(holiday["value"], 125_000_000)
        self.assertEqual(holiday["date"], "2026-12-24")
        self.assertEqual(holiday["status"], "ok")

    async def test_flags_fallback_priced_holdings_as_stale(self):
        await snapshots_repo.save_snapshot(
            SUB,
            "2026-12-11",
            10_000_000.0,
            9_000_000.0,
            1000.0,
            10_000.0,
            cashflow_cutoff_at="2026-12-11T15:30:00.000",
            price_basis="regular_close_v1",
        )
        await snapshots_repo.save_stock_snapshots(
            SUB,
            "2026-12-11",
            [
                {"stock_code": "005930", "market_value": 7_000_000.0, "priced_from_fallback": False},
                {"stock_code": "AAPL", "market_value": 3_000_000.0, "priced_from_fallback": True},
            ],
        )

        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 11, 21, 0, 0, tzinfo=KST)):
            result = await household_portfolio.settled_portfolio(SUB, "2026-12-11")

        self.assertEqual(result["value"], 10_000_000)
        self.assertEqual(result["subtotal"], 10_000_000)
        self.assertEqual(result["date"], "2026-12-11")
        self.assertEqual(result["status"], "stale")
        self.assertEqual(result["stale"], ["AAPL"])
        self.assertEqual(result["missing"], [])

    async def test_flags_overdue_regular_settlement_after_close_window_and_respects_intraday_and_csat(self):
        await snapshots_repo.save_snapshot(
            SUB,
            "2026-12-10",
            50_000_000.0,
            45_000_000.0,
            1000.0,
            50_000.0,
            cashflow_cutoff_at="2026-12-10T15:30:00.000",
            price_basis="regular_close_v1",
        )
        await snapshots_repo.save_stock_snapshots(
            SUB,
            "2026-12-10",
            [{"stock_code": "005930", "market_value": 50_000_000.0, "priced_from_fallback": False}],
        )

        # Friday intraday (before 15:40): Thursday snapshot is current (ok)
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 11, 14, 0, 0, tzinfo=KST)):
            intraday = await household_portfolio.settled_portfolio(SUB, "2026-12-11")
        self.assertEqual(intraday["status"], "ok")
        self.assertEqual(intraday["date"], "2026-12-10")
        self.assertEqual(intraday["stale"], [])

        # Friday evening (after 15:40): Friday settlement is overdue (stale)
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 11, 16, 0, 0, tzinfo=KST)):
            overdue_fri = await household_portfolio.settled_portfolio(SUB, "2026-12-11")
        self.assertEqual(overdue_fri["status"], "stale")
        self.assertEqual(overdue_fri["value"], 50_000_000)
        self.assertEqual(overdue_fri["date"], "2026-12-10")
        self.assertEqual(overdue_fri["stale"], ["005930"])

        # Sunday with missed Friday settlement is also overdue (stale)
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 13, 10, 0, 0, tzinfo=KST)):
            overdue_sun = await household_portfolio.settled_portfolio(SUB, "2026-12-13")
        self.assertEqual(overdue_sun["status"], "stale")
        self.assertEqual(overdue_sun["date"], "2026-12-10")

        # CSAT special session (2026-11-19 closes at 16:30): 16:00 ok, 16:45 overdue
        await snapshots_repo.save_snapshot(
            SUB,
            "2026-11-18",
            40_000_000.0,
            40_000_000.0,
            1000.0,
            40_000.0,
            cashflow_cutoff_at="2026-11-18T15:30:00.000",
            price_basis="regular_close_v1",
        )
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 11, 19, 16, 0, 0, tzinfo=KST)):
            csat_before = await household_portfolio.settled_portfolio(SUB, "2026-11-19")
        self.assertEqual(csat_before["status"], "ok")

        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 11, 19, 16, 45, 0, tzinfo=KST)):
            csat_after = await household_portfolio.settled_portfolio(SUB, "2026-11-19")
        self.assertEqual(csat_after["status"], "stale")

    async def test_nav_consistency_rejects_per_unit_nav_in_total_value_and_stock_sum_mismatch(self):
        # 1) Corrupted row: per-unit NAV (1234.56) stored in total_value while total_units = 100,000
        await snapshots_repo.save_snapshot(
            SUB,
            "2026-12-11",
            1234.56,
            100_000_000.0,
            1234.56,
            100_000.0,
            price_basis="regular_close_v1",
        )
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 11, 21, 0, 0, tzinfo=KST)):
            bad_nav = await household_portfolio.settled_portfolio(SUB, "2026-12-11")
        self.assertIsNone(bad_nav["value"])
        self.assertEqual(bad_nav["subtotal"], 0)
        self.assertEqual(bad_nav["status"], "partial")
        self.assertEqual(bad_nav["date"], "2026-12-11")

        # 2) Zero total_units with non-zero total_value
        await snapshots_repo.save_snapshot(
            SUB,
            "2026-12-11",
            50_000_000.0,
            50_000_000.0,
            1000.0,
            0.0,
            price_basis="regular_close_v1",
        )
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 11, 21, 0, 0, tzinfo=KST)):
            bad_units = await household_portfolio.settled_portfolio(SUB, "2026-12-11")
        self.assertIsNone(bad_units["value"])
        self.assertEqual(bad_units["status"], "partial")

        # 3) Consistent nav * total_units, but per-stock snapshot sum diverges from total_value
        await snapshots_repo.save_snapshot(
            SUB,
            "2026-12-11",
            100_000_000.0,
            90_000_000.0,
            1000.0,
            100_000.0,
            price_basis="regular_close_v1",
        )
        await snapshots_repo.save_stock_snapshots(
            SUB,
            "2026-12-11",
            [{"stock_code": "005930", "market_value": 60_000_000.0, "priced_from_fallback": False}],
        )
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 11, 21, 0, 0, tzinfo=KST)):
            bad_sum = await household_portfolio.settled_portfolio(SUB, "2026-12-11")
        self.assertIsNone(bad_sum["value"])
        self.assertEqual(bad_sum["status"], "partial")
        self.assertEqual(bad_sum["missing"], ["005930"])

    async def test_full_withdrawal_zero_snapshot_is_valid_and_works_inside_transaction(self):
        await snapshots_repo.save_snapshot(
            SUB,
            "2026-12-01",
            0.0,
            0.0,
            1150.0,
            0.0,
            cashflow_cutoff_at="2026-12-01T15:30:00.000",
            price_basis="regular_close_v1",
        )
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 13, 21, 0, 0, tzinfo=KST)):
            async with db_repo.transaction():
                result = await household_portfolio.settled_portfolio(SUB, "2026-12-13")

        self.assertEqual(result["value"], 0)
        self.assertEqual(result["subtotal"], 0)
        self.assertEqual(result["date"], "2026-12-01")
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["count"], 0)

    async def test_unknown_calendar_has_no_synthetic_close(self):
        await snapshots_repo.save_snapshot(SUB, "2026-12-11", 1000, 1000, 1000, 1,
                                           price_basis="regular_close_v1")
        with patch.object(household_portfolio, "closing_at", side_effect=household_portfolio.MarketCalendarUnknown):
            result = await household_portfolio.settled_portfolio(SUB, "2026-12-11")
        self.assertEqual(result["value"], 1000)
        self.assertEqual(result["status"], "stale")
        self.assertIsNone(result["as_of"])

    async def test_rejects_malformed_day_format(self):
        with self.assertRaises(ValueError):
            await household_portfolio.settled_portfolio(SUB, "2026/12/11")
        with self.assertRaises(ValueError):
            await household_portfolio.settled_portfolio(SUB, "2026-13-01")

    async def test_signed_futures_stock_snapshots_pass_nav_consistency(self):
        await snapshots_repo.save_snapshot(
            SUB,
            "2026-12-11",
            12_500_000.0,
            10_000_000.0,
            1250.0,
            10_000.0,
            cashflow_cutoff_at="2026-12-11T15:30:00.000",
            price_basis="regular_close_v1",
        )
        await snapshots_repo.save_stock_snapshots(
            SUB,
            "2026-12-11",
            [
                {"stock_code": "CASH_KRW", "market_value": 20_000_000.0, "priced_from_fallback": False},
                {"stock_code": "KRFUT_111W4000", "market_value": -7_500_000.0, "priced_from_fallback": False},
            ],
        )
        with patch.object(household_portfolio, "now_kst", return_value=datetime(2026, 12, 11, 21, 0, 0, tzinfo=KST)):
            result = await household_portfolio.settled_portfolio(SUB, "2026-12-11")

        self.assertEqual(result["value"], 12_500_000)
        self.assertEqual(result["subtotal"], 12_500_000)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["missing"], [])
        self.assertEqual(result["stale"], [])
