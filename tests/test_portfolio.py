import time
from datetime import date
from unittest.mock import AsyncMock, patch

from _harness import TempDbMixin, seed_corp_codes, seed_user

from repositories import corp_codes
from repositories import db as db_repo
from repositories import financial as financial_repo
from repositories import portfolio as portfolio_repo
from repositories import snapshots as snapshots_repo
from routes import portfolio as portfolio_route
from services.portfolio import dividends, foreign, fx, target_resolver
from services.portfolio import target_metrics as target_metrics_service


class PortfolioTests(TempDbMixin):
    async def seed(self):
        dividends.reset_warmup_state()
        portfolio_route._benchmark_name_cache.clear()
        portfolio_route._benchmark_quote_cache.clear()
        fx._fx_daily_cache.clear()
        fx._fx_cache.clear()

        await seed_user()
        await seed_corp_codes([
            ("005930", "00126380", "삼성전자", "2026-01-01"),
            ("000660", "00164779", "SK하이닉스", "2026-01-01"),
            ("002380", "00105271", "케이씨씨", "2026-01-01"),
            ("021320", "00105466", "KCC건설", "2026-01-01"),
        ])

    # --- CRUD ---

    async def test_empty_portfolio(self):
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(items, [])

    async def test_add_item(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["stock_code"], "005930")
        self.assertEqual(items[0]["quantity"], 100)
        self.assertEqual(items[0]["avg_price"], 65000)
        self.assertEqual(items[0]["avg_price_currency"], "KRW")
        self.assertEqual(items[0]["tags"], [])

    async def test_domestic_etf_currency_corrects_legacy_usd_and_new_writes(self):
        await portfolio_repo.save_portfolio_item("u1", "0074K0", "KoAct K ETF", 10, 21000, "USD")
        db = await db_repo.get_db()
        cursor = await db.execute("SELECT currency FROM user_portfolio WHERE stock_code = '0074K0'")
        self.assertEqual((await cursor.fetchone())["currency"], "KRW")
        await db.execute("UPDATE user_portfolio SET currency = 'USD' WHERE stock_code = '0074K0'")
        await db.commit()
        item = (await portfolio_repo.get_portfolio("u1"))[0]
        self.assertEqual(item["currency"], "KRW")
        self.assertEqual(item["avg_price"], 21000)
        self.assertEqual(item["avg_price_currency"], "KRW")

    async def test_avg_price_currency_roundtrip_and_preserve(self):
        await portfolio_repo.save_portfolio_item(
            "u1", "AAPL", "Apple", 2, 100, "USD", avg_price_currency="USD"
        )
        item = (await portfolio_repo.get_portfolio("u1"))[0]
        self.assertEqual(item["currency"], "USD")
        self.assertEqual(item["avg_price"], 100)
        self.assertEqual(item["avg_price_currency"], "USD")

        await portfolio_repo.save_portfolio_item("u1", "AAPL", "Apple", 3, 110, "USD")
        item = (await portfolio_repo.get_portfolio("u1"))[0]
        self.assertEqual(item["avg_price"], 110)
        self.assertEqual(item["avg_price_currency"], "USD")

    async def test_alphanumeric_krx_etf_gets_domestic_default_group(self):
        await portfolio_repo.save_portfolio_item("u1", "0074K0", "KoAct K ETF", 10, 21000)
        items = await portfolio_repo.get_portfolio("u1")
        domestic_group = next(name for name, _, _, default_type in portfolio_repo._DEFAULT_GROUPS if default_type == "kr")

        self.assertEqual(portfolio_repo._default_type_for_code("0074K0"), "kr")
        self.assertEqual(items[0]["stock_code"], "0074K0")
        self.assertEqual(items[0]["group_name"], domestic_group)

    async def test_portfolio_tags_roundtrip(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        saved = await portfolio_repo.set_portfolio_tags(
            "u1",
            "005930",
            ["자산주", "#턴어라운드", "자산주", "  AI 관련주  ", "ai 관련주"],
        )
        self.assertEqual(saved, ["자산주", "턴어라운드", "AI 관련주"])

        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(items[0]["tags"], ["자산주", "턴어라운드", "AI 관련주"])
        self.assertEqual(await portfolio_repo.get_portfolio_tags("u1", "005930"), ["자산주", "턴어라운드", "AI 관련주"])

    async def test_target_price_formula_roundtrip(self):
        await portfolio_repo.save_portfolio_item(
            "u1",
            "005930",
            "삼성전자",
            100,
            65000,
            target_price_formula="BPS*0.4+DPS*10",
        )

        items = await portfolio_repo.get_portfolio("u1")
        self.assertIsNone(items[0]["target_price"])
        self.assertEqual(items[0]["target_price_formula"], "BPS*0.4+DPS*10")
        self.assertEqual(items[0]["target_price_disabled"], 0)

        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000, target_price=100000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(items[0]["target_price"], 100000)
        self.assertIsNone(items[0]["target_price_formula"])

        db = await db_repo.get_db()
        cursor = await db.execute(
            "SELECT target_price_formula FROM user_portfolio WHERE google_sub = ? AND stock_code = ?",
            ("u1", "005930"),
        )
        row = await cursor.fetchone()
        self.assertEqual(row["target_price_formula"], "")

    async def test_target_price_formula_keeps_calculated_fallback(self):
        await portfolio_repo.save_portfolio_item(
            "u1",
            "005930",
            "삼성전자",
            100,
            65000,
            target_price=32000,
            target_price_formula="BPS*0.5",
        )

        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(items[0]["target_price"], 32000)
        self.assertEqual(items[0]["target_price_formula"], "BPS*0.5")

    async def test_regular_edit_preserves_formula_with_calculated_fallback(self):
        await portfolio_repo.save_portfolio_item(
            "u1",
            "005930",
            "삼성전자",
            100,
            65000,
            target_price=32000,
            target_price_formula="BPS*0.5",
        )

        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 150, 64000)

        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(items[0]["quantity"], 150)
        self.assertEqual(items[0]["target_price"], 32000)
        self.assertEqual(items[0]["target_price_formula"], "BPS*0.5")

    async def test_target_formula_resolves_holding_value_fallback(self):
        holding_meta = {
            "002380": {
                "totalShares": 1000,
                "treasuryShares": 100,
                "subsidiaries": [
                    {"code": "028260", "sharesHeld": 10},
                    {"code": "009540", "sharesHeld": 5},
                ],
            }
        }

        async def fake_quote(code, **kwargs):
            return {"price": {"028260": 100, "009540": 200}[code]}

        # patch.object mutates the shared module objects the service reads at
        # call time (commit 99ef2ba pattern) — the formula resolution now lives
        # in services.portfolio.target_resolver.
        with patch.object(
            target_resolver.integrations,
            "build_public_integrations",
            return_value={"holdingValue": {"meta": holding_meta}},
        ), patch.object(target_resolver.runtime_quotes, "fetch_quote", new=AsyncMock(side_effect=fake_quote)):
            target_price = await portfolio_route._resolve_target_formula_price("002380", "보유지분", 611500)

        self.assertAlmostEqual(target_price, (100 * 10 + 200 * 5) / 900)

    async def test_target_formula_uses_holding_value_snapshot_without_quotes(self):
        holding_meta = {
            "004700": {
                "totalShares": 1000,
                "treasuryShares": 100,
                "holdingValuePerShare": 12345.67,
                "subsidiaries": [{"code": "BRK-A", "sharesHeld": 1}],
            }
        }

        with patch.object(
            target_resolver.integrations,
            "build_public_integrations",
            return_value={"holdingValue": {"meta": holding_meta}},
        ), patch.object(target_resolver.runtime_quotes, "fetch_quote", new=AsyncMock()) as fetch_quote:
            target_price = await portfolio_route._resolve_target_formula_price("004700", "보유지분", 611500)

        fetch_quote.assert_not_awaited()
        self.assertEqual(target_price, 12345.67)

    async def test_portfolio_target_metrics_use_latest_positive_values(self):
        db = await db_repo.get_db()
        await db.executemany(
            """INSERT INTO market_data (stock_code, year, eps, bps, dividend_per_share)
               VALUES (?, ?, ?, ?, ?)""",
            [
                ("005930", 2025, 1000, 50000, 1500),
                ("005930", 2026, None, None, None),
            ],
        )
        await db.commit()

        metrics = await portfolio_repo.get_portfolio_target_metrics(["005930"])

        self.assertEqual(metrics["005930"], {"eps": 1000, "bps": 50000, "dps": 1500})

    async def test_latest_market_valuation_joins_financial_data(self):
        db = await db_repo.get_db()
        await db.execute(
            """INSERT INTO market_data
               (stock_code, year, close_price, per, pbr, eps, bps, market_cap)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            ("005930", 2025, 70000, 12.5, 1.2, 5600, 58000, 400_000_000_000_000),
        )
        await db.execute(
            """INSERT INTO financial_data
               (stock_code, year, report_date, net_income, total_equity)
               VALUES (?, ?, ?, ?, ?)""",
            ("005930", 2025, "2025-12-31", 44_000_000_000_000, 420_000_000_000_000),
        )
        await db.commit()

        valuation = await portfolio_repo.get_latest_market_valuation("005930")

        self.assertEqual(valuation["year"], 2025)
        self.assertEqual(valuation["per"], 12.5)
        self.assertEqual(valuation["pbr"], 1.2)
        self.assertEqual(valuation["eps"], 5600)
        self.assertEqual(valuation["bps"], 58000)
        self.assertEqual(valuation["net_income"], 44_000_000_000_000)
        self.assertEqual(valuation["total_equity"], 420_000_000_000_000)

    async def test_target_metric_uses_shared_valuation_basis_without_writing_cache(self):
        target_metrics_map = {"037350": {"eps": None, "bps": None, "dps": None}}
        shared_basis = {
            "applicable": True,
            "source": "internal_fundamentals",
            "sourceCode": "037350",
            "bps": 18017.424347205786,
            "eps": 1982.0,
        }

        with patch.object(target_metrics_service, "fetch_valuation_basis_map", new=AsyncMock(return_value={"037350": shared_basis})) as shared:
            await target_metrics_service.supplement_target_metrics(
                [{"stock_code": "037350", "target_price_formula": "BPS*0.5"}],
                target_metrics_map,
            )

        shared.assert_awaited_once()
        self.assertEqual(target_metrics_map["037350"]["bps"], 18017.424347205786)
        self.assertIsNone(target_metrics_map["037350"]["eps"])

        saved = await portfolio_repo.get_portfolio_target_metrics(["037350"])
        self.assertIsNone(saved["037350"]["bps"])
        self.assertIsNone(saved["037350"]["eps"])

    async def test_target_metric_refreshes_cached_values_for_formula_consistency(self):
        target_metrics_map = {"037350": {"eps": None, "bps": 1.0, "dps": None}}
        shared_basis = {
            "applicable": True,
            "source": "internal_fundamentals",
            "sourceCode": "037350",
            "bps": 18017.424347205786,
            "eps": 1982.0,
        }

        with patch.object(target_metrics_service, "fetch_valuation_basis_map", new=AsyncMock(return_value={"037350": shared_basis})) as shared:
            await target_metrics_service.supplement_target_metrics(
                [{"stock_code": "037350", "target_price_formula": "BPS*0.5"}],
                target_metrics_map,
            )

        shared.assert_awaited_once()
        self.assertEqual(target_metrics_map["037350"]["bps"], 18017.424347205786)
        self.assertIsNone(target_metrics_map["037350"]["eps"])

    async def test_target_metric_uses_shared_valuation_basis_for_eps_and_bps(self):
        target_metrics_map = {"005930": {"eps": None, "bps": None, "dps": None}}
        shared_basis = {
            "applicable": True,
            "source": "internal_fundamentals",
            "sourceCode": "005930",
            "bps": 63997.24,
            "eps": 6675.68,
        }

        with patch.object(target_metrics_service, "fetch_valuation_basis_map", new=AsyncMock(return_value={"005930": shared_basis})):
            await target_metrics_service.supplement_target_metrics(
                [{"stock_code": "005930", "target_price_formula": "BPS*0.5+EPS"}],
                target_metrics_map,
            )

        self.assertEqual(target_metrics_map["005930"]["bps"], 63997.24)
        self.assertEqual(target_metrics_map["005930"]["eps"], 6675.68)

    async def test_portfolio_tag_suggestions_by_usage(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.save_portfolio_item("u1", "000660", "SK하이닉스", 30, 180000)
        await portfolio_repo.set_portfolio_tags("u1", "005930", ["AI", "자산주"])
        await portfolio_repo.set_portfolio_tags("u1", "000660", ["AI", "반도체"])

        self.assertEqual(await portfolio_repo.get_portfolio_tag_suggestions("u1"), ["AI", "반도체", "자산주"])

    async def test_update_item(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 200, 70000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["quantity"], 200)
        self.assertEqual(items[0]["avg_price"], 70000)

    async def test_update_benchmark_reports_missing_row(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)

        updated = await portfolio_repo.update_portfolio_benchmark("u1", "005930", "IDX_KOSPI")
        missing = await portfolio_repo.update_portfolio_benchmark("u1", "999999", "IDX_KOSPI")
        items = await portfolio_repo.get_portfolio("u1")

        self.assertTrue(updated)
        self.assertFalse(missing)
        self.assertEqual(items[0]["benchmark_code"], "IDX_KOSPI")

    async def test_benchmark_quotes_use_fast_default_without_market_prefetch(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "?쇱꽦?꾩옄", 100, 65000)

        with patch.object(portfolio_route, "get_current_user", new=AsyncMock(return_value={"google_sub": "u1"})), \
             patch.object(portfolio_route, "_prefetch_market_types", new=AsyncMock(side_effect=AssertionError("slow prefetch"))), \
             patch.object(portfolio_route, "_fetch_benchmark_quote", new=AsyncMock(return_value={"change_pct": 1.23})):
            data = await portfolio_route.get_benchmark_quotes(object())

        self.assertEqual(data["IDX_KOSPI"]["change_pct"], 1.23)

    async def test_benchmark_quotes_name_stock_benchmark_from_internal_code_table(self):
        await portfolio_repo.save_portfolio_item("u1", "032830", "삼성생명", 100, 90000, benchmark_code="005930")

        with patch.object(portfolio_route, "get_current_user", new=AsyncMock(return_value={"google_sub": "u1"})), \
             patch.object(portfolio_route, "_fetch_benchmark_quote", new=AsyncMock(return_value={"change_pct": 0.5})):
            data = await portfolio_route.get_benchmark_quotes(object())

        self.assertEqual(data["005930"]["name"], "삼성전자")
        self.assertEqual(data["005930"]["change_pct"], 0.5)

    async def test_benchmark_quote_fetch_keeps_stale_value_on_empty_indicator(self):
        portfolio_route._benchmark_quote_cache.set("IDX_SP500", {"change_pct": 0.42})
        portfolio_route._benchmark_quote_cache._data["IDX_SP500"] = (
            time.monotonic() - portfolio_route._benchmark_quote_cache.ttl_seconds - 1,
            {"change_pct": 0.42},
        )

        # fetch_indicators is consumed by services.portfolio.benchmarks via the
        # shared market_indicators module object — patch it directly instead of
        # reaching through the routes.portfolio namespace.
        with patch(
            "services.market.indicators.fetch_indicators",
            new=AsyncMock(return_value={"SPX": {"value": "", "change_pct": "", "direction": ""}}),
        ):
            result = await portfolio_route._fetch_benchmark_quote("IDX_SP500")

        self.assertEqual(result["change_pct"], 0.42)
        self.assertTrue(result["_stale"])

    async def test_prev_day_snapshot_attributes_today_cashflows_to_cash_krw(self):
        await snapshots_repo.save_snapshot("u1", "2026-05-22", 1_000_000, 900_000, 100.0, 10_000, 1300.0)
        await snapshots_repo.save_stock_snapshots(
            "u1",
            "2026-05-22",
            [
                {"stock_code": "CASH_KRW", "market_value": 400_000, "group_name": "현금/채권"},
                {"stock_code": "AGG", "market_value": 600_000, "group_name": "현금/채권"},
            ],
        )
        db = await db_repo.get_db()
        await db.execute(
            """
            INSERT INTO portfolio_cashflows
            (google_sub, date, type, amount, nav_at_time, units_change, memo, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("u1", "2026-05-23", "deposit", 50_000, None, None, "test", "2026-05-22T22:30:00"),
        )
        await db.commit()

        with patch.object(portfolio_route, "get_current_user", new=AsyncMock(return_value={"google_sub": "u1"})), \
             patch.object(portfolio_route, "_portfolio_today_baseline_date", return_value="2026-05-23"):
            result = await portfolio_route.get_prev_day_snapshot(object())

        self.assertEqual(result["date"], "2026-05-22")
        self.assertEqual(result["stock_values"]["CASH_KRW"], 400_000)
        self.assertEqual(result["today_net_cashflow"], 50_000)
        self.assertEqual(result["today_cashflows_by_stock"], {"CASH_KRW": 50_000})
        self.assertEqual(len(result["today_cashflows"]), 1)
        cashflow = result["today_cashflows"][0]
        self.assertEqual(cashflow["type"], "deposit")
        self.assertEqual(cashflow["amount"], 50_000)
        self.assertIsNone(cashflow["nav_at_time"])
        self.assertEqual(cashflow["signed_amount"], 50_000)
        self.assertIsNone(cashflow["units_change"])
        self.assertEqual(cashflow["created_at"], "2026-05-22T22:30:00")
        self.assertIn("id", cashflow)

    async def _insert_cashflow(self, google_sub, date, cf_type, amount, created_at):
        db = await db_repo.get_db()
        await db.execute(
            """
            INSERT INTO portfolio_cashflows
            (google_sub, date, type, amount, nav_at_time, units_change, memo, created_at)
            VALUES (?, ?, ?, ?, NULL, NULL, NULL, ?)
            """,
            (google_sub, date, cf_type, amount, created_at),
        )
        await db.commit()

    async def test_month_end_value_reports_net_cashflow_since_baseline(self):
        from datetime import date as _date
        from datetime import timedelta as _td
        month_end = (_date.today().replace(day=1) - _td(days=1)).isoformat()
        in_month = _date.today().isoformat()
        await snapshots_repo.save_snapshot("u1", month_end, 1_000_000, 900_000, 100.0, 10_000, 1300.0)
        # 기간 내 입금 70k, 출금 20k → net +50k
        await self._insert_cashflow("u1", in_month, "deposit", 70_000, f"{in_month}T10:00:00")
        await self._insert_cashflow("u1", in_month, "withdrawal", 20_000, f"{in_month}T11:00:00")
        # 기준일 이전 입금은 제외
        await self._insert_cashflow("u1", "2000-01-05", "deposit", 999_000, "2000-01-05T10:00:00")

        with patch.object(portfolio_route, "get_current_user", new=AsyncMock(return_value={"google_sub": "u1"})):
            result = await portfolio_route.get_month_end_value(object())

        self.assertEqual(result["net_cashflow"], 50_000)
        self.assertEqual(result["cashflows_by_stock"], {"CASH_KRW": 50_000})

    async def test_month_end_value_counts_baseline_date_cashflow_only_after_settlement(self):
        from datetime import date as _date
        from datetime import timedelta as _td
        month_end = (_date.today().replace(day=1) - _td(days=1)).isoformat()
        await snapshots_repo.save_snapshot("u1", month_end, 1_000_000, 900_000, 100.0, 10_000, 1300.0)
        # 기준일 당일이라도 20:00 정산 이후 입력분은 스냅샷에 없으므로 포함
        await self._insert_cashflow("u1", month_end, "deposit", 30_000, f"{month_end}T22:00:00")
        # 정산 전 입력분은 스냅샷에 이미 반영 → 제외
        await self._insert_cashflow("u1", month_end, "deposit", 40_000, f"{month_end}T12:00:00")

        with patch.object(portfolio_route, "get_current_user", new=AsyncMock(return_value={"google_sub": "u1"})):
            result = await portfolio_route.get_month_end_value(object())

        self.assertEqual(result["net_cashflow"], 30_000)

    async def test_year_start_value_reports_net_cashflow_since_baseline(self):
        from datetime import date as _date
        year_end = _date(_date.today().year - 1, 12, 31).isoformat()
        in_year = _date.today().isoformat()
        await snapshots_repo.save_snapshot("u1", year_end, 2_000_000, 1_500_000, 120.0, 16_000, 1300.0)
        await self._insert_cashflow("u1", in_year, "deposit", 100_000, f"{in_year}T09:00:00")

        with patch.object(portfolio_route, "get_current_user", new=AsyncMock(return_value={"google_sub": "u1"})):
            result = await portfolio_route.get_year_start_value(object())

        self.assertEqual(result["net_cashflow"], 100_000)
        self.assertEqual(result["cashflows_by_stock"], {"CASH_KRW": 100_000})

    async def test_year_start_value_without_snapshot_has_no_cashflow_fields(self):
        with patch.object(portfolio_route, "get_current_user", new=AsyncMock(return_value={"google_sub": "u1"})):
            result = await portfolio_route.get_year_start_value(object())
        self.assertNotIn("net_cashflow", result)

    async def test_cash_and_foreign_quotes_share_daily_fx_source(self):
        with patch.object(
            fx,
            "fetch_fx_daily_change",
            new=AsyncMock(return_value={"price": 1500.0, "change": 10.0, "change_pct": 0.67}),
        ), patch.object(
            fx,
            "get_fx_rates",
            new=AsyncMock(return_value={"FX_USDKRW": 1400.0}),
        ) as get_fx_rates:
            cash = await portfolio_route._fetch_cash_quote("CASH_USD")
            converted = await fx.fx_to_krw("USA", 10.0)

        self.assertEqual(cash["price"], 1500.0)
        self.assertEqual(converted, 15000.0)
        get_fx_rates.assert_not_awaited()

    async def test_fast_yahoo_quote_uses_portfolio_fx_source(self):
        with patch.object(
            foreign,
            "fetch_yahoo_chart",
            new=AsyncMock(return_value={
                "rows": [{"date": "2026-05-21", "close": 99.0}, {"date": "2026-05-22", "close": 100.0}],
                "currency": "USD",
                "meta": {"regularMarketPrice": 100.0, "chartPreviousClose": 99.0},
            }),
        ), patch.object(
            fx,
            "fx_rate_for_currency",
            new=AsyncMock(return_value=1500.0),
        ) as fx_rate:
            quote = await foreign.yfinance_fetch_quote_fast("AGG")

        self.assertEqual(quote["price"], 150000)
        self.assertEqual(quote["change"], 1500)
        self.assertEqual(quote["change_pct"], 1.01)
        fx_rate.assert_awaited_once_with("USD")

    async def test_delete_item(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.set_portfolio_tags("u1", "005930", ["자산주"])
        await portfolio_repo.delete_portfolio_item("u1", "005930")
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 0)
        self.assertEqual(await portfolio_repo.get_portfolio_tags("u1", "005930"), [])

    async def test_replace_portfolio_atomic_bulk_swap(self):
        # replace_portfolio opens its own aiosqlite connection for an atomic
        # delete-all + insert (the bulk-import "replace" path). Exercises that
        # fresh-connection path against repositories.db.DB_PATH.
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.replace_portfolio("u1", [
            {"stock_code": "000660", "stock_name": "SK하이닉스", "quantity": 5, "avg_price": 180000},
            {"stock_code": "AAPL", "stock_name": "Apple", "quantity": 3, "avg_price": 200, "currency": "USD"},
        ])
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(sorted(i["stock_code"] for i in items), ["000660", "AAPL"])
        # Second replace fully swaps again (atomic, no leftovers from the first).
        await portfolio_repo.replace_portfolio("u1", [
            {"stock_code": "035720", "stock_name": "카카오", "quantity": 1, "avg_price": 50000},
        ])
        items2 = await portfolio_repo.get_portfolio("u1")
        self.assertEqual([i["stock_code"] for i in items2], ["035720"])

    async def test_get_portfolio_exposes_created_at(self):
        """UI 의 '등록일자' 컬럼이 비어있지 않도록, get_portfolio SELECT 에
        created_at 이 반드시 포함돼야 한다는 계약 고정."""
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 1)
        self.assertIn("created_at", items[0])
        self.assertTrue(items[0]["created_at"])  # non-empty ISO string

    async def test_save_portfolio_preserves_created_at_on_edit(self):
        """수량/매입가만 편집할 때 등록일자가 리셋되면 안 된다."""
        import asyncio
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        original = (await portfolio_repo.get_portfolio("u1"))[0]["created_at"]
        # Wait a beat so the timestamp would differ if we accidentally reset
        # created_at to now() during the second save.
        await asyncio.sleep(0.01)
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 200, 70000)
        updated = (await portfolio_repo.get_portfolio("u1"))[0]["created_at"]
        self.assertEqual(updated, original)

    async def test_save_portfolio_accepts_explicit_created_at(self):
        """등록일자 edit form 에서 넘어온 명시적 값은 존중되어야 함."""
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        explicit = "2025-01-15T00:00:00"
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 100, 65000, created_at=explicit,
        )
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(items[0]["created_at"], explicit)

    async def test_memo_roundtrip_and_preserve(self):
        """보유종목 메모: 저장 → 조회 왕복, 미전달이면 기존 값 유지, 빈 값이면 삭제."""
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        self.assertIsNone((await portfolio_repo.get_portfolio("u1"))[0]["memo"])

        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 100, 65000, memo="  배당 재투자용  ",
        )
        self.assertEqual((await portfolio_repo.get_portfolio("u1"))[0]["memo"], "배당 재투자용")

        # 수량/매입가만 편집 → 메모 보존
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 200, 70000)
        self.assertEqual((await portfolio_repo.get_portfolio("u1"))[0]["memo"], "배당 재투자용")

        # 빈 문자열 → 삭제 (get_portfolio 는 NULLIF 로 None 노출)
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 200, 70000, memo="")
        self.assertIsNone((await portfolio_repo.get_portfolio("u1"))[0]["memo"])

    async def test_memo_is_truncated_to_max_len(self):
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 100, 65000,
            memo="가" * (portfolio_repo.MEMO_MAX_LEN + 50),
        )
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items[0]["memo"]), portfolio_repo.MEMO_MAX_LEN)

    async def test_dividend_per_share_override_roundtrip_and_preserve(self):
        code = "005930"
        await portfolio_repo.save_portfolio_item("u1", code, "삼성전자", 100, 65000)
        self.assertIsNone((await portfolio_repo.get_portfolio("u1"))[0]["dividend_per_share_override"])

        payload = {"stock_name": "삼성전자", "quantity": 100, "avg_price": 65000}
        with patch.object(portfolio_route, "get_current_user", AsyncMock(return_value={"google_sub": "u1"})):
            saved = await portfolio_route.save_portfolio_item(code, None, {**payload, "dividend_per_share_override": 125.5})
            self.assertEqual(saved["dividend_per_share_override"], 125.5)
            await portfolio_route.save_portfolio_item(code, None, {**payload, "quantity": 200})
            self.assertEqual((await portfolio_repo.get_portfolio("u1"))[0]["dividend_per_share_override"], 125.5)

            for value in (0, None):
                await portfolio_route.save_portfolio_item(code, None, {**payload, "dividend_per_share_override": value})
                self.assertEqual((await portfolio_repo.get_portfolio("u1"))[0]["dividend_per_share_override"], value)

    async def test_target_price_default_null(self):
        """신규 등록 시 target_price 미전달이면 NULL → 프론트에서 자동 계산 경로."""
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertIn("target_price", items[0])
        self.assertIsNone(items[0]["target_price"])

    async def test_target_price_explicit_value_persists(self):
        """수동 override 값은 그대로 저장."""
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 100, 65000, target_price=85000.0,
        )
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(items[0]["target_price"], 85000.0)

    async def test_target_price_unchanged_sentinel_preserves(self):
        """수량/매입가만 편집할 때 (target_price 인자 미전달) 기존 override 유지.
        sentinel 처리가 깨지면 자동 계산으로 reset 되어 사용자 의도 위반."""
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 100, 65000, target_price=85000.0,
        )
        # target_price 인자 안 넘김 → 기존 85000 유지되어야
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 200, 70000,
        )
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(items[0]["target_price"], 85000.0)
        self.assertEqual(items[0]["quantity"], 200)
        self.assertEqual(items[0]["avg_price"], 70000)

    async def test_target_price_explicit_none_clears(self):
        """target_price=None 명시는 자동 계산으로 되돌림 (override 해제)."""
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 100, 65000, target_price=85000.0,
        )
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 100, 65000, target_price=None,
        )
        items = await portfolio_repo.get_portfolio("u1")
        self.assertIsNone(items[0]["target_price"])

    async def test_target_price_disabled_clears_and_suppresses_auto_target(self):
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 100, 65000, target_price=85000.0,
        )

        await portfolio_repo.save_portfolio_item(
            "u1",
            "005930",
            "삼성전자",
            100,
            65000,
            target_price=None,
            target_price_formula=None,
            target_price_disabled=True,
        )

        items = await portfolio_repo.get_portfolio("u1")
        self.assertIsNone(items[0]["target_price"])
        self.assertIsNone(items[0]["target_price_formula"])
        self.assertEqual(items[0]["target_price_disabled"], 1)

    async def test_get_trailing_dividends(self):
        """market_data 의 가장 최근 positive 배당금을 종목별로 반환.
        0 또는 NULL 인 해는 건너뛰고, 올해는 아직 공시 전일 수 있으므로
        제외 (stock_price.py 의 dividend fallback 과 동일한 원칙)."""
        from datetime import datetime
        db = await db_repo.get_db()
        current_year = datetime.now().year
        await db.executemany(
            """INSERT INTO market_data (stock_code, year, close_price, dividend_per_share)
               VALUES (?, ?, ?, ?)""",
            [
                # 삼성전자: current_year-1 은 0 이지만 MAX(year) 가 그 해.
                # 새 로직은 0 도 유효값으로 돌려주므로 0 반환 (배당 중단
                # 상태 정직 표시).
                ("005930", current_year - 2, 70000, 1444.0),
                ("005930", current_year - 1, 72000, 0.0),
                ("005930", current_year, 75000, None),
                # SK하이닉스: 단일 positive 연도
                ("000660", current_year - 1, 100000, 1200.0),
                # 네이버: 최근 해 0 → 0 반환 ('-' 아님).
                ("035420", current_year - 1, 200000, 0.0),
            ],
        )
        await db.commit()
        dps = await portfolio_repo.get_trailing_dividends(["005930", "000660", "035420", "999999"])
        # 005930 은 current_year-1 = 0 이므로 그 값 반환.
        self.assertEqual(dps.get("005930"), 0.0)
        self.assertEqual(dps.get("000660"), 1200.0)
        # 035420 도 0 그대로 (이전엔 dict 에서 제외됐지만 이제 포함).
        self.assertEqual(dps.get("035420"), 0.0)
        self.assertNotIn("999999", dps)  # no rows → 여전히 제외

    async def test_get_trailing_dividends_empty_list(self):
        self.assertEqual(await portfolio_repo.get_trailing_dividends([]), {})

    async def test_trailing_dividends_use_daekyo_post_consolidation_share_basis(self):
        # The preferred sheet and market-data cache disagree in production.
        # The 2025 filing establishes 60 won before the two-for-one consolidation.
        await financial_repo.upsert_market_dividends("019680", {2025: 60.0})
        await financial_repo.upsert_market_dividends("019685", {2025: 60.0})
        await portfolio_repo.upsert_preferred_dividends([
            {"stock_code": "019685", "dividend_per_share": 105.0, "sheet_year": 2025},
        ])
        codes = ["019680", "019685"]
        with patch.object(portfolio_repo, "today_kst", return_value=date(2026, 9, 9)):
            self.assertEqual(await portfolio_repo.get_trailing_dividends(codes), dict.fromkeys(codes, 60.0))
        with patch.object(portfolio_repo, "today_kst", return_value=date(2026, 11, 14)):
            self.assertEqual(await portfolio_repo.get_trailing_dividends(codes), dict.fromkeys(codes, 120.0))
            self.assertEqual((await financial_repo.get_market_data("019685"))[-1]["dividend_per_share"], 60.0)
            # An adjusted provider refresh must not apply the factor a second time.
            await financial_repo.upsert_market_dividends("019685", {2025: 120.0})
            self.assertEqual(await portfolio_repo.get_trailing_dividends(codes), dict.fromkeys(codes, 120.0))
        with patch.object(portfolio_repo, "today_kst", return_value=date(2027, 4, 1)):
            await financial_repo.upsert_market_dividends("019685", {2026: 75.0})
            self.assertEqual((await portfolio_repo.get_trailing_dividends(codes))["019685"], 75.0)

    async def test_daekyo_preferred_dividend_consolidation_with_fallback_sources(self):
        await financial_repo.upsert_market_dividends("019680", {2025: 60.0})
        with patch.object(portfolio_repo, "today_kst", return_value=date(2026, 11, 14)):
            self.assertEqual(await portfolio_repo.get_trailing_dividends(["019685"]), {"019685": 120.0})
            await portfolio_repo.upsert_preferred_dividends([
                {"stock_code": "019685", "dividend_per_share": 105.0, "sheet_year": 2025},
            ])
            self.assertEqual(await portfolio_repo.get_trailing_dividends(["019685"]), {"019685": 120.0})

    async def test_dividend_warmup_fetches_missing_domestic_market_data(self):
        """신규 국내 종목은 분석 화면을 열기 전에도 포트폴리오 배당 캐시가
        백그라운드로 채워져야 한다. KCC(002380)처럼 alias 로 막 등록한
        종목의 배당액이 계속 '-' 로 남는 회귀를 막는다."""
        from datetime import datetime

        current_year = datetime.now().year
        rows = [
            {"year": current_year - 1, "close_price": 400000.0, "dividend_per_share": 10000.0},
        ]
        fetch = AsyncMock(return_value=rows)
        dart_fetch = AsyncMock(return_value={})

        with patch.object(dividends.dart_client, "fetch_dividend_per_share_by_year", dart_fetch), \
             patch.object(dividends.stock_price, "fetch_market_data", fetch):
            await dividends.warm_market_data_for_dividend("002380")

        dart_fetch.assert_awaited_once()
        fetch.assert_awaited_once()
        dps = await portfolio_repo.get_trailing_dividends(["002380"])
        self.assertEqual(dps.get("002380"), 10000.0)

    async def test_dividend_warmup_skips_when_trailing_dps_exists(self):
        from datetime import datetime

        db = await db_repo.get_db()
        current_year = datetime.now().year
        await db.execute(
            """INSERT INTO market_data (stock_code, year, close_price, dividend_per_share)
               VALUES (?, ?, ?, ?)""",
            ("002380", current_year - 1, 400000, 10000.0),
        )
        await db.commit()

        fetch = AsyncMock(return_value=[])
        dart_fetch = AsyncMock(return_value={})
        with patch.object(dividends.dart_client, "fetch_dividend_per_share_by_year", dart_fetch), \
             patch.object(dividends.stock_price, "fetch_market_data", fetch):
            await dividends.warm_market_data_for_dividend("002380")

        dart_fetch.assert_awaited_once()
        fetch.assert_not_awaited()

    async def test_dividend_warmup_overwrites_stale_latest_dps_from_dart(self):
        from datetime import datetime

        db = await db_repo.get_db()
        current_year = datetime.now().year
        await db.execute(
            """INSERT INTO market_data (stock_code, year, close_price, dividend_per_share)
               VALUES (?, ?, ?, ?)""",
            ("002380", current_year - 1, 420500, 10000.0),
        )
        await db.commit()

        dart_fetch = AsyncMock(return_value={current_year - 1: 15000.0})
        fetch = AsyncMock(return_value=[])
        with patch.object(dividends.dart_client, "fetch_dividend_per_share_by_year", dart_fetch), \
             patch.object(dividends.stock_price, "fetch_market_data", fetch):
            await dividends.warm_market_data_for_dividend("002380")

        dart_fetch.assert_awaited_once()
        fetch.assert_not_awaited()
        dps = await portfolio_repo.get_trailing_dividends(["002380"])
        self.assertEqual(dps.get("002380"), 15000.0)
        rows = await financial_repo.get_market_data("002380")
        self.assertEqual(rows[-1]["dividend_yield"], 3.57)

    def test_dividend_warmup_targets_preferred_common_too(self):
        self.assertEqual(
            dividends.dividend_warmup_targets("005935"),
            ["005935", "005930"],
        )
        self.assertEqual(dividends.dividend_warmup_targets("002380"), ["002380"])
        self.assertEqual(dividends.dividend_warmup_targets("AAPL"), [])

    async def test_search_kcc_alias_prefers_parent_company(self):
        results = await corp_codes.search_corp("KCC")

        self.assertGreaterEqual(len(results), 2)
        self.assertEqual(results[0]["stock_code"], "002380")
        self.assertEqual(results[0]["corp_name"], "케이씨씨")
        self.assertEqual(results[1]["stock_code"], "021320")

    async def test_resolve_corp_search_query_accepts_kcc_alias(self):
        resolved = await corp_codes.resolve_corp_search_query("KCC")

        self.assertIsNotNone(resolved)
        self.assertEqual(resolved["stock_code"], "002380")
        self.assertEqual(resolved["corp_name"], "케이씨씨")

    async def test_get_trailing_dividends_preferred_falls_back_to_common(self):
        """우선주 (005935, 00088K 같은 코드) 는 market_data 에 자체 row 가
        없는 경우가 대부분이므로 해당 보통주 (005930, 000880) 의 값으로
        근사하도록 fallback. 이게 없으면 우선주는 배당액이 전부 0 으로 표시됨."""
        from datetime import datetime
        db = await db_repo.get_db()
        current_year = datetime.now().year
        await db.executemany(
            """INSERT INTO market_data (stock_code, year, close_price, dividend_per_share)
               VALUES (?, ?, ?, ?)""",
            [
                # 보통주만 등록 — 우선주 직접 row 는 없음.
                ("005930", current_year - 1, 72000, 1444.0),
                ("000880", current_year - 1, 9000, 800.0),
            ],
        )
        await db.commit()
        dps = await portfolio_repo.get_trailing_dividends([
            "005935",   # 삼성전자 우선주 → 005930 fallback
            "00088K",   # 한화 종류우선주 → 000880 fallback (6자리, K suffix)
            "005930",   # 직접 매치
            "999999",   # 매치 없음
        ])
        self.assertEqual(dps.get("005935"), 1444.0)
        self.assertEqual(dps.get("00088K"), 800.0)
        self.assertEqual(dps.get("005930"), 1444.0)
        self.assertNotIn("999999", dps)

    async def test_get_trailing_dividends_preferred_prefers_direct_match(self):
        """우선주 자체 row 가 DB 에 있으면 그 값이 우선. 즉 실제 우선주
        배당 프리미엄이 정확히 기록된 경우 fallback 을 건너뛴다."""
        from datetime import datetime
        db = await db_repo.get_db()
        current_year = datetime.now().year
        await db.executemany(
            """INSERT INTO market_data (stock_code, year, close_price, dividend_per_share)
               VALUES (?, ?, ?, ?)""",
            [
                ("005930", current_year - 1, 72000, 1444.0),
                # 우선주는 보통주보다 배당이 약간 많게 실제 기록되었다고 가정
                ("005935", current_year - 1, 58000, 1445.0),
            ],
        )
        await db.commit()
        dps = await portfolio_repo.get_trailing_dividends(["005935"])
        self.assertEqual(dps.get("005935"), 1445.0)

    async def test_delete_nonexistent(self):
        await portfolio_repo.delete_portfolio_item("u1", "999999")
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 0)

    async def test_multiple_items(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.save_portfolio_item("u1", "000660", "SK하이닉스", 30, 180000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 2)

    # --- Ordering ---

    async def test_reorder(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.save_portfolio_item("u1", "000660", "SK하이닉스", 30, 180000)
        await portfolio_repo.save_portfolio_order("u1", ["000660", "005930"])
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(items[0]["stock_code"], "000660")
        self.assertEqual(items[1]["stock_code"], "005930")

    async def test_new_item_goes_to_top(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.save_portfolio_order("u1", ["005930"])
        await portfolio_repo.save_portfolio_item("u1", "000660", "SK하이닉스", 30, 180000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(items[0]["stock_code"], "000660")

    # --- Delete + re-add ---

    async def test_delete_then_readd(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.delete_portfolio_item("u1", "005930")
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 50, 72000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["quantity"], 50)

    async def test_delete_one_keeps_others(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.save_portfolio_item("u1", "000660", "SK하이닉스", 30, 180000)
        await portfolio_repo.delete_portfolio_item("u1", "005930")
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["stock_code"], "000660")

    # --- Preferred stock name resolution ---

    async def test_resolve_common_stock(self):
        name = await corp_codes.resolve_stock_name("005930")
        self.assertEqual(name, "삼성전자")

    async def test_resolve_returns_none_for_preferred(self):
        """Preferred stocks are not in corp_codes; resolve returns None (Naver fallback in route)."""
        name = await corp_codes.resolve_stock_name("005935")
        self.assertIsNone(name)

    # --- Bulk / clear ---

    async def test_clear_portfolio(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.save_portfolio_item("u1", "000660", "SK하이닉스", 30, 180000)
        await portfolio_repo.clear_portfolio("u1")
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 0)

    async def test_clear_then_add(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.clear_portfolio("u1")
        await portfolio_repo.save_portfolio_item("u1", "000660", "SK하이닉스", 50, 190000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["stock_code"], "000660")

    async def test_bulk_add_preserves_existing(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.save_portfolio_item("u1", "000660", "SK하이닉스", 30, 180000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertEqual(len(items), 2)

    async def test_bulk_replace_clears_first(self):
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 100, 65000)
        await portfolio_repo.clear_portfolio("u1")
        await portfolio_repo.save_portfolio_item("u1", "000660", "SK하이닉스", 50, 190000)
        items = await portfolio_repo.get_portfolio("u1")
        self.assertNotIn("005930", [i["stock_code"] for i in items])
        self.assertIn("000660", [i["stock_code"] for i in items])

    async def test_resolve_unknown_stock(self):
        name = await corp_codes.resolve_stock_name("999999")
        self.assertIsNone(name)

    async def test_group_weight_history_uses_snapshot_values(self):
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 10, 1000,
            group_name="국내주식",
        )
        await portfolio_repo.save_portfolio_item(
            "u1", "000660", "SK하이닉스", 10, 1000,
            group_name="반도체",
        )
        await snapshots_repo.save_snapshot("u1", "2026-01-02", 1000, 800, 1000, 1, 1400)
        await snapshots_repo.save_stock_snapshots(
            "u1",
            "2026-01-02",
            [
                {"stock_code": "005930", "market_value": 300},
                {"stock_code": "000660", "market_value": 700},
            ],
        )

        rows = await snapshots_repo.get_group_weight_history("u1")

        by_group = {row["group_name"]: row for row in rows}
        self.assertAlmostEqual(by_group["국내주식"]["weight_pct"], 30.0)
        self.assertAlmostEqual(by_group["반도체"]["weight_pct"], 70.0)
        self.assertEqual(by_group["반도체"]["market_value"], 700)
        self.assertEqual(by_group["반도체"]["stock_count"], 1)
        self.assertEqual(by_group["반도체"]["fx_usdkrw"], 1400)

    async def test_group_weight_history_prefers_snapshot_group_name(self):
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 10, 1000,
            group_name="현재그룹",
        )
        await snapshots_repo.save_snapshot("u1", "2026-01-02", 1000, 800, 1000, 1, 1400)
        await snapshots_repo.save_stock_snapshots(
            "u1",
            "2026-01-02",
            [{"stock_code": "005930", "market_value": 1000, "group_name": "스냅샷그룹"}],
        )

        rows = await snapshots_repo.get_group_weight_history("u1")

        self.assertEqual(rows[0]["group_name"], "스냅샷그룹")
        self.assertAlmostEqual(rows[0]["weight_pct"], 100.0)
        self.assertEqual(rows[0]["stock_count"], 1)

    async def test_group_constituent_history_uses_group_total(self):
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 10, 1000,
            group_name="반도체",
        )
        await portfolio_repo.save_portfolio_item(
            "u1", "000660", "SK하이닉스", 10, 1000,
            group_name="반도체",
        )
        await portfolio_repo.save_portfolio_item(
            "u1", "035420", "NAVER", 10, 1000,
            group_name="인터넷",
        )
        await snapshots_repo.save_snapshot("u1", "2026-01-02", 2000, 1500, 1000, 2, 1400)
        await snapshots_repo.save_stock_snapshots(
            "u1",
            "2026-01-02",
            [
                {"stock_code": "005930", "market_value": 300},
                {"stock_code": "000660", "market_value": 700},
                {"stock_code": "035420", "market_value": 1000},
            ],
        )

        rows = await snapshots_repo.get_group_constituent_history("u1", "반도체")

        by_code = {row["stock_code"]: row for row in rows}
        self.assertEqual(set(by_code), {"005930", "000660"})
        self.assertAlmostEqual(by_code["005930"]["weight_pct"], 30.0)
        self.assertAlmostEqual(by_code["000660"]["weight_pct"], 70.0)
        self.assertEqual(by_code["005930"]["group_value"], 1000)
        self.assertEqual(by_code["000660"]["stock_name"], "SK하이닉스")

    async def test_tag_history_uses_current_tag_membership(self):
        await portfolio_repo.save_portfolio_item(
            "u1", "005930", "삼성전자", 10, 1000,
            group_name="반도체",
        )
        await portfolio_repo.save_portfolio_item(
            "u1", "000660", "SK하이닉스", 10, 1000,
            group_name="반도체",
        )
        await portfolio_repo.save_portfolio_item(
            "u1", "035420", "NAVER", 10, 1000,
            group_name="인터넷",
        )
        await portfolio_repo.set_portfolio_tags("u1", "005930", ["AI"])
        await portfolio_repo.set_portfolio_tags("u1", "000660", ["AI"])
        await snapshots_repo.save_snapshot("u1", "2026-01-02", 2000, 1500, 1000, 2, 1400)
        await snapshots_repo.save_stock_snapshots(
            "u1",
            "2026-01-02",
            [
                {"stock_code": "005930", "market_value": 300},
                {"stock_code": "000660", "market_value": 700},
                {"stock_code": "035420", "market_value": 1000},
            ],
        )
        await snapshots_repo.save_snapshot("u1", "2026-01-03", 2000, 1500, 1000, 2, 1410)
        await snapshots_repo.save_stock_snapshots(
            "u1",
            "2026-01-03",
            [
                {"stock_code": "005930", "market_value": 400},
                {"stock_code": "000660", "market_value": 600},
                {"stock_code": "035420", "market_value": 1000},
            ],
        )

        rows = await snapshots_repo.get_tag_history("u1", "#ai")

        self.assertEqual([row["date"] for row in rows], ["2026-01-02", "2026-01-03"])
        self.assertEqual(rows[0]["tag_value"], 1000)
        self.assertEqual(rows[0]["total_value"], 2000)
        self.assertEqual(rows[0]["stock_count"], 2)
        self.assertAlmostEqual(rows[0]["weight_pct"], 50.0)
        self.assertEqual(rows[1]["fx_usdkrw"], 1410)

    async def test_group_weight_history_normalizes_to_stock_snapshot_total(self):
        await portfolio_repo.save_portfolio_item(
            "u1", "AAA", "Alpha", 10, 1000,
            group_name="Core",
        )
        await portfolio_repo.save_portfolio_item(
            "u1", "BBB", "Beta", 10, 1000,
            group_name="Satellite",
        )
        # Deliberately lower than the per-stock snapshot sum. Group trend
        # should still stack to 100% for the visible stock snapshot universe.
        await snapshots_repo.save_snapshot("u1", "2026-01-02", 900, 800, 1000, 1, 1400)
        await snapshots_repo.save_stock_snapshots(
            "u1",
            "2026-01-02",
            [
                {"stock_code": "AAA", "market_value": 300, "group_name": "Core"},
                {"stock_code": "BBB", "market_value": 700, "group_name": "Satellite"},
            ],
        )

        rows = await snapshots_repo.get_group_weight_history("u1")

        self.assertAlmostEqual(sum(row["weight_pct"] for row in rows), 100.0)
        by_group = {row["group_name"]: row for row in rows}
        self.assertAlmostEqual(by_group["Core"]["weight_pct"], 30.0)
        self.assertAlmostEqual(by_group["Satellite"]["weight_pct"], 70.0)
        self.assertEqual(by_group["Core"]["total_value"], 1000)
        self.assertEqual(by_group["Core"]["snapshot_total_value"], 900)

    async def test_stock_and_tag_history_share_the_daily_constituent_denominator(self):
        await seed_user("u2", email="other@example.com")
        await portfolio_repo.save_portfolio_item("u1", "005930", "삼성전자", 10, 1000)
        await portfolio_repo.set_portfolio_tags("u1", "005930", ["AI"])
        await snapshots_repo.save_snapshot("u1", "2026-01-02", 999, 800, 1000, 1, 1500)

        for day, value, other in (
            ("2026-01-01", None, 1000),
            ("2026-01-02", -250, 1250),
            ("2026-01-03", None, 1000),
            ("2026-01-04", -250, 250),
        ):
            rows = [{"stock_code": "CASH_KRW", "market_value": other}]
            if value is not None:
                rows.append({"stock_code": "005930", "market_value": value})
            await snapshots_repo.save_stock_snapshots("u1", day, rows)
        await snapshots_repo.save_stock_snapshots("u2", "2026-01-03", [
            {"stock_code": "005930", "market_value": 9999},
        ])

        with patch.object(portfolio_route, "get_current_user", new=AsyncMock(return_value={"google_sub": "u1"})):
            stock = await portfolio_route.get_stock_weight_history(object(), "005930")
        tag = await snapshots_repo.get_tag_history("u1", "AI")
        self.assertEqual(await snapshots_repo.get_stock_weight_history("u1", "000660"), [])
        self.assertEqual([row["date"] for row in stock], ["2026-01-02", "2026-01-03", "2026-01-04"])
        self.assertEqual([row["market_value"] for row in stock], [-250, 0, -250])
        self.assertEqual([row["weight_pct"] for row in stock], [-25, 0, None])
        self.assertEqual([row["snapshot_total_value"] for row in stock], [999, None, None])
        self.assertEqual([row["fx_usdkrw"] for row in stock], [1500, None, None])
        self.assertEqual([row["tag_value"] for row in tag], [-250, 0, -250])
        self.assertEqual([row["weight_pct"] for row in tag], [-25, 0, None])

    async def test_group_and_stock_weights_are_materialized_on_snapshot_save(self):
        await portfolio_repo.save_portfolio_item(
            "u1", "AAA", "Alpha", 10, 1000,
            group_name="Core",
        )
        await portfolio_repo.save_portfolio_item(
            "u1", "BBB", "Beta", 10, 1000,
            group_name="Core",
        )
        await snapshots_repo.save_snapshot("u1", "2026-01-02", 1000, 800, 1000, 1, 1400)
        await snapshots_repo.save_stock_snapshots(
            "u1",
            "2026-01-02",
            [
                {"stock_code": "AAA", "market_value": 300, "group_name": "Core"},
                {"stock_code": "BBB", "market_value": 700, "group_name": "Core"},
            ],
        )

        db = await db_repo.get_db()
        cursor = await db.execute(
            "SELECT group_name, market_value, stock_count, weight_pct FROM portfolio_group_snapshots WHERE google_sub = ?",
            ("u1",),
        )
        group_rows = [dict(row) for row in await cursor.fetchall()]
        self.assertEqual(len(group_rows), 1)
        self.assertEqual(group_rows[0]["group_name"], "Core")
        self.assertEqual(group_rows[0]["stock_count"], 2)
        self.assertAlmostEqual(group_rows[0]["weight_pct"], 100.0)

        rows = await snapshots_repo.get_group_constituent_history("u1", "Core")
        by_code = {row["stock_code"]: row for row in rows}
        self.assertEqual(set(by_code), {"AAA", "BBB"})
        self.assertAlmostEqual(by_code["AAA"]["weight_pct"], 30.0)
        self.assertAlmostEqual(by_code["BBB"]["weight_pct"], 70.0)
        self.assertAlmostEqual(by_code["AAA"]["portfolio_weight_pct"], 30.0)
        self.assertEqual(by_code["AAA"]["stock_name"], "Alpha")

    async def test_initial_snapshot_backfill_rebuilds_empty_aggregate_tables(self):
        await portfolio_repo.save_portfolio_item(
            "u1", "AAA", "Alpha", 10, 1000,
            group_name="Core",
        )
        await portfolio_repo.save_portfolio_item(
            "u1", "BBB", "Beta", 10, 1000,
            group_name="Core",
        )
        await snapshots_repo.save_stock_snapshots(
            "u1",
            "2026-01-02",
            [
                {"stock_code": "AAA", "market_value": 300, "group_name": "Core"},
                {"stock_code": "BBB", "market_value": 700, "group_name": "Core"},
            ],
        )
        db = await db_repo.get_db()
        await db.execute("DELETE FROM portfolio_group_snapshots")
        await db.execute("DELETE FROM portfolio_stock_weight_snapshots")

        await snapshots_repo.ensure_initial_snapshot_backfills(db)

        cursor = await db.execute("SELECT COUNT(*) AS n FROM portfolio_group_snapshots")
        self.assertEqual((await cursor.fetchone())["n"], 1)
        cursor = await db.execute("SELECT COUNT(*) AS n FROM portfolio_stock_weight_snapshots")
        self.assertEqual((await cursor.fetchone())["n"], 2)

    # --- 롱숏 페어 ---

    async def test_pair_set_inherits_group_and_clears_tags(self):
        await portfolio_repo.add_portfolio_group("u1", "증권주")
        await portfolio_repo.save_portfolio_item(
            "u1", "006800", "미래에셋증권", 100, 10000, group_name="증권주",
        )
        await portfolio_repo.save_portfolio_item("u1", "MIRAE_FUT", "미래에셋 선물매도", -100, 11000)
        await portfolio_repo.set_portfolio_tags("u1", "MIRAE_FUT", ["헤지"])

        result = await portfolio_repo.set_portfolio_pair("u1", "MIRAE_FUT", "006800")
        self.assertEqual(result, {"pair_long_code": "006800", "group_name": "증권주"})

        items = {i["stock_code"]: i for i in await portfolio_repo.get_portfolio("u1")}
        short = items["MIRAE_FUT"]
        self.assertEqual(short["pair_long_code"], "006800")
        self.assertEqual(short["group_name"], "증권주")
        self.assertEqual(short["tags"], [])
        self.assertEqual(await portfolio_repo.get_portfolio_tags("u1", "MIRAE_FUT"), [])
        # 롱 쪽은 페어 정보가 없다 (숏 → 롱 단방향 포인터).
        self.assertIsNone(items["006800"]["pair_long_code"])

    async def test_pair_group_follows_long_group_change(self):
        await portfolio_repo.add_portfolio_group("u1", "증권주")
        await portfolio_repo.add_portfolio_group("u1", "헤지북")
        await portfolio_repo.save_portfolio_item(
            "u1", "006800", "미래에셋증권", 100, 10000, group_name="증권주",
        )
        await portfolio_repo.save_portfolio_item("u1", "MIRAE_FUT", "미래에셋 선물매도", -100, 11000)
        await portfolio_repo.set_portfolio_pair("u1", "MIRAE_FUT", "006800")

        # 롱 그룹 이동 → 숏 그룹도 물리적으로 따라간다 (스냅샷 경로 일관성).
        await portfolio_repo.save_portfolio_item(
            "u1", "006800", "미래에셋증권", 100, 10000, group_name="헤지북",
        )
        db = await db_repo.get_db()
        cursor = await db.execute(
            "SELECT group_name FROM user_portfolio WHERE google_sub = ? AND stock_code = ?",
            ("u1", "MIRAE_FUT"),
        )
        self.assertEqual((await cursor.fetchone())["group_name"], "헤지북")

        # 페어된 숏 자신을 저장하며 그룹을 바꿔도 롱의 그룹으로 강제된다.
        await portfolio_repo.save_portfolio_item(
            "u1", "MIRAE_FUT", "미래에셋 선물매도", -100, 11000, group_name="증권주",
        )
        items = {i["stock_code"]: i for i in await portfolio_repo.get_portfolio("u1")}
        self.assertEqual(items["MIRAE_FUT"]["group_name"], "헤지북")

    async def test_pair_cleared_when_long_deleted(self):
        await portfolio_repo.save_portfolio_item("u1", "006800", "미래에셋증권", 100, 10000)
        await portfolio_repo.save_portfolio_item("u1", "MIRAE_FUT", "미래에셋 선물매도", -100, 11000)
        await portfolio_repo.set_portfolio_pair("u1", "MIRAE_FUT", "006800")

        await portfolio_repo.delete_portfolio_item("u1", "006800")

        db = await db_repo.get_db()
        cursor = await db.execute(
            "SELECT pair_long_code FROM user_portfolio WHERE google_sub = ? AND stock_code = ?",
            ("u1", "MIRAE_FUT"),
        )
        self.assertIsNone((await cursor.fetchone())["pair_long_code"])
        items = {i["stock_code"]: i for i in await portfolio_repo.get_portfolio("u1")}
        self.assertIsNone(items["MIRAE_FUT"]["pair_long_code"])

    async def test_pair_clear_roundtrip(self):
        await portfolio_repo.save_portfolio_item("u1", "006800", "미래에셋증권", 100, 10000)
        await portfolio_repo.save_portfolio_item("u1", "MIRAE_FUT", "미래에셋 선물매도", -100, 11000)
        await portfolio_repo.set_portfolio_pair("u1", "MIRAE_FUT", "006800")

        result = await portfolio_repo.set_portfolio_pair("u1", "MIRAE_FUT", None)
        self.assertEqual(result, {"pair_long_code": None})
        items = {i["stock_code"]: i for i in await portfolio_repo.get_portfolio("u1")}
        self.assertIsNone(items["MIRAE_FUT"]["pair_long_code"])

    async def test_pair_set_missing_rows_returns_none(self):
        await portfolio_repo.save_portfolio_item("u1", "006800", "미래에셋증권", 100, 10000)
        self.assertIsNone(await portfolio_repo.set_portfolio_pair("u1", "NOPE", "006800"))
        self.assertIsNone(await portfolio_repo.set_portfolio_pair("u1", "006800", "NOPE"))

    async def test_pair_route_validations_and_tag_block(self):
        from fastapi import HTTPException

        await portfolio_repo.save_portfolio_item("u1", "006800", "미래에셋증권", 100, 10000)
        await portfolio_repo.save_portfolio_item("u1", "MIRAE_FUT", "미래에셋 선물매도", -100, 11000)
        with patch("routes.portfolio.get_current_user", new=AsyncMock(return_value={"google_sub": "u1"})):
            # 양수 수량 행에는 페어 설정 불가
            with self.assertRaises(HTTPException) as ctx:
                await portfolio_route.update_portfolio_pair("006800", None, {"long_code": "MIRAE_FUT"})
            self.assertEqual(ctx.exception.status_code, 400)

            # 자기 자신과 페어 불가
            with self.assertRaises(HTTPException) as ctx:
                await portfolio_route.update_portfolio_pair("MIRAE_FUT", None, {"long_code": "MIRAE_FUT"})
            self.assertEqual(ctx.exception.status_code, 400)

            # 정상 설정
            response = await portfolio_route.update_portfolio_pair(
                "MIRAE_FUT", None, {"long_code": "006800"},
            )
            self.assertTrue(response["ok"])
            self.assertEqual(response["pair_long_code"], "006800")

            # 페어된 숏에는 태그를 달 수 없다
            with self.assertRaises(HTTPException) as ctx:
                await portfolio_route.update_portfolio_tags("MIRAE_FUT", None, {"tags": ["헤지"]})
            self.assertEqual(ctx.exception.status_code, 400)

            # 해제
            response = await portfolio_route.update_portfolio_pair("MIRAE_FUT", None, {"long_code": None})
            self.assertTrue(response["ok"])
            self.assertIsNone(response["pair_long_code"])
