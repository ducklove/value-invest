from __future__ import annotations

import unittest
from unittest.mock import AsyncMock, patch

from services.household_report import monthly_report
from services.portfolio.attribution import decompose

SUB = "household-report-user"


def _row(
    day: str,
    *,
    portfolio: int | None = 0,
    portfolio_date: str | None = None,
    cash: int = 0,
    real_estate: int = 0,
    liabilities: int = 0,
    extra_categories: dict[str, int] | None = None,
    items: list[dict] | None = None,
    status: str = "ok",
    net_worth: int | None = None,
    assets: int | None = None,
    categories: dict[str, int] | None = None,
    liability_signed: bool = False,
) -> dict:
    if categories is None:
        categories = {}
        if portfolio is not None:
            categories["portfolio"] = portfolio
        if real_estate:
            categories["real_estate"] = real_estate
        if cash:
            categories["cash"] = cash
        if extra_categories:
            categories.update(extra_categories)
        if liabilities:
            categories["liability"] = -abs(liabilities) if liability_signed else abs(liabilities)

    if assets is None and portfolio is not None:
        non_liab_extra = sum(
            v for k, v in (extra_categories or {}).items() if k != "liability"
        )
        assets = portfolio + real_estate + cash + non_liab_extra

    if net_worth is None and assets is not None:
        net_worth = assets - abs(liabilities)

    return {
        "date": day,
        "portfolio": portfolio,
        "portfolio_date": portfolio_date,
        "net_worth": net_worth,
        "assets": assets,
        "liabilities": abs(liabilities),
        "categories": categories,
        "items": list(items or []),
        "status": status,
    }


def _re_item(asset_id: str, amount: int, name: str = "거주 주택", valuation_date: str = "2026-03-01") -> dict:
    return {
        "asset_id": asset_id,
        "category": "real_estate",
        "name": name,
        "amount": amount,
        "valuation_date": valuation_date,
    }


class HouseholdMonthlyReportTests(unittest.IsolatedAsyncioTestCase):
    def _assert_exact_reconciliation(self, report: dict) -> None:
        self.assertTrue(report["available"])
        self.assertIsInstance(report["starting_value"], int)
        self.assertIsInstance(report["ending_value"], int)
        self.assertIsInstance(report["change"], int)
        self.assertEqual(report["change"], report["ending_value"] - report["starting_value"])

        comp_sum = sum(item["amount"] for item in report["components"])
        self.assertEqual(comp_sum, report["change"])
        for item in report["components"]:
            self.assertIsInstance(item["amount"], int)
            self.assertTrue(item["label"])

        cat_start = sum(item["starting_value"] for item in report["categories"])
        cat_end = sum(item["ending_value"] for item in report["categories"])
        cat_change = sum(item["change"] for item in report["categories"])
        self.assertEqual(cat_start, report["starting_value"])
        self.assertEqual(cat_end, report["ending_value"])
        self.assertEqual(cat_change, report["change"])
        for item in report["categories"]:
            self.assertEqual(item["change"], item["ending_value"] - item["starting_value"])

    async def test_complete_month_reconciles_portfolio_real_estate_and_signed_liability(self):
        rows = [
            _row(
                "2026-02-28",
                portfolio=100_000_000,
                portfolio_date="2026-02-27",
                real_estate=800_000_000,
                cash=50_000_000,
                liabilities=200_000_000,
                items=[_re_item("home-1", 800_000_000, valuation_date="2026-02-01")],
            ),
            _row(
                "2026-03-31",
                portfolio=112_000_000,
                portfolio_date="2026-03-31",
                real_estate=810_000_000,
                cash=45_000_000,
                liabilities=198_000_000,
                items=[_re_item("home-1", 810_000_000, valuation_date="2026-03-20")],
            ),
        ]
        attr_payload = {
            "available": True,
            "baseline_date": "2026-02-27",
            "ending_date": "2026-03-31",
            "starting_value": 100_000_000.0,
            "ending_value": 112_000_000.0,
            "components": [
                {"key": "external_flow", "label": "순입출금", "amount": 5_000_000.0},
                {"key": "price", "label": "가격 변화", "amount": 6_000_000.0},
                {"key": "fx", "label": "환율 변화", "amount": 800_000.0},
                {"key": "combined", "label": "가격·환율 미분리", "amount": 0.0},
                {"key": "dividend", "label": "기록한 배당", "amount": 300_000.0},
                {"key": "interest", "label": "이자 수입", "amount": 50_000.0},
                {"key": "other_income", "label": "기타 수입", "amount": 20_000.0},
                {"key": "fee", "label": "기록한 수수료·세금", "amount": -100_000.0},
                {"key": "unclassified", "label": "매매·기타 미분류", "amount": -70_000.0},
            ],
        }

        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock(return_value=attr_payload)) as mock_attr:
            report = await monthly_report(SUB, "2026-03", rows)

        mock_attr.assert_awaited_once_with(SUB, "2026-02-28", "2026-03-31")
        self._assert_exact_reconciliation(report)
        self.assertEqual(report["month"], "2026-03")
        self.assertFalse(report["partial"])
        self.assertEqual(report["start_date"], "2026-02-28")
        self.assertEqual(report["end_date"], "2026-03-31")
        self.assertEqual(report["starting_value"], 750_000_000)
        self.assertEqual(report["ending_value"], 769_000_000)
        self.assertEqual(report["change"], 19_000_000)

        by_key = {c["key"]: c["amount"] for c in report["components"]}
        self.assertEqual(by_key["portfolio_price"], 6_000_000)
        self.assertEqual(by_key["portfolio_fx"], 800_000)
        self.assertEqual(by_key["portfolio_dividend"], 300_000)
        self.assertEqual(by_key["portfolio_interest"], 50_000)
        self.assertEqual(by_key["portfolio_other_income"], 20_000)
        self.assertEqual(by_key["portfolio_fee"], -100_000)
        self.assertEqual(by_key["real_estate_valuation"], 10_000_000)
        self.assertEqual(by_key["unclassified"], 1_930_000)
        self.assertNotIn("external_flow", by_key)
        self.assertNotIn("portfolio_combined", by_key)

        cats = {c["key"]: c for c in report["categories"]}
        self.assertEqual(cats["portfolio"]["change"], 12_000_000)
        self.assertEqual(cats["real_estate"]["change"], 10_000_000)
        self.assertEqual(cats["cash"]["change"], -5_000_000)
        self.assertEqual(cats["liability"]["starting_value"], -200_000_000)
        self.assertEqual(cats["liability"]["ending_value"], -198_000_000)
        self.assertEqual(cats["liability"]["change"], 2_000_000)
        self.assertEqual(cats["portfolio"]["label"], "투자 포트폴리오")
        self.assertEqual(cats["liability"]["label"], "대출·부채")

    async def test_first_month_uses_first_usable_in_month_with_partial_flag(self):
        rows = [
            _row("2026-03-10", portfolio=50_000_000, portfolio_date="2026-03-10", cash=10_000_000),
            _row("2026-03-31", portfolio=53_000_000, portfolio_date="2026-03-31", cash=12_000_000),
        ]
        attr_payload = {
            "available": True,
            "baseline_date": "2026-03-10",
            "ending_date": "2026-03-31",
            "starting_value": 50_000_000,
            "ending_value": 53_000_000,
            "components": [{"key": "price", "label": "가격 변화", "amount": 3_000_000}],
        }

        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock(return_value=attr_payload)) as mock_attr:
            report = await monthly_report(SUB, "2026-03", rows)

        mock_attr.assert_awaited_once_with(SUB, "2026-03-11", "2026-03-31")
        self._assert_exact_reconciliation(report)
        self.assertTrue(report["partial"])
        self.assertEqual(report["start_date"], "2026-03-10")
        self.assertEqual(report["end_date"], "2026-03-31")
        self.assertTrue(any("2026-02-28" in note for note in report["notes"]))
        by_key = {c["key"]: c["amount"] for c in report["components"]}
        self.assertEqual(by_key, {"portfolio_price": 3_000_000, "unclassified": 2_000_000})

    async def test_does_not_fabricate_prior_month_end_from_earlier_day_or_unusable_last_day(self):
        rows = [
            _row("2026-02-25", portfolio=40_000_000, portfolio_date="2026-02-25", cash=10_000_000),
            _row("2026-02-28", portfolio=None, portfolio_date=None, cash=10_000_000, net_worth=None, assets=None, status="partial"),
            _row("2026-03-02", portfolio=42_000_000, portfolio_date="2026-03-02", cash=10_000_000),
            _row("2026-03-31", portfolio=45_000_000, portfolio_date="2026-03-31", cash=11_000_000),
        ]
        attr_payload = {
            "available": True,
            "baseline_date": "2026-03-02",
            "ending_date": "2026-03-31",
            "starting_value": 42_000_000,
            "ending_value": 45_000_000,
            "components": [{"key": "price", "label": "가격 변화", "amount": 3_000_000}],
        }

        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock(return_value=attr_payload)) as mock_attr:
            report = await monthly_report(SUB, "2026-03", rows)

        mock_attr.assert_awaited_once_with(SUB, "2026-03-03", "2026-03-31")
        self._assert_exact_reconciliation(report)
        self.assertTrue(report["partial"])
        self.assertEqual(report["start_date"], "2026-03-02")
        self.assertEqual(report["starting_value"], 52_000_000)

    async def test_leap_year_and_year_boundary_use_exact_prior_month_last_day(self):
        leap_rows = [
            _row("2024-02-28", portfolio=0, cash=10_000_000),
            _row("2024-02-29", portfolio=0, cash=11_000_000),
            _row("2024-03-31", portfolio=0, cash=15_000_000),
        ]
        leap_report = await monthly_report(SUB, "2024-03", leap_rows)
        self._assert_exact_reconciliation(leap_report)
        self.assertFalse(leap_report["partial"])
        self.assertEqual(leap_report["start_date"], "2024-02-29")
        self.assertEqual(leap_report["change"], 4_000_000)

        jan_rows = [
            _row("2025-12-31", portfolio=0, cash=20_000_000),
            _row("2026-01-31", portfolio=0, cash=23_000_000),
        ]
        jan_report = await monthly_report(SUB, "2026-01", jan_rows)
        self._assert_exact_reconciliation(jan_report)
        self.assertFalse(jan_report["partial"])
        self.assertEqual(jan_report["start_date"], "2025-12-31")
        self.assertEqual(jan_report["change"], 3_000_000)

    async def test_missing_data_and_unavailable_cases_return_notes(self):
        empty = await monthly_report(SUB, "2026-03", [])
        self.assertFalse(empty["available"])
        self.assertTrue(empty["notes"])
        self.assertEqual(empty["components"], [])
        self.assertEqual(empty["categories"], [])

        only_null = await monthly_report(
            SUB,
            "2026-03",
            [_row("2026-03-15", portfolio=None, net_worth=None, assets=None, status="partial")],
        )
        self.assertFalse(only_null["available"])
        self.assertTrue(only_null["notes"])

        single_day_no_prior = await monthly_report(
            SUB,
            "2026-03",
            [_row("2026-03-31", portfolio=10_000_000, portfolio_date="2026-03-31")],
        )
        self.assertFalse(single_day_no_prior["available"])
        self.assertTrue(single_day_no_prior["notes"])

        with self.assertRaises(ValueError):
            await monthly_report(SUB, "2026-13", [])

    async def test_partial_month_trailing_gap_and_stale_status_set_partial_flag(self):
        rows = [
            _row("2026-02-28", portfolio=100_000_000, portfolio_date="2026-02-27", cash=20_000_000),
            _row("2026-03-15", portfolio=100_000_000, portfolio_date="2026-02-27", cash=25_000_000, status="stale"),
            _row("2026-03-31", portfolio=None, portfolio_date=None, cash=25_000_000, net_worth=None, assets=None, status="partial"),
        ]
        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock()) as mock_attr:
            report = await monthly_report(SUB, "2026-03", rows)

        mock_attr.assert_not_awaited()
        self._assert_exact_reconciliation(report)
        self.assertTrue(report["partial"])
        self.assertEqual(report["start_date"], "2026-02-28")
        self.assertEqual(report["end_date"], "2026-03-15")
        self.assertEqual(report["change"], 5_000_000)
        self.assertTrue(any("이전 시점" in note for note in report["notes"]))
        self.assertTrue(any("2026-03-31" in note for note in report["notes"]))

    async def test_attribution_mismatch_or_unavailable_falls_back_cleanly_to_unclassified(self):
        rows = [
            _row("2026-02-28", portfolio=100_000_000, portfolio_date="2026-02-27", cash=10_000_000),
            _row("2026-03-31", portfolio=108_000_000, portfolio_date="2026-03-31", cash=10_000_000),
        ]

        bad_payloads = [
            {"available": False, "message": "NAV 부족"},
            {
                "available": True,
                "baseline_date": "2026-02-26",  # wrong baseline_date
                "ending_date": "2026-03-31",
                "starting_value": 100_000_000,
                "ending_value": 108_000_000,
                "components": [{"key": "price", "amount": 8_000_000}],
            },
            {
                "available": True,
                "baseline_date": "2026-02-27",
                "ending_date": "2026-03-31",
                "starting_value": 100_000_000,
                "ending_value": 108_000_500,  # amount mismatch > 1 KRW
                "components": [{"key": "price", "amount": 8_000_500}],
            },
            {
                "available": True,
                "baseline_date": "2026-02-27",
                "ending_date": "2026-03-31",
                "starting_value": 100_000_000,
                "ending_value": 108_000_000,
                "components": [
                    {"key": "price", "amount": 4_000_000},
                    {"key": "price", "amount": 4_000_000},  # duplicate recognized key
                ],
            },
        ]

        for payload in bad_payloads:
            with patch("services.portfolio.attribution.build_attribution", new=AsyncMock(return_value=payload)):
                report = await monthly_report(SUB, "2026-03", rows)
            self._assert_exact_reconciliation(report)
            self.assertTrue(report["partial"])
            self.assertEqual(report["components"], [
                {"key": "unclassified", "label": "저축·소비·이체·부채상환 등 미분류", "amount": 8_000_000}
            ])
            self.assertTrue(report["notes"])

        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock(side_effect=ValueError("미래 날짜"))):
            report = await monthly_report(SUB, "2026-03", rows)
        self._assert_exact_reconciliation(report)
        self.assertTrue(report["partial"])
        self.assertEqual(report["components"][0]["key"], "unclassified")
        self.assertEqual(report["components"][0]["amount"], 8_000_000)

    async def test_internal_transfers_and_new_items_do_not_double_count_or_fabricate_gains(self):
        # 1) Cash -> Portfolio transfer (20M) + Portfolio distribution -> Cash (3M)
        transfer_rows = [
            _row("2026-02-28", portfolio=100_000_000, portfolio_date="2026-02-27", cash=50_000_000),
            _row("2026-03-31", portfolio=117_000_000, portfolio_date="2026-03-31", cash=33_000_000),
        ]
        transfer_attr = {
            "available": True,
            "baseline_date": "2026-02-27",
            "ending_date": "2026-03-31",
            "starting_value": 100_000_000,
            "ending_value": 117_000_000,
            "components": [
                {"key": "external_flow", "label": "순입출금", "amount": 20_000_000},
                {"key": "distribution", "label": "분배금 지급", "amount": -3_000_000},
                {"key": "price", "label": "가격 변화", "amount": 0},
                {"key": "fx", "label": "환율 변화", "amount": 0},
                {"key": "dividend", "label": "기록한 배당", "amount": 0},
                {"key": "fee", "label": "기록한 수수료·세금", "amount": 0},
                {"key": "unclassified", "label": "매매·기타 미분류", "amount": 0},
            ],
        }
        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock(return_value=transfer_attr)):
            report = await monthly_report(SUB, "2026-03", transfer_rows)

        self._assert_exact_reconciliation(report)
        self.assertFalse(report["partial"])
        self.assertEqual(report["change"], 0)
        self.assertEqual(len(report["components"]), 1)
        self.assertEqual(report["components"][0]["key"], "unclassified")
        self.assertEqual(report["components"][0]["amount"], 0)
        self.assertTrue(any("입출금" in note for note in report["notes"]))

        # 2) Buying a new real estate property with cash + mortgage (plus debt repayment & reclassified item)
        purchase_rows = [
            _row(
                "2026-02-28",
                portfolio=0,
                cash=220_000_000,
                real_estate=0,
                liabilities=50_000_000,
                extra_categories={"other": 10_000_000},
                items=[
                    {"asset_id": "reclass-1", "category": "other", "name": "분양권", "amount": 10_000_000, "valuation_date": "2026-02-01"},
                ],
            ),
            _row(
                "2026-03-31",
                portfolio=0,
                cash=10_000_000,
                real_estate=510_000_000,
                liabilities=340_000_000,
                items=[
                    _re_item("home-new", 500_000_000, name="신규 매입 아파트", valuation_date="2026-03-15"),
                    _re_item("reclass-1", 10_000_000, name="분양권->부동산", valuation_date="2026-03-20"),
                ],
            ),
        ]
        purchase_report = await monthly_report(SUB, "2026-03", purchase_rows)
        self._assert_exact_reconciliation(purchase_report)
        self.assertFalse(purchase_report["partial"])
        self.assertEqual(purchase_report["change"], 0)
        comp_keys = [c["key"] for c in purchase_report["components"]]
        self.assertNotIn("real_estate_valuation", comp_keys)
        self.assertEqual(purchase_report["components"][0]["amount"], 0)

    async def test_negative_balances_net_worth_and_negative_real_estate_valuation(self):
        rows = [
            _row(
                "2026-02-28",
                portfolio=-5_000_000,
                portfolio_date="2026-02-27",
                real_estate=300_000_000,
                cash=-2_000_000,
                liabilities=350_000_000,
                items=[_re_item("apt-1", 300_000_000)],
                liability_signed=True,  # already signed negative in categories
            ),
            _row(
                "2026-03-31",
                portfolio=-2_000_000,
                portfolio_date="2026-03-31",
                real_estate=285_000_000,
                cash=1_000_000,
                liabilities=340_000_000,
                items=[_re_item("apt-1", 285_000_000)],
                liability_signed=False,  # unsigned positive in categories
            ),
        ]
        attr_payload = {
            "available": True,
            "baseline_date": "2026-02-27",
            "ending_date": "2026-03-31",
            "starting_value": -5_000_000,
            "ending_value": -2_000_000,
            "components": [
                {"key": "price", "label": "가격 변화", "amount": 2_500_000},
                {"key": "fee", "label": "기록한 수수료·세금", "amount": -500_000},
                {"key": "external_flow", "label": "순입출금", "amount": 1_000_000},
            ],
        }
        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock(return_value=attr_payload)):
            report = await monthly_report(SUB, "2026-03", rows)

        self._assert_exact_reconciliation(report)
        self.assertFalse(report["partial"])
        self.assertEqual(report["starting_value"], -57_000_000)
        self.assertEqual(report["ending_value"], -56_000_000)
        self.assertEqual(report["change"], 1_000_000)

        by_key = {c["key"]: c["amount"] for c in report["components"]}
        self.assertEqual(by_key["portfolio_price"], 2_500_000)
        self.assertEqual(by_key["portfolio_fee"], -500_000)
        self.assertEqual(by_key["real_estate_valuation"], -15_000_000)
        self.assertEqual(by_key["unclassified"], 14_000_000)

        cats = {c["key"]: c for c in report["categories"]}
        self.assertEqual(cats["portfolio"]["starting_value"], -5_000_000)
        self.assertEqual(cats["portfolio"]["ending_value"], -2_000_000)
        self.assertEqual(cats["cash"]["starting_value"], -2_000_000)
        self.assertEqual(cats["cash"]["ending_value"], 1_000_000)
        self.assertEqual(cats["liability"]["starting_value"], -350_000_000)
        self.assertEqual(cats["liability"]["ending_value"], -340_000_000)
        self.assertEqual(cats["liability"]["change"], 10_000_000)

    async def test_rounding_fractional_attribution_reconciles_to_exact_krw(self):
        rows = [
            _row("2026-02-28", portfolio=10_000_000, portfolio_date="2026-02-27", cash=5_000_000),
            _row("2026-03-31", portfolio=10_003_401, portfolio_date="2026-03-31", cash=5_000_000),
        ]
        # Endpoints differ by <= 0.4 KRW (valid rounding), and component fractions sum to 3401.0
        attr_payload = {
            "available": True,
            "baseline_date": "2026-02-27",
            "ending_date": "2026-03-31",
            "starting_value": 10_000_000.3,
            "ending_value": 10_003_401.3,
            "components": [
                {"key": "price", "label": "가격 변화", "amount": 1000.4},
                {"key": "fx", "label": "환율 변화", "amount": 2000.4},
                {"key": "dividend", "label": "기록한 배당", "amount": 500.5},
                {"key": "fee", "label": "기록한 수수료·세금", "amount": -100.5},
                {"key": "combined", "label": "가격·환율 미분리", "amount": 0.2},
            ],
        }
        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock(return_value=attr_payload)):
            report = await monthly_report(SUB, "2026-03", rows)

        self._assert_exact_reconciliation(report)
        self.assertFalse(report["partial"])
        self.assertEqual(report["change"], 3_401)
        by_key = {c["key"]: c["amount"] for c in report["components"]}
        # ROUND_HALF_UP: 1000.4->1000, 2000.4->2000, 500.5->501, -100.5->-101, 0.2->0 (omitted)
        self.assertEqual(by_key["portfolio_price"], 1_000)
        self.assertEqual(by_key["portfolio_fx"], 2_000)
        self.assertEqual(by_key["portfolio_dividend"], 501)
        self.assertEqual(by_key["portfolio_fee"], -101)
        self.assertNotIn("portfolio_combined", by_key)
        self.assertEqual(by_key["unclassified"], 1)

    async def test_integration_with_real_attribution_decompose_and_unsorted_rows(self):
        decomposed = decompose(
            nav=[
                {"date": "2026-02-27", "total_value": 10_000_000.0},
                {"date": "2026-03-31", "total_value": 11_350_000.0},
            ],
            stocks=[
                {
                    "date": "2026-02-27",
                    "stock_code": "AAPL",
                    "stock_name": "Apple",
                    "quantity": 10,
                    "unit_price": 1_000_000.0,
                    "market_value": 10_000_000.0,
                    "currency": "USD",
                    "fx_rate": 1300.0,
                },
                {
                    "date": "2026-03-31",
                    "stock_code": "AAPL",
                    "stock_name": "Apple",
                    "quantity": 10,
                    "unit_price": 1_100_000.0,
                    "market_value": 11_000_000.0,
                    "currency": "USD",
                    "fx_rate": 1350.0,
                },
            ],
            cashflows=[
                {"date": "2026-03-10", "applied_snapshot_date": "2026-03-10", "type": "deposit", "amount": 300_000.0},
            ],
            income=[
                {"date": "2026-03-20", "kind": "dividend", "amount_krw": 80_000.0},
                {"date": "2026-03-20", "kind": "fee", "amount_krw": 30_000.0},
            ],
        )
        attr_result = {
            "available": True,
            "requested_start": "2026-02-28",
            "requested_end": "2026-03-31",
            "baseline_mode": "before_period",
            **decomposed,
        }
        # Deliberately pass unsorted rows including out-of-month rows
        rows = [
            _row("2026-04-01", portfolio=12_000_000, portfolio_date="2026-04-01", cash=1_000_000),
            _row("2026-03-31", portfolio=11_350_000, portfolio_date="2026-03-31", cash=700_000),
            _row("2026-02-28", portfolio=10_000_000, portfolio_date="2026-02-27", cash=1_000_000),
        ]

        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock(return_value=attr_result)):
            report = await monthly_report(SUB, "2026-03", rows)

        self._assert_exact_reconciliation(report)
        self.assertFalse(report["partial"])
        self.assertEqual(report["change"], 1_050_000)
        by_key = {c["key"]: c["amount"] for c in report["components"]}
        self.assertGreater(by_key["portfolio_price"], 0)
        self.assertGreater(by_key["portfolio_fx"], 0)
        self.assertEqual(by_key["portfolio_dividend"], 80_000)
        self.assertEqual(by_key["portfolio_fee"], -30_000)
        # 300,000 cash -> brokerage deposit nets out to 0 in unclassified (leaving only sub-won rounding if any)
        self.assertLessEqual(abs(by_key["unclassified"]), 1)

    async def test_category_mismatch_is_flagged_and_still_reconciles_exactly(self):
        rows = [
            _row(
                "2026-02-28",
                portfolio=0,
                cash=10_000_000,
                net_worth=12_000_000,
                categories={"portfolio": 0, "cash": 10_000_000},
            ),
            _row(
                "2026-03-31",
                portfolio=0,
                cash=15_000_000,
                net_worth=15_000_000,
                categories={"portfolio": 0, "cash": 15_000_000},
            ),
        ]
        report = await monthly_report(SUB, "2026-03", rows)
        self._assert_exact_reconciliation(report)
        self.assertTrue(report["partial"])
        cats = {c["key"]: c for c in report["categories"]}
        self.assertEqual(cats["unclassified"]["starting_value"], 2_000_000)
        self.assertEqual(cats["unclassified"]["ending_value"], 0)
        self.assertEqual(cats["unclassified"]["change"], -2_000_000)
        self.assertTrue(any("카테고리" in note for note in report["notes"]))

    async def test_mixed_real_estate_matched_added_removed_and_combined_attribution(self):
        rows = [
            _row(
                "2026-02-28",
                portfolio=50_000_000,
                portfolio_date="2026-02-27",
                real_estate=1_200_000_000,
                cash=100_000_000,
                items=[
                    _re_item("home-1", 900_000_000, name="거주 주택"),
                    _re_item("villa-sold", 300_000_000, name="매도 빌라"),
                ],
            ),
            _row(
                "2026-03-31",
                portfolio=52_000_000,
                portfolio_date="2026-03-31",
                real_estate=1_320_000_000,
                cash=0,
                items=[
                    _re_item("home-1", 920_000_000, name="거주 주택"),
                    _re_item("apt-new", 400_000_000, name="신규 아파트"),
                ],
            ),
        ]
        attr_payload = {
            "available": True,
            "baseline_date": "2026-02-27",
            "ending_date": "2026-03-31",
            "starting_value": 50_000_000,
            "ending_value": 52_000_000,
            "components": [
                {"key": "combined", "label": "가격·환율 미분리", "amount": 2_000_000},
            ],
        }
        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock(return_value=attr_payload)):
            report = await monthly_report(SUB, "2026-03", rows)

        self._assert_exact_reconciliation(report)
        self.assertFalse(report["partial"])
        self.assertEqual(report["change"], 22_000_000)
        by_key = {c["key"]: c["amount"] for c in report["components"]}
        self.assertEqual(
            by_key,
            {
                "portfolio_combined": 2_000_000,
                "real_estate_valuation": 20_000_000,
                "unclassified": 0,  # +400M new apt - 300M sold villa - 100M cash = 0
            },
        )

    async def test_zero_net_worth_and_missing_or_reversed_portfolio_date(self):
        rows = [
            _row(
                "2026-02-28",
                portfolio=20_000_000,
                portfolio_date=None,
                cash=30_000_000,
                liabilities=50_000_000,  # net_worth == 0
            ),
            _row(
                "2026-03-31",
                portfolio=25_000_000,
                portfolio_date="2026-03-31",
                cash=25_000_000,
                liabilities=50_000_000,  # net_worth == 0
            ),
        ]
        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock()) as mock_attr:
            report = await monthly_report(SUB, "2026-03", rows)

        mock_attr.assert_not_awaited()
        self._assert_exact_reconciliation(report)
        self.assertTrue(report["partial"])
        self.assertEqual(report["starting_value"], 0)
        self.assertEqual(report["ending_value"], 0)
        self.assertEqual(report["change"], 0)
        self.assertTrue(any("투자 정산일" in note for note in report["notes"]))

        reversed_rows = [
            _row("2026-02-28", portfolio=20_000_000, portfolio_date="2026-03-10"),
            _row("2026-03-31", portfolio=22_000_000, portfolio_date="2026-03-05"),
        ]
        with patch("services.portfolio.attribution.build_attribution", new=AsyncMock()) as mock_attr:
            reversed_report = await monthly_report(SUB, "2026-03", reversed_rows)
        mock_attr.assert_not_awaited()
        self._assert_exact_reconciliation(reversed_report)
        self.assertTrue(reversed_report["partial"])
        self.assertEqual(reversed_report["components"][0]["amount"], 2_000_000)
