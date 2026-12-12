"""Household plan + daily close + report, through the HTTP handlers on SQLite."""

from datetime import date, datetime
from unittest.mock import patch

from _harness import TempDbMixin, seed_user
from fastapi import HTTPException

from domain.timeutil import KST
from repositories import household_assets as repo
from routes import household_assets as api
from services import household_history as history

SUB = "household-roundtrip"


def plan(amount):
    return {"items": [
        {"asset_id": "home", "name": "집", "category": "real_estate", "amount": amount,
         "valuation_date": "2026-01-30"},
        {"asset_id": "loan", "name": "대출", "category": "liability", "amount": 30,
         "valuation_date": "2026-01-30"},
    ]}


class HouseholdHistoryTests(TempDbMixin):
    async def seed(self):
        await seed_user(sub=SUB)
        self.enterContext(patch.object(api, "get_current_user", return_value={"google_sub": SUB}))
        self.enterContext(patch.object(api, "today_kst", return_value=date(2026, 2, 1)))
        self.clock = self.enterContext(patch.object(history, "now_kst"))
        self.clock.return_value = datetime(2026, 1, 31, 23, 59, tzinfo=KST)

    async def test_midnight_then_same_day_replacement_and_monthly_close(self):
        await api.save_household_assets(None, plan(100))
        self.clock.return_value = datetime(2026, 2, 1, 0, 1, tzinfo=KST)
        await api.save_household_assets(None, plan(110))
        await api.save_household_assets(None, plan(120))
        self.assertEqual(await history.capture_all(), 0)
        rows = (await api.get_history(None))["days"]
        self.assertEqual([(r["date"], r["net_worth"]) for r in rows],
                         [("2026-01-31", 70), ("2026-02-01", 90)])
        self.assertNotIn("items", rows[0])
        report = await api.get_monthly(None, "2026-02")
        self.assertEqual(len(report["days"]), 1)
        self.assertEqual(report["days"][0]["items"][0]["amount"], 120)
        self.assertEqual(report["report"]["change"], 20)
        self.assertEqual(report["report"]["components"][0]["key"], "real_estate_valuation")
        self.assertFalse((await api.get_monthly(None, "2026-01"))["report"]["available"])

    async def test_snapshot_failure_rolls_back_entire_edit_and_conflict_keeps_newer_version(self):
        first = await api.save_household_assets(None, plan(100))
        with patch.object(repo, "save_daily_snapshot", side_effect=ValueError("write failed")):
            with self.assertRaises(ValueError):
                await api.save_household_assets(None, plan(110))
        with self.assertRaises(HTTPException) as exc:
            await api.save_household_assets(None, {**plan(120), "updated_at": None})
        self.assertEqual(exc.exception.status_code, 409)
        self.assertEqual(await api.get_household_assets(None), first)
        self.assertEqual((await api.get_history(None))["days"][0]["net_worth"], 70)

    async def test_missing_settlement_never_implies_zero(self):
        with patch.object(history.household_portfolio, "settled_portfolio",
                          return_value={"value": None, "date": None, "status": "partial"}):
            await api.save_household_assets(None, plan(100))
        row = (await api.get_history(None))["days"][0]
        self.assertIsNone(row["net_worth"])
        self.assertIsNone(row["assets"])
        self.assertEqual(row["liabilities"], 30)
        self.assertEqual(row["status"], "partial")

    async def test_invalid_or_future_dates_do_not_create_history(self):
        for month in ["2026-03", "2026-13", "2026-2", "2025-00"]:
            with self.assertRaises(HTTPException) as exc:
                await api.get_monthly(None, month)
            self.assertEqual(exc.exception.status_code, 400)
        for day in ["2025-02-29", "2026-02-02", "20260201"]:
            data = plan(100)
            data["items"][0]["valuation_date"] = day
            with self.assertRaises(HTTPException) as exc:
                await api.save_household_assets(None, data)
            self.assertEqual(exc.exception.status_code, 400)
        self.assertEqual((await api.get_history(None))["days"], [])
