"""Tests for household asset repository history, valuation dates, and snapshots."""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import aiosqlite
from _harness import TempDbMixin, seed_user

from domain.timeutil import KST
from repositories import bootstrap
from repositories import db as db_repo
from repositories import household_assets as household_repo

USER_A = "household-user-a"
USER_B = "household-user-b"
USER_PORTFOLIO_ONLY = "household-portfolio-only"
USER_PLAN_ONLY = "household-plan-only"
USER_PROFILE_ONLY = "household-profile-only"
USER_IDLE = "household-idle-user"


def _base_profile(**overrides) -> dict:
    profile = {
        "household_type": "couple",
        "current_age": 42,
        "retirement_age": 65,
        "plan_to_age": 90,
        "monthly_spending": 3_000_000,
        "monthly_public_pension": 1_200_000,
        "monthly_other_income": 200_000,
        "monthly_contribution": 1_000_000,
        "annual_return_pct": 4.5,
        "inflation_pct": 2.0,
    }
    profile.update(overrides)
    return profile


def _item(
    asset_id: str = "home-1",
    *,
    category: str = "real_estate",
    name: str = "거주 주택",
    owner: str = "household",
    amount: int = 900_000_000,
    retirement_eligible: bool = False,
    valuation_date: str | None = None,
    include_valuation_key: bool = True,
) -> dict:
    row = {
        "asset_id": asset_id,
        "category": category,
        "name": name,
        "owner": owner,
        "amount": amount,
        "retirement_eligible": retirement_eligible,
    }
    if include_valuation_key:
        row["valuation_date"] = valuation_date
    return row


class HouseholdSchemaMigrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_legacy_db_bootstrap_migrates_idempotently_without_data_loss(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "legacy.db"
            # Seed a legacy database with pre-phase-1 household tables.
            legacy = await aiosqlite.connect(db_path)
            await legacy.execute("PRAGMA foreign_keys = ON")
            try:
                await legacy.executescript(
                    """
                    CREATE TABLE users (
                        google_sub TEXT PRIMARY KEY,
                        email TEXT NOT NULL,
                        name TEXT NOT NULL,
                        picture TEXT,
                        email_verified INTEGER NOT NULL DEFAULT 0,
                        created_at TEXT NOT NULL,
                        last_login_at TEXT NOT NULL
                    );
                    CREATE TABLE household_assets (
                        asset_id TEXT PRIMARY KEY,
                        google_sub TEXT NOT NULL,
                        category TEXT NOT NULL,
                        name TEXT NOT NULL,
                        owner TEXT NOT NULL DEFAULT 'household',
                        amount INTEGER NOT NULL DEFAULT 0,
                        retirement_eligible INTEGER NOT NULL DEFAULT 0,
                        sort_order INTEGER NOT NULL DEFAULT 0,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
                    );
                    CREATE TABLE household_retirement_profiles (
                        google_sub TEXT PRIMARY KEY,
                        household_type TEXT NOT NULL DEFAULT 'couple',
                        current_age INTEGER,
                        retirement_age INTEGER NOT NULL DEFAULT 65,
                        plan_to_age INTEGER NOT NULL DEFAULT 90,
                        monthly_spending INTEGER NOT NULL DEFAULT 2981000,
                        monthly_public_pension INTEGER NOT NULL DEFAULT 0,
                        monthly_other_income INTEGER NOT NULL DEFAULT 0,
                        monthly_contribution INTEGER NOT NULL DEFAULT 0,
                        annual_return_pct REAL NOT NULL DEFAULT 4.0,
                        inflation_pct REAL NOT NULL DEFAULT 2.0,
                        updated_at TEXT NOT NULL,
                        FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
                    );
                    """
                )
                await legacy.executemany(
                    "INSERT INTO users (google_sub, email, name, picture, email_verified, created_at, last_login_at) "
                    "VALUES (?, ?, ?, '', 1, '2026-01-01T00:00:00', '2026-01-01T00:00:00')",
                    [(USER_A, "a@example.com", "A"), (USER_B, "b@example.com", "B")],
                )
                await legacy.execute(
                    """INSERT INTO household_assets
                       (asset_id, google_sub, category, name, owner, amount,
                        retirement_eligible, sort_order, created_at, updated_at)
                       VALUES ('home-1', ?, 'real_estate', '레거시 집', 'household', 700000000,
                               0, 0, '2026-01-05T10:00:00', '2026-01-05T10:00:00')""",
                    (USER_A,),
                )
                await legacy.execute(
                    """INSERT INTO household_retirement_profiles
                       (google_sub, monthly_spending, updated_at)
                       VALUES (?, 3500000, '2026-01-05T10:00:00')""",
                    (USER_A,),
                )
                await legacy.commit()
            finally:
                await legacy.close()

            with patch.object(db_repo, "DB_PATH", db_path):
                await bootstrap.close_db()
                try:
                    # Run full bootstrap migration twice to verify idempotency and zero data loss.
                    await bootstrap.init_db()
                    await bootstrap.init_db()

                    plan_a = await household_repo.get_household_plan(USER_A)
                    self.assertEqual(len(plan_a["items"]), 1)
                    legacy_item = plan_a["items"][0]
                    self.assertEqual(legacy_item["asset_id"], "home-1")
                    self.assertEqual(legacy_item["name"], "레거시 집")
                    self.assertEqual(legacy_item["amount"], 700_000_000)
                    self.assertIsNone(legacy_item["valuation_date"])
                    self.assertEqual(legacy_item["created_at"], "2026-01-05T10:00:00")
                    self.assertEqual(legacy_item["updated_at"], "2026-01-05T10:00:00")
                    self.assertEqual(plan_a["retirement"]["monthly_spending"], 3_500_000)
                    self.assertIs(plan_a["retirement"]["include_portfolio"], True)

                    # Composite PK allows User B to save the same asset_id without colliding with User A.
                    await household_repo.replace_household_plan(
                        USER_B,
                        [_item("home-1", name="B의 집", owner="self", amount=500_000_000, valuation_date="2026-03-01")],
                        _base_profile(include_portfolio=False),
                    )
                    # Rerun bootstrap again after data exists on migrated schema.
                    await bootstrap.init_db()

                    plan_a_after = await household_repo.get_household_plan(USER_A)
                    plan_b_after = await household_repo.get_household_plan(USER_B)
                    self.assertEqual(plan_a_after["items"][0]["name"], "레거시 집")
                    self.assertEqual(plan_a_after["items"][0]["created_at"], "2026-01-05T10:00:00")
                    self.assertEqual(plan_b_after["items"][0]["name"], "B의 집")
                    self.assertIs(plan_b_after["retirement"]["include_portfolio"], False)

                    # household_daily_snapshots table exists with PK(google_sub, date).
                    db = await db_repo.get_db()
                    cur = await db.execute("PRAGMA table_info(household_daily_snapshots)")
                    pk_cols = [r[1] for r in sorted((r for r in await cur.fetchall() if r[5] > 0), key=lambda r: r[5])]
                    self.assertEqual(pk_cols, ["google_sub", "date"])
                finally:
                    await bootstrap.close_db()


class HouseholdPlanRepositoryTests(TempDbMixin):
    async def seed(self):
        await seed_user(sub=USER_A, email="a@example.com", name="User A")
        await seed_user(sub=USER_B, email="b@example.com", name="User B")

    async def test_timestamps_and_valuation_date_rules_across_plan_saves(self):
        t1 = datetime(2026, 4, 10, 9, 0, 0, tzinfo=KST)
        t2 = datetime(2026, 4, 15, 14, 30, 0, tzinfo=KST)
        t3 = datetime(2026, 4, 20, 18, 0, 0, tzinfo=KST)

        with patch.object(household_repo, "now_kst", return_value=t1):
            saved1 = await household_repo.replace_household_plan(
                USER_A,
                [
                    _item("home-1", amount=900_000_000, valuation_date="2026-03-01"),
                    _item("cash-1", category="cash", name="예금", amount=50_000_000, include_valuation_key=False),
                    _item("loan-1", category="liability", name="주담대", amount=200_000_000, valuation_date=None),
                ],
                _base_profile(),
            )

        by_id1 = {row["asset_id"]: row for row in saved1["items"]}
        self.assertEqual(by_id1["home-1"]["valuation_date"], "2026-03-01")
        self.assertEqual(by_id1["cash-1"]["valuation_date"], "2026-04-10")
        self.assertEqual(by_id1["loan-1"]["valuation_date"], "2026-04-10")
        self.assertEqual(by_id1["home-1"]["created_at"], "2026-04-10T09:00:00")
        self.assertEqual(by_id1["home-1"]["updated_at"], "2026-04-10T09:00:00")

        # Second save at t2:
        # - home-1: completely unchanged (omitted valuation_date) -> keeps valuation_date, created_at, updated_at
        # - cash-1: renamed only (amount/category unchanged, omitted valuation_date) -> keeps valuation_date & created_at, updates updated_at
        # - loan-1: amount changed (omitted valuation_date) -> updates valuation_date to t2 KST date & updated_at, keeps created_at
        # - pension-1: newly added with omitted valuation_date -> valuation_date = t2 KST date, created_at = updated_at = t2
        with patch.object(household_repo, "now_kst", return_value=t2):
            saved2 = await household_repo.replace_household_plan(
                USER_A,
                [
                    _item("pension-1", category="pension", name="IRP", amount=30_000_000, valuation_date=None),
                    _item("home-1", amount=900_000_000, include_valuation_key=False),
                    _item("cash-1", category="cash", name="비상금 예금", amount=50_000_000, valuation_date=None),
                    _item("loan-1", category="liability", name="주담대", amount=190_000_000, valuation_date=None),
                ],
                _base_profile(),
            )

        by_id2 = {row["asset_id"]: row for row in saved2["items"]}
        # Unchanged home-1 preserved both timestamps & valuation_date even though sort_order shifted 0 -> 1.
        self.assertEqual(by_id2["home-1"]["sort_order"], 1)
        self.assertEqual(by_id2["home-1"]["valuation_date"], "2026-03-01")
        self.assertEqual(by_id2["home-1"]["created_at"], "2026-04-10T09:00:00")
        self.assertEqual(by_id2["home-1"]["updated_at"], "2026-04-10T09:00:00")

        # Renamed cash-1 kept valuation_date and created_at, bumped updated_at.
        self.assertEqual(by_id2["cash-1"]["valuation_date"], "2026-04-10")
        self.assertEqual(by_id2["cash-1"]["created_at"], "2026-04-10T09:00:00")
        self.assertEqual(by_id2["cash-1"]["updated_at"], "2026-04-15T14:30:00")

        # Amount-changed loan-1 updated valuation_date to KST today and bumped updated_at.
        self.assertEqual(by_id2["loan-1"]["valuation_date"], "2026-04-15")
        self.assertEqual(by_id2["loan-1"]["created_at"], "2026-04-10T09:00:00")
        self.assertEqual(by_id2["loan-1"]["updated_at"], "2026-04-15T14:30:00")

        # New pension-1 got t2 timestamps and valuation_date.
        self.assertEqual(by_id2["pension-1"]["valuation_date"], "2026-04-15")
        self.assertEqual(by_id2["pension-1"]["created_at"], "2026-04-15T14:30:00")
        self.assertEqual(by_id2["pension-1"]["updated_at"], "2026-04-15T14:30:00")

        # Third save at t3:
        # - cash-1 category changed with same amount & omitted valuation_date -> updates valuation_date to t3
        # - home-1 explicit valuation_date updated -> uses explicit date, bumps updated_at, keeps created_at
        with patch.object(household_repo, "now_kst", return_value=t3):
            saved3 = await household_repo.replace_household_plan(
                USER_A,
                [
                    _item("home-1", amount=900_000_000, valuation_date="2026-04-18"),
                    _item("cash-1", category="other", name="비상금 예금", amount=50_000_000, valuation_date=None),
                ],
                _base_profile(),
            )

        by_id3 = {row["asset_id"]: row for row in saved3["items"]}
        self.assertEqual(sorted(by_id3), ["cash-1", "home-1"])
        self.assertEqual(by_id3["home-1"]["valuation_date"], "2026-04-18")
        self.assertEqual(by_id3["home-1"]["created_at"], "2026-04-10T09:00:00")
        self.assertEqual(by_id3["home-1"]["updated_at"], "2026-04-20T18:00:00")
        self.assertEqual(by_id3["cash-1"]["valuation_date"], "2026-04-20")
        self.assertEqual(by_id3["cash-1"]["created_at"], "2026-04-10T09:00:00")
        self.assertEqual(by_id3["cash-1"]["updated_at"], "2026-04-20T18:00:00")

    async def test_legacy_null_valuation_date_stays_null_until_amount_or_date_changes(self):
        async with db_repo.transaction() as db:
            await db.execute(
                """INSERT INTO household_assets
                   (asset_id, google_sub, category, name, owner, amount,
                    retirement_eligible, sort_order, valuation_date, created_at, updated_at)
                   VALUES ('legacy-1', ?, 'real_estate', '구 주택', 'household', 600000000,
                           0, 0, NULL, '2025-12-01T08:00:00', '2025-12-01T08:00:00')""",
                (USER_A,),
            )

        t1 = datetime(2026, 5, 1, 10, 0, 0, tzinfo=KST)
        with patch.object(household_repo, "now_kst", return_value=t1):
            kept = await household_repo.replace_household_plan(
                USER_A,
                [_item("legacy-1", name="구 주택", amount=600_000_000, valuation_date=None)],
                _base_profile(),
            )
        row = kept["items"][0]
        self.assertIsNone(row["valuation_date"])
        self.assertEqual(row["created_at"], "2025-12-01T08:00:00")
        self.assertEqual(row["updated_at"], "2025-12-01T08:00:00")

        t2 = datetime(2026, 5, 2, 10, 0, 0, tzinfo=KST)
        with patch.object(household_repo, "now_kst", return_value=t2):
            changed = await household_repo.replace_household_plan(
                USER_A,
                [_item("legacy-1", name="구 주택", amount=650_000_000, valuation_date=None)],
                _base_profile(),
            )
        row2 = changed["items"][0]
        self.assertEqual(row2["valuation_date"], "2026-05-02")
        self.assertEqual(row2["created_at"], "2025-12-01T08:00:00")

    async def test_cross_user_asset_id_isolation(self):
        t_a = datetime(2026, 4, 1, 9, 0, 0, tzinfo=KST)
        t_b = datetime(2026, 4, 2, 11, 0, 0, tzinfo=KST)

        with patch.object(household_repo, "now_kst", return_value=t_a):
            await household_repo.replace_household_plan(
                USER_A,
                [_item("shared-id", name="A 주택", amount=900_000_000, valuation_date="2026-02-01")],
                _base_profile(include_portfolio=True),
            )
        with patch.object(household_repo, "now_kst", return_value=t_b):
            await household_repo.replace_household_plan(
                USER_B,
                [_item("shared-id", name="B 주택", amount=400_000_000, valuation_date="2026-03-15")],
                _base_profile(include_portfolio=False),
            )

        plan_a = await household_repo.get_household_plan(USER_A)
        plan_b = await household_repo.get_household_plan(USER_B)
        self.assertEqual(plan_a["items"][0]["name"], "A 주택")
        self.assertEqual(plan_a["items"][0]["amount"], 900_000_000)
        self.assertEqual(plan_a["items"][0]["valuation_date"], "2026-02-01")
        self.assertEqual(plan_a["items"][0]["created_at"], "2026-04-01T09:00:00")
        self.assertEqual(plan_b["items"][0]["name"], "B 주택")
        self.assertEqual(plan_b["items"][0]["amount"], 400_000_000)
        self.assertEqual(plan_b["items"][0]["valuation_date"], "2026-03-15")
        self.assertEqual(plan_b["items"][0]["created_at"], "2026-04-02T11:00:00")

        # Clearing User B's plan must not affect User A's item with the same asset_id.
        await household_repo.replace_household_plan(USER_B, [], _base_profile(include_portfolio=False))
        plan_a_after = await household_repo.get_household_plan(USER_A)
        self.assertEqual(len(plan_a_after["items"]), 1)
        self.assertEqual(plan_a_after["items"][0]["asset_id"], "shared-id")
        self.assertEqual(plan_a_after["items"][0]["updated_at"], "2026-04-01T09:00:00")

    async def test_retirement_include_portfolio_default_and_persistence(self):
        unsaved = await household_repo.get_household_plan(USER_A)
        self.assertIs(unsaved["retirement"]["include_portfolio"], True)

        saved_default = await household_repo.replace_household_plan(USER_A, [], _base_profile())
        self.assertIs(saved_default["retirement"]["include_portfolio"], True)

        saved_false = await household_repo.replace_household_plan(
            USER_A, [], _base_profile(include_portfolio=False)
        )
        self.assertIs(saved_false["retirement"]["include_portfolio"], False)
        fetched_false = await household_repo.get_household_plan(USER_A)
        self.assertIs(fetched_false["retirement"]["include_portfolio"], False)

        saved_true = await household_repo.replace_household_plan(
            USER_A, [], _base_profile(include_portfolio=True)
        )
        self.assertIs(saved_true["retirement"]["include_portfolio"], True)


class HouseholdDailySnapshotRepositoryTests(TempDbMixin):
    async def seed(self):
        for sub, email in (
            (USER_A, "a@example.com"),
            (USER_B, "b@example.com"),
            (USER_PORTFOLIO_ONLY, "pf@example.com"),
            (USER_PLAN_ONLY, "plan@example.com"),
            (USER_PROFILE_ONLY, "prof@example.com"),
            (USER_IDLE, "idle@example.com"),
        ):
            await seed_user(sub=sub, email=email, name=sub)

    async def test_daily_snapshot_idempotent_upsert_retains_previous_days_and_roundtrips(self):
        day1 = {
            "date": "2026-04-10",
            "portfolio": 120_000_000,
            "portfolio_date": "2026-04-10",
            "status": "settled",
            "assets": 1_020_000_000,
            "liabilities": 200_000_000,
            "net_worth": 820_000_000,
            "categories": {"portfolio": 120_000_000, "real_estate": 900_000_000, "liability": 200_000_000},
            "items": [{"asset_id": "home-1", "name": "거주 주택", "amount": 900_000_000, "valuation_date": "2026-03-01"}],
            "custom_meta": {"nested": [1, True, None, "한글"]},
        }
        day2_initial = {
            "date": "2026-04-11",
            "portfolio": 125_000_000,
            "net_worth": 825_000_000,
            "status": "stale",
        }
        day2_updated = {
            "date": "2026-04-11",
            "portfolio": 130_000_000,
            "net_worth": 830_000_000,
            "status": "settled",
            "extra_flag": False,
        }
        day3 = {
            "date": "2026-04-12",
            "portfolio": None,
            "net_worth": None,
            "status": "missing",
        }

        await household_repo.save_daily_snapshot(USER_A, day2_initial)
        await household_repo.save_daily_snapshot(USER_A, day1)
        await household_repo.save_daily_snapshot(USER_A, day3)
        # Same-day upsert replaces only 2026-04-11 without touching 2026-04-10 or 2026-04-12.
        await household_repo.save_daily_snapshot(USER_A, day2_updated)
        await household_repo.save_daily_snapshot(USER_A, day2_updated)

        # Inclusive ascending range.
        all_rows = await household_repo.list_daily_snapshots(USER_A, "2026-04-10", "2026-04-12")
        self.assertEqual([r["date"] for r in all_rows], ["2026-04-10", "2026-04-11", "2026-04-12"])
        self.assertEqual(all_rows[0], day1)
        self.assertEqual(all_rows[1], day2_updated)
        self.assertEqual(all_rows[2], day3)

        # Tight inclusive window excludes outside days.
        mid = await household_repo.list_daily_snapshots(USER_A, "2026-04-11", "2026-04-11")
        self.assertEqual(mid, [day2_updated])

        # Omitted date defaults to current KST date.
        with patch.object(household_repo, "now_kst", return_value=datetime(2026, 4, 15, 21, 0, 0, tzinfo=KST)):
            stored = await household_repo.save_daily_snapshot(USER_A, {"net_worth": 900_000_000})
        self.assertEqual(stored["date"], "2026-04-15")
        day15 = await household_repo.list_daily_snapshots(USER_A, "2026-04-15", "2026-04-15")
        self.assertEqual(day15, [{"date": "2026-04-15", "net_worth": 900_000_000}])

        # Invalid date format is rejected.
        with self.assertRaises(ValueError):
            await household_repo.save_daily_snapshot(USER_A, {"date": "2026/04/15", "net_worth": 1})

    async def test_daily_snapshot_user_isolation_and_cascade_delete(self):
        await household_repo.save_daily_snapshot(USER_A, {"date": "2026-04-10", "net_worth": 100})
        await household_repo.save_daily_snapshot(USER_B, {"date": "2026-04-10", "net_worth": 200})

        rows_a = await household_repo.list_daily_snapshots(USER_A, "2026-04-01", "2026-04-30")
        rows_b = await household_repo.list_daily_snapshots(USER_B, "2026-04-01", "2026-04-30")
        self.assertEqual(rows_a, [{"date": "2026-04-10", "net_worth": 100}])
        self.assertEqual(rows_b, [{"date": "2026-04-10", "net_worth": 200}])

        async with db_repo.transaction() as db:
            await db.execute("DELETE FROM users WHERE google_sub = ?", (USER_B,))

        self.assertEqual(
            await household_repo.list_daily_snapshots(USER_B, "2026-04-01", "2026-04-30"),
            [],
        )
        self.assertEqual(
            await household_repo.list_daily_snapshots(USER_A, "2026-04-01", "2026-04-30"),
            [{"date": "2026-04-10", "net_worth": 100}],
        )

    async def test_household_users_unions_portfolio_and_manual_plan_users(self):
        # Initially empty (idle users are excluded).
        self.assertEqual(await household_repo.household_users(), [])

        # Portfolio-only user.
        async with db_repo.transaction() as db:
            await db.execute(
                """INSERT INTO user_portfolio
                   (google_sub, stock_code, stock_name, quantity, avg_price, created_at, updated_at)
                   VALUES (?, '005930', '삼성전자', 10, 70000, '2026-04-01T09:00:00', '2026-04-01T09:00:00')""",
                (USER_PORTFOLIO_ONLY,),
            )
            # User A has both portfolio and manual plan -> must appear only once.
            await db.execute(
                """INSERT INTO user_portfolio
                   (google_sub, stock_code, stock_name, quantity, avg_price, created_at, updated_at)
                   VALUES (?, '005930', '삼성전자', 5, 70000, '2026-04-01T09:00:00', '2026-04-01T09:00:00')""",
                (USER_A,),
            )

        await household_repo.replace_household_plan(
            USER_A, [_item("a-1", amount=10_000_000)], _base_profile()
        )
        # Manual plan with items only.
        await household_repo.replace_household_plan(
            USER_PLAN_ONLY, [_item("p-1", amount=20_000_000)], _base_profile()
        )
        # Manual plan with saved profile (empty items list).
        await household_repo.replace_household_plan(USER_PROFILE_ONLY, [], _base_profile())

        users = await household_repo.household_users()
        self.assertEqual(
            users,
            sorted([USER_A, USER_PLAN_ONLY, USER_PORTFOLIO_ONLY, USER_PROFILE_ONLY]),
        )
        self.assertNotIn(USER_IDLE, users)
        self.assertNotIn(USER_B, users)
