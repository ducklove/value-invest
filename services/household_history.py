"""KST daily closing balances. Never project a current manual valuation onto past days."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from datetime import date, timedelta

from core.errors import AppError
from domain.timeutil import now_kst
from repositories import db
from repositories import household_assets as repo
from services import household_portfolio, household_report

logger = logging.getLogger(__name__)


def balance(day: str, items: list[dict], portfolio: dict) -> dict:
    value = portfolio["value"]
    categories = {"portfolio": value, "liability": 0}
    details = []
    for item in items:
        key = item["category"]
        categories[key] = categories.get(key, 0) + item["amount"]
        details.append({k: item.get(k) for k in ("asset_id", "name", "category", "amount", "valuation_date")})
    assets = net_worth = None
    if value is not None:
        assets = sum(amount for key, amount in categories.items() if key != "liability")
        net_worth = assets - categories["liability"]
    return {
        "date": day, "portfolio": value, "portfolio_date": portfolio["date"],
        "status": portfolio["status"], "assets": assets, "liabilities": categories["liability"],
        "net_worth": net_worth, "categories": categories, "items": details,
    }


async def capture_today(user: str) -> None:
    # Read the plan and settlement inside the upsert transaction so a concurrent
    # background job cannot overwrite a newer manual edit with its earlier read.
    async with db.transaction():
        day = now_kst().date().isoformat()
        plan = await repo.get_household_plan(user)
        settled = await household_portfolio.settled_portfolio(user, day)
        await repo.save_daily_snapshot(user, balance(day, plan["items"], settled))


async def history(user: str, month: str) -> dict:
    first = date.fromisoformat(month + "-01")
    start = (first - timedelta(days=1)).replace(day=1)
    end = (first.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
    async with db.read_snapshot():
        rows = await repo.list_daily_snapshots(user, start.isoformat(), end.isoformat())
        report = await household_report.monthly_report(user, month, rows)
    return {"report": report, "days": [r for r in rows if r["date"][:7] == month]}


async def capture_all() -> int:
    failures = 0
    for user in await repo.household_users():
        try:
            await capture_today(user)
        except (AppError, sqlite3.Error, ValueError, TypeError, KeyError, ArithmeticError):
            failures += 1
            logger.exception("가계 일별 결산 저장 실패")
    return failures


async def run_daily(stop: asyncio.Event) -> None:
    """Capture on startup and at 21:00 KST even on non-trading days."""
    while not stop.is_set():
        try:
            failures = await capture_all()
        except (AppError, sqlite3.Error, OSError):
            logger.exception("가계 결산 대상 조회 실패")
            failures = 1
        now = now_kst()
        target = now.replace(hour=21, minute=0, second=0, microsecond=0)
        if target <= now:
            target += timedelta(days=1)
        delay = (target - now).total_seconds()
        try:
            await asyncio.wait_for(stop.wait(), timeout=min(delay, 900) if failures else delay)
        except asyncio.TimeoutError:
            continue
