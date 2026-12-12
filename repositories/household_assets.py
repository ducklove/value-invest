"""Persistence for household assets, retirement profile, and daily snapshots."""

from __future__ import annotations

import json
import re
from datetime import date, datetime

from domain.timeutil import now_kst
from repositories import db as db_repo

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# Repository layer deliberately stays below services (dependency policy).  The
# values mirror the schema defaults; the service owns source labels/metadata.
_DEFAULT_RETIREMENT_PROFILE = {
    "household_type": "couple",
    "current_age": None,
    "retirement_age": 65,
    "plan_to_age": 90,
    "monthly_spending": 2_981_000,
    "monthly_public_pension": 0,
    "monthly_other_income": 0,
    "monthly_contribution": 0,
    "annual_return_pct": 4.0,
    "inflation_pct": 2.0,
    "include_portfolio": True,
}


def _normalize_iso_date(value: object, *, field: str = "date") -> str | None:
    if value is None:
        return None
    if isinstance(value, date) and not isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if not _ISO_DATE_RE.fullmatch(text):
            raise ValueError(f"{field} must be YYYY-MM-DD, got {value!r}")
        date.fromisoformat(text)
        return text
    raise ValueError(f"{field} must be YYYY-MM-DD string, got {value!r}")


def _resolve_valuation_date(
    prev: dict | None,
    item: dict,
    *,
    today: str,
) -> str | None:
    explicit = _normalize_iso_date(item.get("valuation_date"), field="valuation_date")
    if explicit is not None:
        return explicit
    if prev is None:
        return today
    if int(prev.get("amount") or 0) == int(item["amount"]) and prev["category"] == item["category"]:
        return prev.get("valuation_date")
    return today


def _item_content_unchanged(prev: dict, item: dict, valuation_date: str | None) -> bool:
    return (
        prev["category"] == item["category"]
        and prev["name"] == item["name"]
        and prev["owner"] == item["owner"]
        and int(prev.get("amount") or 0) == int(item["amount"])
        and bool(prev.get("retirement_eligible")) == bool(item["retirement_eligible"])
        and prev.get("valuation_date") == valuation_date
    )


async def get_household_plan(google_sub: str) -> dict:
    db = await db_repo.get_db()
    cursor = await db.execute(
        """SELECT asset_id, category, name, owner, amount, retirement_eligible,
                  sort_order, valuation_date, created_at, updated_at
           FROM household_assets
           WHERE google_sub = ?
           ORDER BY sort_order, created_at, asset_id""",
        (google_sub,),
    )
    items = []
    for row in await cursor.fetchall():
        item = dict(row)
        item["amount"] = int(item.get("amount") or 0)
        item["retirement_eligible"] = bool(item.get("retirement_eligible"))
        items.append(item)

    cursor = await db.execute(
        """SELECT household_type, current_age, retirement_age, plan_to_age,
                  monthly_spending, monthly_public_pension, monthly_other_income,
                  monthly_contribution, annual_return_pct, inflation_pct,
                  include_portfolio, updated_at
           FROM household_retirement_profiles WHERE google_sub = ?""",
        (google_sub,),
    )
    row = await cursor.fetchone()
    retirement = dict(_DEFAULT_RETIREMENT_PROFILE)
    updated_at = None
    if row:
        saved = dict(row)
        updated_at = saved.pop("updated_at", None)
        saved["include_portfolio"] = (
            True if saved.get("include_portfolio") is None else bool(saved["include_portfolio"])
        )
        retirement.update(saved)
    return {"items": items, "retirement": retirement, "updated_at": updated_at}


async def replace_household_plan(google_sub: str, items: list[dict], retirement: dict) -> dict:
    current = now_kst()
    now = current.replace(tzinfo=None).isoformat()
    today = current.date().isoformat()
    prof = {**_DEFAULT_RETIREMENT_PROFILE, **retirement}
    include_portfolio = 1 if prof.get("include_portfolio") is None else int(bool(prof["include_portfolio"]))

    async with db_repo.transaction() as db:
        cursor = await db.execute(
            """SELECT asset_id, category, name, owner, amount, retirement_eligible,
                      sort_order, valuation_date, created_at, updated_at
               FROM household_assets
               WHERE google_sub = ?""",
            (google_sub,),
        )
        existing_by_id = {row["asset_id"]: dict(row) for row in await cursor.fetchall()}

        incoming_ids = {item["asset_id"] for item in items}
        removed_ids = [aid for aid in existing_by_id if aid not in incoming_ids]
        if removed_ids:
            placeholders = ",".join("?" for _ in removed_ids)
            await db.execute(
                f"DELETE FROM household_assets WHERE google_sub = ? AND asset_id IN ({placeholders})",
                (google_sub, *removed_ids),
            )

        rows_to_upsert = []
        for index, item in enumerate(items):
            asset_id = item["asset_id"]
            prev = existing_by_id.get(asset_id)
            valuation_date = _resolve_valuation_date(prev, item, today=today)
            if prev is None:
                created_at = now
                updated_at = now
            else:
                created_at = prev["created_at"]
                updated_at = (
                    prev["updated_at"]
                    if _item_content_unchanged(prev, item, valuation_date)
                    else now
                )
            rows_to_upsert.append(
                (
                    asset_id,
                    google_sub,
                    item["category"],
                    item["name"],
                    item["owner"],
                    int(item["amount"]),
                    int(bool(item["retirement_eligible"])),
                    index,
                    valuation_date,
                    created_at,
                    updated_at,
                )
            )

        if rows_to_upsert:
            await db.executemany(
                """INSERT INTO household_assets
                   (asset_id, google_sub, category, name, owner, amount,
                    retirement_eligible, sort_order, valuation_date, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(google_sub, asset_id) DO UPDATE SET
                     category = excluded.category,
                     name = excluded.name,
                     owner = excluded.owner,
                     amount = excluded.amount,
                     retirement_eligible = excluded.retirement_eligible,
                     sort_order = excluded.sort_order,
                     valuation_date = excluded.valuation_date,
                     created_at = excluded.created_at,
                     updated_at = excluded.updated_at""",
                rows_to_upsert,
            )

        await db.execute(
            """INSERT INTO household_retirement_profiles
               (google_sub, household_type, current_age, retirement_age, plan_to_age,
                monthly_spending, monthly_public_pension, monthly_other_income,
                monthly_contribution, annual_return_pct, inflation_pct,
                include_portfolio, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(google_sub) DO UPDATE SET
                 household_type = excluded.household_type,
                 current_age = excluded.current_age,
                 retirement_age = excluded.retirement_age,
                 plan_to_age = excluded.plan_to_age,
                 monthly_spending = excluded.monthly_spending,
                 monthly_public_pension = excluded.monthly_public_pension,
                 monthly_other_income = excluded.monthly_other_income,
                 monthly_contribution = excluded.monthly_contribution,
                 annual_return_pct = excluded.annual_return_pct,
                 inflation_pct = excluded.inflation_pct,
                 include_portfolio = excluded.include_portfolio,
                 updated_at = excluded.updated_at""",
            (
                google_sub,
                prof["household_type"],
                prof["current_age"],
                prof["retirement_age"],
                prof["plan_to_age"],
                prof["monthly_spending"],
                prof["monthly_public_pension"],
                prof["monthly_other_income"],
                prof["monthly_contribution"],
                prof["annual_return_pct"],
                prof["inflation_pct"],
                include_portfolio,
                now,
            ),
        )
    return await get_household_plan(google_sub)


async def save_daily_snapshot(google_sub: str, row: dict) -> dict:
    if not isinstance(row, dict):
        raise ValueError("snapshot row must be a dict")
    current = now_kst()
    now = current.replace(tzinfo=None).isoformat()
    today = current.date().isoformat()
    snap_date = _normalize_iso_date(row.get("date"), field="date") or today
    payload = dict(row)
    payload["date"] = snap_date
    payload_json = json.dumps(payload, ensure_ascii=False)
    async with db_repo.transaction() as db:
        await db.execute(
            """INSERT INTO household_daily_snapshots (google_sub, date, payload_json, updated_at)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(google_sub, date) DO UPDATE SET
                 payload_json = excluded.payload_json,
                 updated_at = excluded.updated_at""",
            (google_sub, snap_date, payload_json, now),
        )
    return payload


async def list_daily_snapshots(
    google_sub: str,
    start: str | None = None,
    end: str | None = None,
) -> list[dict]:
    db = await db_repo.get_db()
    clauses = ["google_sub = ?"]
    params: list[object] = [google_sub]
    if start is not None:
        clauses.append("date >= ?")
        params.append(start)
    if end is not None:
        clauses.append("date <= ?")
        params.append(end)
    where = " AND ".join(clauses)
    cursor = await db.execute(
        f"""SELECT date, payload_json
            FROM household_daily_snapshots
            WHERE {where}
            ORDER BY date ASC""",
        tuple(params),
    )
    rows: list[dict] = []
    for record in await cursor.fetchall():
        data = json.loads(record["payload_json"])
        if not isinstance(data, dict):
            data = {}
        data.setdefault("date", record["date"])
        rows.append(data)
    return rows


async def household_users() -> list[str]:
    db = await db_repo.get_db()
    cursor = await db.execute(
        """SELECT google_sub FROM user_portfolio
           UNION
           SELECT google_sub FROM household_assets
           UNION
           SELECT google_sub FROM household_retirement_profiles
           ORDER BY google_sub ASC"""
    )
    return [row["google_sub"] for row in await cursor.fetchall()]
