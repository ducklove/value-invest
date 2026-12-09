"""분할 주문·교체 매매 텔레그램 제안 저장소. 계약: docs/algo-suggestions.md

상태 전이는 ``pending`` → ``accepting`` → ``accepted`` / ``failed``, 또는
``pending`` → ``dismissed`` / ``muted`` / ``expired`` 다.
``claim_accepting`` 은 SQLite 트랜잭션 안에서 조건부 UPDATE 로 단 한 번만 성공하므로
사용자가 버튼을 두 번 눌러도 주문 생성은 한 번만 일어난다.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any

from domain.timeutil import KST, now_kst
from repositories.db import get_db, transaction

_COLUMNS = (
    "suggestion_id, google_sub, account_id, kind, target_key, stock_code, stock_name,"
    " pair_code, pair_name, pair_kind, sell_role, param, metric, band, choices,"
    " status, result_kind, result_id, quiet_until, message_ref, created_at, decided_at"
)


def _ts(now: datetime | None = None) -> str:
    current = now if now is not None else now_kst()
    if current.tzinfo is None:
        current = current.replace(tzinfo=KST)
    else:
        current = current.astimezone(KST)
    return current.isoformat(timespec="seconds")


def kst_date_of(value: str | None) -> date | None:
    """ISO 타임스탬프 문자열의 KST 날짜."""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=KST)
    else:
        parsed = parsed.astimezone(KST)
    return parsed.date()


def _decode_json(raw: Any, default: Any) -> Any:
    if raw is None or raw == "":
        return default
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return default


def _row(row) -> dict[str, Any]:
    item = dict(row)
    item["band"] = _decode_json(item.get("band"), None)
    item["choices"] = _decode_json(item.get("choices"), {})
    item["message_ref"] = _decode_json(item.get("message_ref"), None)
    return item


async def create(
    google_sub: str,
    account_id: str,
    *,
    kind: str,
    target_key: str,
    stock_code: str,
    stock_name: str | None,
    pair_code: str | None,
    pair_name: str | None,
    pair_kind: str,
    sell_role: str | None,
    param: float,
    metric: float,
    band: dict[str, Any] | None,
    choices: dict[str, int],
    message_ref: dict[str, Any] | None = None,
    now: datetime | None = None,
) -> int:
    created_at = _ts(now)
    band_json = json.dumps(band, ensure_ascii=False) if band is not None else None
    choices_json = json.dumps(choices, ensure_ascii=False)
    ref_json = json.dumps(message_ref, ensure_ascii=False) if message_ref is not None else None
    async with transaction() as db:
        cursor = await db.execute(
            """
            INSERT INTO algo_suggestions (
                google_sub, account_id, kind, target_key, stock_code, stock_name,
                pair_code, pair_name, pair_kind, sell_role, param, metric, band,
                choices, status, message_ref, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
            """,
            (
                google_sub,
                account_id,
                kind,
                target_key,
                stock_code,
                stock_name,
                pair_code,
                pair_name,
                pair_kind,
                sell_role,
                float(param),
                float(metric),
                band_json,
                choices_json,
                ref_json,
                created_at,
            ),
        )
        return int(cursor.lastrowid)


async def get(suggestion_id: int) -> dict[str, Any] | None:
    db = await get_db()
    cursor = await db.execute(
        f"SELECT {_COLUMNS} FROM algo_suggestions WHERE suggestion_id = ?",
        (int(suggestion_id),),
    )
    row = await cursor.fetchone()
    return _row(row) if row else None


async def set_message_ref(suggestion_id: int, message_ref: dict[str, Any]) -> None:
    ref_json = json.dumps(message_ref, ensure_ascii=False)
    async with transaction() as db:
        await db.execute(
            "UPDATE algo_suggestions SET message_ref = ? WHERE suggestion_id = ?",
            (ref_json, int(suggestion_id)),
        )


async def delete(suggestion_id: int) -> None:
    """발송 실패한 미전송 제안을 정리한다."""
    async with transaction() as db:
        await db.execute(
            "DELETE FROM algo_suggestions WHERE suggestion_id = ?",
            (int(suggestion_id),),
        )


async def count_on_date(google_sub: str, day: date) -> int:
    """해당 KST 날짜에 만든 제안 건수."""
    db = await get_db()
    cursor = await db.execute(
        "SELECT created_at FROM algo_suggestions WHERE google_sub = ?",
        (google_sub,),
    )
    rows = await cursor.fetchall()
    return sum(1 for row in rows if kst_date_of(row["created_at"]) == day)


async def is_stock_in_cooldown(google_sub: str, stock_code: str, today: date, *, cooldown_days: int = 5) -> bool:
    """같은 보유 종목(stock_code)에 최근 ``cooldown_days`` 일 이내 제안 이력이 있는지 확인한다."""
    db = await get_db()
    cursor = await db.execute(
        "SELECT created_at FROM algo_suggestions"
        " WHERE google_sub = ? AND stock_code = ?"
        " ORDER BY suggestion_id DESC LIMIT 20",
        (google_sub, stock_code),
    )
    for row in await cursor.fetchall():
        created = kst_date_of(row["created_at"])
        if created is not None and (today - created).days < cooldown_days:
            return True
    return False


async def is_blocked(google_sub: str, target_key: str, today: date, *, cooldown_days: int = 5) -> bool:
    """같은 대상이 5일 쿨다운 또는 ``quiet_until``(포함) 안에 있는지 확인한다."""
    db = await get_db()
    cursor = await db.execute(
        "SELECT created_at, quiet_until FROM algo_suggestions"
        " WHERE google_sub = ? AND target_key = ?"
        " ORDER BY suggestion_id DESC LIMIT 20",
        (google_sub, target_key),
    )
    rows = await cursor.fetchall()
    today_ymd = today.strftime("%Y%m%d")
    for row in rows:
        quiet_until = row["quiet_until"]
        if quiet_until and str(quiet_until) >= today_ymd:
            return True
        created = kst_date_of(row["created_at"])
        if created is not None and (today - created).days < cooldown_days:
            return True
    return False


async def expire_old_pending(today: date, *, now: datetime | None = None) -> int:
    """오늘(KST) 이전에 만든 ``pending`` 제안을 ``expired`` 로 바꾼다."""
    db = await get_db()
    cursor = await db.execute(
        "SELECT suggestion_id, created_at FROM algo_suggestions WHERE status = 'pending'"
    )
    stale_ids = [
        int(row["suggestion_id"])
        for row in await cursor.fetchall()
        if (created := kst_date_of(row["created_at"])) is not None and created < today
    ]
    if not stale_ids:
        return 0
    decided_at = _ts(now)
    placeholders = ",".join("?" for _ in stale_ids)
    async with transaction() as wdb:
        res = await wdb.execute(
            f"UPDATE algo_suggestions SET status = 'expired', decided_at = ?"
            f" WHERE status = 'pending' AND suggestion_id IN ({placeholders})",
            (decided_at, *stale_ids),
        )
        return res.rowcount or 0


async def expire_one(suggestion_id: int, google_sub: str, *, now: datetime | None = None) -> bool:
    """단건 만료 처리(어제 제안을 눌렀을 때)."""
    decided_at = _ts(now)
    async with transaction() as db:
        cursor = await db.execute(
            "UPDATE algo_suggestions SET status = 'expired', decided_at = ?"
            " WHERE suggestion_id = ? AND google_sub = ? AND status = 'pending'",
            (decided_at, int(suggestion_id), google_sub),
        )
        return (cursor.rowcount or 0) == 1


async def claim_accepting(suggestion_id: int, google_sub: str, *, now: datetime | None = None) -> bool:
    """원자적 ``pending`` → ``accepting`` 전이. 중복 탭 중 단 한 번만 True."""
    decided_at = _ts(now)
    async with transaction() as db:
        cursor = await db.execute(
            "UPDATE algo_suggestions SET status = 'accepting', decided_at = ?"
            " WHERE suggestion_id = ? AND google_sub = ? AND status = 'pending'",
            (decided_at, int(suggestion_id), google_sub),
        )
        return (cursor.rowcount or 0) == 1


async def finish_accepted(
    suggestion_id: int,
    result_kind: str,
    result_id: int | None,
    *,
    now: datetime | None = None,
) -> None:
    decided_at = _ts(now)
    async with transaction() as db:
        await db.execute(
            "UPDATE algo_suggestions"
            " SET status = 'accepted', result_kind = ?, result_id = ?, decided_at = ?"
            " WHERE suggestion_id = ? AND status = 'accepting'",
            (result_kind, result_id, decided_at, int(suggestion_id)),
        )


async def finish_failed(suggestion_id: int, *, now: datetime | None = None) -> None:
    decided_at = _ts(now)
    async with transaction() as db:
        await db.execute(
            "UPDATE algo_suggestions SET status = 'failed', decided_at = ?"
            " WHERE suggestion_id = ? AND status = 'accepting'",
            (decided_at, int(suggestion_id)),
        )


async def decide_quiet(
    suggestion_id: int,
    google_sub: str,
    status: str,
    quiet_until: str,
    *,
    now: datetime | None = None,
) -> bool:
    """원자적 ``pending`` → ``dismissed``/``muted`` 전이와 ``quiet_until`` 저장."""
    if status not in ("dismissed", "muted"):
        raise ValueError(f"unsupported quiet status: {status}")
    decided_at = _ts(now)
    async with transaction() as db:
        cursor = await db.execute(
            "UPDATE algo_suggestions"
            " SET status = ?, quiet_until = ?, decided_at = ?"
            " WHERE suggestion_id = ? AND google_sub = ? AND status = 'pending'",
            (status, str(quiet_until), decided_at, int(suggestion_id), google_sub),
        )
        return (cursor.rowcount or 0) == 1
