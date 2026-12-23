"""Portfolio accounts — multi-account phase 1.

A user may hold positions across several accounts (일반계좌 / ISA / 퇴직연금 /
배우자). Phase 1 introduces the ``portfolio_accounts`` table and an optional
``account_id`` on ``user_portfolio`` (nullable, defaulting to a per-user
"default" account via ``ensure_default_account``). Existing queries that
filter by ``google_sub`` alone keep working unchanged.

Design notes:

* **account_id shape.`` A caller-supplied stable id (e.g. ``"isa"``) is hashed
  with the user's ``google_sub`` so the stored PK is globally unique without
  leaking a raw user key — mirroring the default-account id scheme in
  ``ensure_default_account``.
* **Soft uniqueness.`` The DB UNIQUE(google_sub, name) prevents duplicate names,
  but (google_sub, account_id, stock_code) uniqueness on holdings is enforced in
  app code for now — SQLite can't add it via ALTER TABLE (deferred to a later
  table-rebuild phase). See the docs/broker-integration.md roadmap.
* **Deletion guard.`` Deleting an account re-parents its holdings to the user's
  default account rather than orphaning them (NULL account_id). The default
  account itself cannot be deleted.
"""

from __future__ import annotations

import hashlib
import json

import aiosqlite

from core.cache import now_iso
from core.errors import AppError
from repositories.db import get_db, transaction

# Account "type" taxonomy. 'general' is the default bucket created by the
# backfill; the rest are user-facing labels. Kept open — UI may add more later.
ALLOWED_ACCOUNT_TYPES = {"general", "isa", "pension", "spouse", "cash", "other"}

MAX_NAME_LENGTH = 40
DEFAULT_ACCOUNT_PREFIX = "default"


class AccountError(AppError):
    """User-facing account input/state error. Maps to HTTP 400 via AppError."""

    status_code = 400
    default_detail = "계좌 정보가 올바르지 않습니다."


def _make_account_id(google_sub: str, key: str) -> str:
    """Stable, globally-unique account id from user + caller key."""
    digest = hashlib.sha256(f"{google_sub}:{key}".encode("utf-8")).hexdigest()[:16]
    return f"acc-{digest}"


def _make_default_account_id(google_sub: str) -> str:
    """Stable default-account id for init_db's legacy holdings backfill."""
    suffix = hashlib.sha256(google_sub.encode("utf-8")).hexdigest()[:12]
    return f"{DEFAULT_ACCOUNT_PREFIX}-{suffix}"


async def ensure_default_account(db: aiosqlite.Connection, google_sub: str) -> None:
    """Ensure one default account exists and attach NULL-account holdings to it."""
    cursor = await db.execute(
        "SELECT account_id FROM portfolio_accounts WHERE google_sub = ? ORDER BY sort_order LIMIT 1",
        (google_sub,),
    )
    row = await cursor.fetchone()
    if row is not None:
        account_id = row["account_id"]
    else:
        account_id = _make_default_account_id(google_sub)
        now = now_iso()
        await db.execute(
            "INSERT OR IGNORE INTO portfolio_accounts "
            "(account_id, google_sub, name, type, sort_order, created_at, updated_at) "
            "VALUES (?, ?, ?, 'general', 0, ?, ?)",
            (account_id, google_sub, "기본 계좌", now, now),
        )
    await db.execute(
        "UPDATE user_portfolio SET account_id = ? WHERE google_sub = ? AND account_id IS NULL",
        (account_id, google_sub),
    )


async def list_accounts(google_sub: str) -> list[dict]:
    db = await get_db()
    cursor = await db.execute(
        "SELECT account_id, google_sub, name, type, sort_order, created_at, updated_at, broker_snapshot_json "
        "FROM portfolio_accounts WHERE google_sub = ? ORDER BY sort_order, created_at",
        (google_sub,),
    )
    result = [dict(r) for r in await cursor.fetchall()]
    for item in result:
        item["broker_snapshot"] = json.loads(item.pop("broker_snapshot_json"))
        link = await (await db.execute("SELECT account_ciphertext,account_mask,environment,last_sync_at,sync_error,balances_json,include_overseas,product,provider FROM broker_account_links WHERE google_sub=? AND account_id=?",
                                      (google_sub, item["account_id"]))).fetchone()
        item["broker"] = link["provider"] if link else None
        item["connection"] = dict(link) if link else None
        if link:
            from repositories.broker_secrets import decrypt
            item["connection"]["account_no"] = decrypt(item["connection"].pop("account_ciphertext"))
            activity_state = await (await db.execute(
                "SELECT error FROM broker_activity_state WHERE google_sub=? AND account_id=?",
                (google_sub, item["account_id"]))).fetchone()
            item["connection"]["activity_error"] = activity_state["error"] if activity_state else None
        count = await (await db.execute("SELECT COUNT(*) AS n FROM account_holdings WHERE google_sub=? AND account_id=?", (google_sub, item["account_id"]))).fetchone()
        item["holdings_count"] = count["n"]
    return result


async def get_account(google_sub: str, account_id: str) -> dict | None:
    db = await get_db()
    cursor = await db.execute(
        "SELECT account_id, google_sub, name, type, sort_order, created_at, updated_at "
        "FROM portfolio_accounts WHERE google_sub = ? AND account_id = ?",
        (google_sub, account_id),
    )
    row = await cursor.fetchone()
    return dict(row) if row else None


async def get_default_account_id(google_sub: str) -> str | None:
    """Return the user's lowest-sort_order account id, or None if none exist."""
    db = await get_db()
    cursor = await db.execute(
        "SELECT account_id FROM portfolio_accounts WHERE google_sub = ? ORDER BY sort_order LIMIT 1",
        (google_sub,),
    )
    row = await cursor.fetchone()
    return row["account_id"] if row else None


async def create_account(
    google_sub: str,
    *,
    name: str,
    type: str = "general",
    sort_order: int | None = None,
) -> dict:
    async with transaction():
        name = (name or "").strip()
        if not name:
            raise AccountError("계좌 이름을 입력하세요.")
        if len(name) > MAX_NAME_LENGTH:
            raise AccountError(f"계좌 이름은 {MAX_NAME_LENGTH}자 이하여야 합니다.")
        if type not in ALLOWED_ACCOUNT_TYPES:
            raise AccountError(f"계좌 종류는 {', '.join(sorted(ALLOWED_ACCOUNT_TYPES))} 중 하나여야 합니다.")

        db = await get_db()
        # sort_order 미지정 시 맨 뒤로.
        if sort_order is None:
            cursor = await db.execute(
                "SELECT COALESCE(MAX(sort_order), -1) + 1 AS next_order "
                "FROM portfolio_accounts WHERE google_sub = ?",
                (google_sub,),
            )
            row = await cursor.fetchone()
            sort_order = int(row["next_order"])

        now = now_iso()
        # 재시도 안전한 id 생성: 이름 기반 + nonce. 같은 이름으로 여러 번 만들어도
        # id 충돌이 나지 않게 초단위 nonce를 섞는다.
        raw_key = f"{name}:{sort_order}:{now}"
        account_id = _make_account_id(google_sub, raw_key)
        try:
            await db.execute(
                "INSERT INTO portfolio_accounts "
                "(account_id, google_sub, name, type, sort_order, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (account_id, google_sub, name, type, sort_order, now, now),
            )
        except Exception as exc:
            # UNIQUE(google_sub, name) 위반 가능 — 사용자 친화 메시지로 변환.
            if "UNIQUE" in str(exc) and "name" in str(exc).lower():
                raise AccountError("같은 이름의 계좌가 이미 있습니다.") from exc
            raise
        return {
            "account_id": account_id,
            "google_sub": google_sub,
            "name": name,
            "type": type,
            "sort_order": sort_order,
            "created_at": now,
            "updated_at": now,
        }


async def update_account(
    google_sub: str,
    account_id: str,
    *,
    name: str | None = None,
    type: str | None = None,
) -> dict:
    async with transaction():
        account = await get_account(google_sub, account_id)
        if not account:
            raise AccountError("계좌를 찾을 수 없습니다.")

        updates: list[str] = []
        params: list = []
        if name is not None:
            name = name.strip()
            if not name:
                raise AccountError("계좌 이름을 입력하세요.")
            if len(name) > MAX_NAME_LENGTH:
                raise AccountError(f"계좌 이름은 {MAX_NAME_LENGTH}자 이하여야 합니다.")
            updates.append("name = ?")
            params.append(name)
        if type is not None:
            if type not in ALLOWED_ACCOUNT_TYPES:
                raise AccountError(f"계좌 종류는 {', '.join(sorted(ALLOWED_ACCOUNT_TYPES))} 중 하나여야 합니다.")
            updates.append("type = ?")
            params.append(type)
        if not updates:
            return account

        updates.append("updated_at = ?")
        params.append(now_iso())
        params.extend([account_id, google_sub])

        db = await get_db()
        try:
            await db.execute(
                "UPDATE portfolio_accounts SET " + ", ".join(updates)
                + " WHERE account_id = ? AND google_sub = ?",
                params,
            )
        except Exception as exc:
            if "UNIQUE" in str(exc) and "name" in str(exc).lower():
                raise AccountError("같은 이름의 계좌가 이미 있습니다.") from exc
            raise
        return await get_account(google_sub, account_id)  # type: ignore[return-value]


async def delete_account(google_sub: str, account_id: str) -> None:
    """Delete an account, re-parenting its holdings to the user's default.

    The lowest-sort_order account is the default and cannot be deleted (it is
    the fallback bucket). Holdings on the deleted account move to the default.
    """
    async with transaction():
        default_id = await get_default_account_id(google_sub)
        if default_id is None:
            raise AccountError("삭제할 계좌가 없습니다.")
        if account_id == default_id:
            raise AccountError("기본 계좌는 삭제할 수 없습니다.")

        db = await get_db()
        # 보유 종목을 default 계좌로 재귀속 (orphan NULL 방지).
        held = await (await db.execute("SELECT 1 FROM account_holdings WHERE google_sub=? AND account_id=? LIMIT 1", (google_sub, account_id))).fetchone()
        linked = await (await db.execute("SELECT 1 FROM broker_account_links WHERE google_sub=? AND account_id=?", (google_sub, account_id))).fetchone()
        history = await (await db.execute("SELECT 1 FROM broker_transactions WHERE google_sub=? AND account_id=? "
                                          "UNION ALL SELECT 1 FROM broker_realized_pnl WHERE google_sub=? AND account_id=? "
                                          "UNION ALL SELECT 1 FROM broker_trade_fills WHERE google_sub=? AND account_id=? LIMIT 1",
                                          (google_sub, account_id) * 3)).fetchone()
        if history:
            raise AccountError("증권사 거래내역이 있는 계좌는 기록 보존을 위해 삭제할 수 없습니다.")
        if held or linked:
            raise AccountError("보유 잔고 또는 증권사 연결이 있는 계좌는 삭제할 수 없습니다. 잔고 정리와 연결 해제를 먼저 진행해 주세요.")
        await db.execute(
            "UPDATE user_portfolio SET account_id = ? WHERE google_sub = ? AND account_id = ?",
            (default_id, google_sub, account_id),
        )
        await db.execute(
            "DELETE FROM portfolio_accounts WHERE account_id = ? AND google_sub = ?",
            (account_id, google_sub),
        )


async def reorder_accounts(google_sub: str, ordered_ids: list[str]) -> list[dict]:
    """Set sort_order from the position of each id in ``ordered_ids``.

    Only ids belonging to ``google_sub`` are accepted; unknown ids are ignored
    rather than erroring so the UI can send a partial list safely.
    """
    async with transaction():
        if not ordered_ids:
            return await list_accounts(google_sub)
        db = await get_db()
        now = now_iso()
        for idx, aid in enumerate(ordered_ids):
            await db.execute(
                "UPDATE portfolio_accounts SET sort_order = ?, updated_at = ? "
                "WHERE account_id = ? AND google_sub = ?",
                (idx, now, aid, google_sub),
            )
        return await list_accounts(google_sub)
