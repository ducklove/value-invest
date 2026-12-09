"""외부 프로젝트용 주문 API 키. 원문은 발급 때 한 번만 돌려주고 SHA-256 해시만 저장한다.

키는 한 계좌에 묶이며 주문당 최대 금액과 하루 주문 건수 한도를 가진다.
"""

import hashlib
import hmac
import secrets
from datetime import datetime, timezone

from repositories.broker_secrets import BrokerError
from repositories.db import get_db, transaction

PREFIX = "vio_"
_PUBLIC = "key_id,account_id,name,key_hint,max_order_amount,daily_order_limit,created_at,last_used_at,revoked_at"


class KeyNotFound(BrokerError):
    status_code = 404


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def digest(raw: str) -> str:
    return hashlib.sha256(raw.encode()).hexdigest()


async def create(user: str, account_id: str, *, name: str, max_order_amount: int, daily_order_limit: int) -> dict:
    raw = PREFIX + secrets.token_urlsafe(32)
    key_id = "okey-" + secrets.token_hex(8)
    now = _now()
    async with transaction() as db:
        await db.execute(
            "INSERT INTO order_api_keys (key_id,google_sub,account_id,name,key_hash,key_hint,max_order_amount,daily_order_limit,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (key_id, user, account_id, name, digest(raw), raw[-4:], max_order_amount, daily_order_limit, now))
    return {**await get(user, key_id), "key": raw}


async def get(user: str, key_id: str) -> dict:
    db = await get_db()
    row = await (await db.execute(f"SELECT {_PUBLIC} FROM order_api_keys WHERE google_sub=? AND key_id=?",
                                  (user, key_id))).fetchone()
    if not row:
        raise KeyNotFound("주문 API 키를 찾을 수 없습니다.")
    return dict(row)


async def list_for(user: str) -> list[dict]:
    db = await get_db()
    rows = await (await db.execute(f"SELECT {_PUBLIC} FROM order_api_keys WHERE google_sub=? ORDER BY created_at DESC",
                                   (user,))).fetchall()
    return [dict(row) for row in rows]


async def revoke(user: str, key_id: str) -> None:
    await get(user, key_id)
    async with transaction() as db:
        await db.execute("UPDATE order_api_keys SET revoked_at=COALESCE(revoked_at, ?) WHERE google_sub=? AND key_id=?",
                         (_now(), user, key_id))


async def authenticate(raw: str) -> dict | None:
    """유효한 키면 소유자·계좌·한도를 돌려준다. 폐기된 키·형식이 다른 값은 None."""
    if not raw.startswith(PREFIX) or len(raw) > 200:
        return None
    hashed = digest(raw)
    db = await get_db()
    row = await (await db.execute(
        "SELECT key_id,google_sub,account_id,name,key_hash,max_order_amount,daily_order_limit FROM order_api_keys "
        "WHERE key_hash=? AND revoked_at IS NULL", (hashed,))).fetchone()
    if not row or not hmac.compare_digest(row["key_hash"], hashed):
        return None
    async with transaction() as db:
        await db.execute("UPDATE order_api_keys SET last_used_at=? WHERE key_id=?", (_now(), row["key_id"]))
    return {key: row[key] for key in ("key_id", "google_sub", "account_id", "name", "max_order_amount", "daily_order_limit")}
