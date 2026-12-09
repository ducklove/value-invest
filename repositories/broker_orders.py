"""국내주식 주문 원장. 전송 전에 행을 만들고 접수·거절·결과 불명으로 갱신한다.

체결 수량은 원장에 쌓지 않는다. 증권사 주문체결조회가 정본이며 화면은 그 결과를 원장과 합쳐 보여 준다.
"""

from datetime import datetime, timezone

import aiosqlite

from repositories.broker_secrets import BrokerError
from repositories.db import get_db, transaction

_FIELDS = frozenset({"broker_order_no", "child_order_nos", "state", "message", "stock_name"})
_COLUMNS = ("order_id,account_id,environment,source,client_order_id,stock_code,stock_name,side,order_type,quantity,"
            "price,order_date,venue,broker_order_no,child_order_nos,state,message,created_at,updated_at")


class OrderNotFound(BrokerError):
    status_code = 404


class DuplicateClientOrder(BrokerError):
    """같은 호출자가 같은 client_order_id로 다시 요청했다. 새 주문을 보내지 않는다."""

    status_code = 409


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


async def create(user: str, account_id: str, *, environment: str, source: str, api_key_id: str | None,
                 client_order_id: str | None, code: str, name: str | None, side: str, order_type: str,
                 quantity: int, price: float | None, order_date: str, venue: str = "KRX") -> int:
    now = _now()
    try:
        async with transaction() as db:
            cursor = await db.execute(
                "INSERT INTO broker_orders (google_sub,account_id,environment,source,api_key_id,client_order_id,stock_code,"
                "stock_name,side,order_type,quantity,price,order_date,venue,state,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (user, account_id, environment, source, api_key_id, client_order_id, code, name, side, order_type,
                 quantity, price, order_date, venue, "sending", now, now))
            return cursor.lastrowid
    except aiosqlite.IntegrityError:
        raise DuplicateClientOrder("이미 접수한 client_order_id입니다. 같은 주문을 다시 보내지 않습니다.") from None


async def update(order_id: int, **fields) -> None:
    unknown = set(fields) - _FIELDS
    if unknown:
        raise ValueError(f"알 수 없는 주문 필드: {sorted(unknown)}")
    if not fields:
        return
    columns = ",".join(f"{name}=?" for name in fields)
    async with transaction() as db:
        await db.execute(f"UPDATE broker_orders SET {columns},updated_at=? WHERE order_id=?", (*fields.values(), _now(), order_id))


async def get(user: str, order_id: int) -> dict:
    db = await get_db()
    row = await (await db.execute(f"SELECT {_COLUMNS} FROM broker_orders WHERE google_sub=? AND order_id=?",
                                  (user, order_id))).fetchone()
    if not row:
        raise OrderNotFound("주문 기록을 찾을 수 없습니다.")
    return dict(row)


async def by_client_id(user: str, source: str, client_order_id: str) -> dict | None:
    db = await get_db()
    row = await (await db.execute(f"SELECT {_COLUMNS} FROM broker_orders WHERE google_sub=? AND source=? AND client_order_id=?",
                                  (user, source, client_order_id))).fetchone()
    return dict(row) if row else None


async def for_day(user: str, account_id: str, order_date: str) -> list[dict]:
    db = await get_db()
    rows = await (await db.execute(
        f"SELECT {_COLUMNS} FROM broker_orders WHERE google_sub=? AND account_id=? AND order_date=? ORDER BY order_id DESC",
        (user, account_id, order_date))).fetchall()
    return [dict(row) for row in rows]


async def count_for_key(api_key_id: str, order_date: str) -> int:
    db = await get_db()
    row = await (await db.execute("SELECT COUNT(*) AS n FROM broker_orders WHERE api_key_id=? AND order_date=?",
                                  (api_key_id, order_date))).fetchone()
    return int(row["n"])


def numbers(order: dict) -> list[str]:
    """주문 1건의 NH 주문번호들: 원주문번호와 SOR 자주문번호(KRX·NXT)."""
    children = [part for part in str(order.get("child_order_nos") or "").split(",") if part]
    return [number for number in [order.get("broker_order_no"), *children] if number]


async def known_numbers(user: str, account_id: str, order_date: str) -> set[str]:
    db = await get_db()
    rows = await (await db.execute(
        "SELECT broker_order_no, child_order_nos FROM broker_orders WHERE google_sub=? AND account_id=? AND order_date=? "
        "AND broker_order_no IS NOT NULL", (user, account_id, order_date))).fetchall()
    return {number for row in rows for number in numbers(dict(row))}


async def match_number(user: str, account_id: str, order_no: str) -> dict | None:
    """체결 통보의 주문번호(원주문 또는 SOR 자주문)가 허브·API 주문이면 그 출처와 매매 방향을 돌려준다."""
    db = await get_db()
    row = await (await db.execute(
        "SELECT source, side, venue FROM broker_orders WHERE google_sub=? AND account_id=? "
        "AND (broker_order_no=? OR ','||COALESCE(child_order_nos,'')||',' LIKE '%,'||?||',%') ORDER BY order_id DESC LIMIT 1",
        (user, account_id, order_no, order_no))).fetchone()
    return {"source": row["source"], "side": row["side"], "venue": row["venue"]} if row else None
