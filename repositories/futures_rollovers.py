"""NH 주식선물 롤오버 주문 원장. 주문 전송 전에 행을 만들고 응답·체결 결과로 갱신한다."""

from datetime import datetime, timezone

from domain.futures_rollover import summarize
from repositories.broker_secrets import BrokerError
from repositories.db import get_db, transaction

_ORDER_FIELDS = frozenset({"broker_order_no", "cancel_order_no", "state", "filled_qty", "fill_price", "message"})


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


async def create(user: str, account_id: str, *, environment: str, mode: str, position_side: str, near: dict,
                 far: dict, quantity: int) -> int:
    now = _now()
    async with transaction() as db:
        cursor = await db.execute(
            "INSERT INTO futures_rollovers (google_sub,account_id,environment,mode,position_side,underlying_code,"
            "underlying_name,near_code,far_code,near_month,far_month,multiplier,requested_qty,status,created_at,updated_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (user, account_id, environment, mode, position_side, near["underlying"], near["underlying_name"],
             near["code"], far["code"], near["month"], far["month"], near["multiplier"], quantity, "needs_check", now, now))
        return cursor.lastrowid


async def add_order(rollover_id: int, *, leg: str, contract: str, side: str, quantity: int, price: float,
                    condition: str, order_date: str) -> int:
    now = _now()
    async with transaction() as db:
        cursor = await db.execute(
            "INSERT INTO futures_rollover_orders (rollover_id,leg,contract,side,quantity,price,condition,order_date,"
            "state,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (rollover_id, leg, contract, side, quantity, price, condition, order_date, "sending", now, now))
        return cursor.lastrowid


async def update_order(order_id: int, **fields) -> None:
    unknown = set(fields) - _ORDER_FIELDS
    if unknown:
        raise ValueError(f"알 수 없는 주문 필드: {sorted(unknown)}")
    if not fields:
        return
    columns = ",".join(f"{name}=?" for name in fields)
    async with transaction() as db:
        await db.execute(f"UPDATE futures_rollover_orders SET {columns},updated_at=? WHERE order_id=?",
                         (*fields.values(), _now(), order_id))


async def refresh_status(rollover_id: int) -> None:
    db = await get_db()
    rollover = await (await db.execute("SELECT * FROM futures_rollovers WHERE rollover_id=?", (rollover_id,))).fetchone()
    orders = [dict(row) for row in await (await db.execute(
        "SELECT * FROM futures_rollover_orders WHERE rollover_id=? ORDER BY order_id", (rollover_id,))).fetchall()]
    status = summarize(dict(rollover), orders)["status"]
    async with transaction() as db:
        await db.execute("UPDATE futures_rollovers SET status=?,updated_at=? WHERE rollover_id=?", (status, _now(), rollover_id))


async def _with_orders(db, rows) -> list[dict]:
    result = []
    for row in rows:
        item = dict(row)
        item["orders"] = [dict(order) for order in await (await db.execute(
            "SELECT * FROM futures_rollover_orders WHERE rollover_id=? ORDER BY order_id", (item["rollover_id"],))).fetchall()]
        item.update(summarize(item, item["orders"]))
        result.append(item)
    return result


async def get(user: str, account_id: str, rollover_id: int) -> dict:
    db = await get_db()
    row = await (await db.execute("SELECT * FROM futures_rollovers WHERE google_sub=? AND account_id=? AND rollover_id=?",
                                  (user, account_id, rollover_id))).fetchone()
    if not row:
        raise BrokerError("롤오버 기록을 찾을 수 없습니다.")
    return (await _with_orders(db, [row]))[0]


async def recent(user: str, account_id: str, limit: int = 20) -> list[dict]:
    db = await get_db()
    rows = await (await db.execute(
        "SELECT * FROM futures_rollovers WHERE google_sub=? AND account_id=? ORDER BY rollover_id DESC LIMIT ?",
        (user, account_id, limit))).fetchall()
    return await _with_orders(db, rows)


async def known_order_numbers(user: str, account_id: str) -> set[str]:
    db = await get_db()
    rows = await (await db.execute(
        "SELECT o.broker_order_no, o.cancel_order_no FROM futures_rollover_orders o JOIN futures_rollovers r "
        "USING (rollover_id) WHERE r.google_sub=? AND r.account_id=?", (user, account_id))).fetchall()
    return {str(value) for row in rows for value in (row["broker_order_no"], row["cancel_order_no"]) if value}


async def has_order_number(user: str, account_id: str, order_no: str) -> bool:
    """체결 통보가 롤오버로 낸 주문의 것인지 확인한다(체결 알림의 출처 표시용)."""
    db = await get_db()
    row = await (await db.execute(
        "SELECT 1 FROM futures_rollover_orders o JOIN futures_rollovers r ON r.rollover_id=o.rollover_id "
        "WHERE r.google_sub=? AND r.account_id=? AND (o.broker_order_no=? OR o.cancel_order_no=?) LIMIT 1",
        (user, account_id, order_no, order_no))).fetchone()
    return row is not None
