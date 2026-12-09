"""분할 주문 저장소. 자식 주문은 broker_orders(source='algo:<id>')가 정본이다.

자식 주문 목록을 broker_orders에서 다시 찾기 때문에, 주문 전송 직후 서버가 꺼져도 다음 회차가 그 주문을
놓치지 않는다(주문 원장은 전송 전에 먼저 기록된다). 자식별 체결 수량은 algo_order_fills에 모으고,
분할 주문의 체결 합계는 그 합으로 다시 계산한다.
"""

import json
from datetime import datetime, timezone

import aiosqlite

from repositories.broker_secrets import BrokerError
from repositories.db import get_db, transaction

ACTIVE_STATES = ("active", "paused")
FINAL_STATES = ("completed", "expired", "stopped")
_UPDATABLE = frozenset({"state", "pause_reason", "dry_run", "day_date", "day_start_filled", "summary_date",
                        "last_action_at", "last_decision", "stock_name"})
_COLUMNS = ("algo_id,account_id,environment,source,client_order_id,stock_code,stock_name,side,target_quantity,start_date,"
            "end_date,limit_kind,limit_param,speed,max_participation_pct,vwap_guard,max_amount,dry_run,state,pause_reason,"
            "filled_quantity,filled_amount,day_date,day_start_filled,summary_date,last_action_at,last_decision,"
            "switch_id,leg,created_at,updated_at,google_sub")


class AlgoNotFound(BrokerError):
    status_code = 404


class DuplicateAlgo(BrokerError):
    status_code = 409


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def source_of(algo_id: int) -> str:
    return f"algo:{int(algo_id)}"


def _row(row) -> dict:
    item = dict(row)
    item["vwap_guard"] = bool(item["vwap_guard"])
    item["dry_run"] = bool(item["dry_run"])
    try:
        item["last_decision"] = json.loads(item["last_decision"]) if item.get("last_decision") else None
    except ValueError:
        item["last_decision"] = None
    return item


async def create(user: str, account_id: str, *, environment: str, source: str, client_order_id: str | None, code: str,
                 name: str | None, side: str, quantity: int, start_date: str, end_date: str, limit_kind: str,
                 limit_param: float, speed: str, max_participation_pct: float, vwap_guard: bool,
                 max_amount: float | None, dry_run: bool) -> int:
    now = _now()
    try:
        async with transaction() as db:
            cursor = await db.execute(
                "INSERT INTO algo_orders (google_sub,account_id,environment,source,client_order_id,stock_code,stock_name,side,"
                "target_quantity,start_date,end_date,limit_kind,limit_param,speed,max_participation_pct,vwap_guard,max_amount,"
                "dry_run,state,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (user, account_id, environment, source, client_order_id, code, name, side, quantity, start_date, end_date,
                 limit_kind, limit_param, speed, max_participation_pct, int(vwap_guard), max_amount, int(dry_run),
                 "active", now, now))
            algo_id = cursor.lastrowid
            await db.execute("INSERT INTO algo_order_events (algo_id,at,kind,message,price,quantity) VALUES (?,?,?,?,?,?)",
                             (algo_id, now, "created", "분할 주문을 시작했습니다.", None, quantity))
            return algo_id
    except aiosqlite.IntegrityError:
        raise DuplicateAlgo("이미 접수한 client_order_id입니다. 같은 분할 주문을 다시 만들지 않습니다.") from None


async def get(user: str, algo_id: int) -> dict:
    db = await get_db()
    row = await (await db.execute(f"SELECT {_COLUMNS} FROM algo_orders WHERE google_sub=? AND algo_id=?",
                                  (user, algo_id))).fetchone()
    if not row:
        raise AlgoNotFound("분할 주문을 찾을 수 없습니다.")
    return _row(row)


async def by_client_id(user: str, source: str, client_order_id: str) -> dict | None:
    db = await get_db()
    row = await (await db.execute(f"SELECT {_COLUMNS} FROM algo_orders WHERE google_sub=? AND source=? AND client_order_id=?",
                                  (user, source, client_order_id))).fetchone()
    return _row(row) if row else None


async def list_for(user: str, account_id: str, *, code: str | None = None, source: str | None = None,
                   recent: int = 20) -> list[dict]:
    """진행 중(활성·일시정지) 전부와 최근 종료 `recent`건."""
    db = await get_db()
    where, args = "google_sub=? AND account_id=? AND switch_id IS NULL", [user, account_id]
    if code:
        where += " AND stock_code=?"
        args.append(code)
    if source:
        where += " AND source=?"
        args.append(source)
    live = await (await db.execute(
        f"SELECT {_COLUMNS} FROM algo_orders WHERE {where} AND state IN ('active','paused') ORDER BY algo_id DESC",
        args)).fetchall()
    done = await (await db.execute(
        f"SELECT {_COLUMNS} FROM algo_orders WHERE {where} AND state NOT IN ('active','paused') "
        "ORDER BY updated_at DESC, algo_id DESC LIMIT ?", (*args, recent))).fetchall()
    return [_row(row) for row in [*live, *done]]


async def runnable() -> list[dict]:
    """실행기가 돌볼 분할 주문: 활성 전부와, 아직 정산하지 못한 자식 주문이 남은 일시정지·종료 건."""
    db = await get_db()
    rows = await (await db.execute(
        f"SELECT {_COLUMNS} FROM algo_orders a WHERE a.switch_id IS NULL AND (state='active' OR EXISTS ("
        "SELECT 1 FROM broker_orders b LEFT JOIN algo_order_fills f ON f.order_id=b.order_id "
        "WHERE b.google_sub=a.google_sub AND b.source='algo:'||a.algo_id AND COALESCE(f.settled,0)=0)) "
        "ORDER BY algo_id")).fetchall()
    return [_row(row) for row in rows]


async def update(algo_id: int, **fields) -> None:
    unknown = set(fields) - _UPDATABLE
    if unknown:
        raise ValueError(f"알 수 없는 분할 주문 필드: {sorted(unknown)}")
    if "last_decision" in fields and fields["last_decision"] is not None:
        fields["last_decision"] = json.dumps(fields["last_decision"], ensure_ascii=False, default=str)
    if "dry_run" in fields:
        fields["dry_run"] = int(bool(fields["dry_run"]))
    if not fields:
        return
    columns = ",".join(f"{name}=?" for name in fields)
    async with transaction() as db:
        await db.execute(f"UPDATE algo_orders SET {columns},updated_at=? WHERE algo_id=?", (*fields.values(), _now(), algo_id))


async def set_state(algo_id: int, state: str, *, from_states: tuple[str, ...], pause_reason: str | None = None,
                    event: tuple[str, str] | None = None) -> bool:
    """상태 전이. 현재 상태가 from_states일 때만 바꾸고(경쟁 방지) 이벤트를 같은 트랜잭션에 남긴다."""
    now = _now()
    marks = ",".join("?" for _ in from_states)
    async with transaction() as db:
        cursor = await db.execute(
            f"UPDATE algo_orders SET state=?,pause_reason=?,updated_at=? WHERE algo_id=? AND state IN ({marks})",
            (state, pause_reason, now, algo_id, *from_states))
        changed = cursor.rowcount > 0
        if changed and event:
            await db.execute("INSERT INTO algo_order_events (algo_id,at,kind,message) VALUES (?,?,?,?)",
                             (algo_id, now, event[0], event[1]))
        return changed


async def add_event(algo_id: int, kind: str, message: str, *, price: float | None = None, quantity: int | None = None) -> None:
    async with transaction() as db:
        await db.execute("INSERT INTO algo_order_events (algo_id,at,kind,message,price,quantity) VALUES (?,?,?,?,?,?)",
                         (algo_id, _now(), kind, message, price, quantity))


async def events(algo_id: int, *, limit: int = 50) -> list[dict]:
    db = await get_db()
    rows = await (await db.execute(
        "SELECT at,kind,message,price,quantity FROM algo_order_events WHERE algo_id=? ORDER BY event_id DESC LIMIT ?",
        (algo_id, limit))).fetchall()
    return [dict(row) for row in rows]


async def last_event(algo_id: int, kind: str) -> dict | None:
    db = await get_db()
    row = await (await db.execute(
        "SELECT at,kind,message,price,quantity FROM algo_order_events WHERE algo_id=? AND kind=? ORDER BY event_id DESC LIMIT 1",
        (algo_id, kind))).fetchone()
    return dict(row) if row else None


async def children(user: str, algo_id: int, *, unsettled_only: bool = False) -> list[dict]:
    """자식 주문(broker_orders)과 정산 상태."""
    db = await get_db()
    sql = ("SELECT b.order_id,b.account_id,b.stock_code,b.side,b.quantity,b.price,b.order_date,b.venue,b.broker_order_no,"
           "b.child_order_nos,b.state,b.message,b.created_at,COALESCE(f.filled,0) AS filled,COALESCE(f.amount,0) AS amount,"
           "COALESCE(f.settled,0) AS settled FROM broker_orders b LEFT JOIN algo_order_fills f ON f.order_id=b.order_id "
           "WHERE b.google_sub=? AND b.source=?")
    if unsettled_only:
        sql += " AND COALESCE(f.settled,0)=0"
    rows = await (await db.execute(sql + " ORDER BY b.order_id", (user, source_of(algo_id)))).fetchall()
    return [dict(row) for row in rows]


async def record_fill(algo_id: int, order_id: int, *, filled: int, amount: float, settled: bool) -> tuple[int, int]:
    """자식 주문의 체결 수량을 기록하고 분할 주문 합계를 다시 계산한다. (이전 체결, 새 체결)을 돌려준다.

    체결 수량은 줄지 않는다(조회 순간의 차이로 작게 보이면 이전 값을 유지한다).
    """
    now = _now()
    async with transaction() as db:
        row = await (await db.execute("SELECT filled, amount FROM algo_order_fills WHERE order_id=?", (order_id,))).fetchone()
        before = int(row["filled"]) if row else 0
        if row and filled < before:
            filled, amount = before, float(row["amount"])
        await db.execute(
            "INSERT INTO algo_order_fills (order_id,algo_id,filled,amount,settled,updated_at) VALUES (?,?,?,?,?,?) "
            "ON CONFLICT(order_id) DO UPDATE SET filled=excluded.filled,amount=excluded.amount,settled=excluded.settled,"
            "updated_at=excluded.updated_at", (order_id, algo_id, filled, amount, int(settled), now))
        total = await (await db.execute(
            "SELECT COALESCE(SUM(filled),0) AS q, COALESCE(SUM(amount),0) AS a FROM algo_order_fills WHERE algo_id=?",
            (algo_id,))).fetchone()
        await db.execute("UPDATE algo_orders SET filled_quantity=?,filled_amount=?,updated_at=? WHERE algo_id=?",
                         (int(total["q"]), float(total["a"]), now, algo_id))
        return before, filled
