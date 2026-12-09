"""교체 매매(분할 주문 2단계) 저장소.

교체 매매 1건은 `algo_switches` 행과 두 다리(`algo_orders`, `leg='sell'|'buy'`)로 구성된다.
다리 상태 전이는 `repositories.algo_orders.set_state`를 그대로 쓴다.
"""

import json
from datetime import datetime, timezone

import aiosqlite

from domain.algo_orders import DEFAULT_PARTICIPATION
from repositories.broker_secrets import BrokerError
from repositories.db import get_db, transaction

ACTIVE_STATES = ("active", "paused")
FINAL_STATES = ("completed", "expired", "stopped")
_UPDATABLE = frozenset({"state", "pause_reason", "dry_run", "summary_date", "last_decision", "sell_name", "buy_name"})
_COLUMNS = (
    "switch_id,google_sub,account_id,environment,source,client_order_id,pair_kind,pair_id,"
    "sell_role,buy_role,sell_code,sell_name,buy_code,buy_name,param,sell_algo_id,buy_algo_id,"
    "speed,dry_run,start_date,end_date,state,pause_reason,summary_date,last_decision,"
    "created_at,updated_at"
)


class SwitchNotFound(BrokerError):
    status_code = 404


class DuplicateSwitch(BrokerError):
    status_code = 409


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _row(row) -> dict:
    item = dict(row)
    item["dry_run"] = bool(item["dry_run"])
    try:
        item["last_decision"] = json.loads(item["last_decision"]) if item.get("last_decision") else None
    except ValueError:
        item["last_decision"] = None
    return item


async def create(
    user: str, account_id: str, *, environment: str, source: str, client_order_id: str | None,
    pair_kind: str, pair_id: str, sell_role: str, buy_role: str,
    sell_code: str, sell_name: str | None, buy_code: str, buy_name: str | None,
    param: float, sell_quantity: int, buy_quantity: int,
    speed: str, dry_run: bool, start_date: str, end_date: str,
    max_participation_pct: float = DEFAULT_PARTICIPATION,
) -> int:
    """교체 매매와 매도·매수 두 다리를 한 트랜잭션에 만든다."""
    now = _now()
    leg_sql = (
        "INSERT INTO algo_orders (google_sub,account_id,environment,source,client_order_id,stock_code,stock_name,side,"
        "target_quantity,start_date,end_date,limit_kind,limit_param,speed,max_participation_pct,vwap_guard,max_amount,"
        "dry_run,state,leg,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
    )
    try:
        async with transaction() as db:
            sell_cur = await db.execute(
                leg_sql,
                (user, account_id, environment, source, None, sell_code, sell_name, "sell", sell_quantity,
                 start_date, end_date, pair_kind, param, speed, max_participation_pct, 1, None,
                 int(dry_run), "active", "sell", now, now),
            )
            sell_algo_id = sell_cur.lastrowid
            buy_cur = await db.execute(
                leg_sql,
                (user, account_id, environment, source, None, buy_code, buy_name, "buy", max(1, int(buy_quantity)),
                 start_date, end_date, pair_kind, param, speed, max_participation_pct, 1, None,
                 int(dry_run), "active", "buy", now, now),
            )
            buy_algo_id = buy_cur.lastrowid
            sw_cur = await db.execute(
                "INSERT INTO algo_switches (google_sub,account_id,environment,source,client_order_id,pair_kind,pair_id,"
                "sell_role,buy_role,sell_code,sell_name,buy_code,buy_name,param,sell_algo_id,buy_algo_id,speed,dry_run,"
                "start_date,end_date,state,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (user, account_id, environment, source, client_order_id, pair_kind, pair_id,
                 sell_role, buy_role, sell_code, sell_name, buy_code, buy_name, param,
                 sell_algo_id, buy_algo_id, speed, int(dry_run), start_date, end_date, "active", now, now),
            )
            switch_id = sw_cur.lastrowid
            await db.execute(
                "UPDATE algo_orders SET switch_id=? WHERE algo_id IN (?,?)",
                (switch_id, sell_algo_id, buy_algo_id),
            )
            label = f"{sell_name or sell_code} → {buy_name or buy_code}"
            await db.execute(
                "INSERT INTO algo_order_events (algo_id,at,kind,message,price,quantity) VALUES (?,?,?,?,?,?)",
                (sell_algo_id, now, "created", f"{label} 교체 매매를 시작했습니다.", None, sell_quantity),
            )
            return switch_id
    except aiosqlite.IntegrityError:
        raise DuplicateSwitch("이미 접수한 client_order_id입니다. 같은 교체 매매를 다시 만들지 않습니다.") from None


async def get(user: str, switch_id: int) -> dict:
    db = await get_db()
    row = await (await db.execute(
        f"SELECT {_COLUMNS} FROM algo_switches WHERE google_sub=? AND switch_id=?",
        (user, switch_id),
    )).fetchone()
    if not row:
        raise SwitchNotFound("교체 매매를 찾을 수 없습니다.")
    return _row(row)


async def by_client_id(user: str, source: str, client_order_id: str) -> dict | None:
    db = await get_db()
    row = await (await db.execute(
        f"SELECT {_COLUMNS} FROM algo_switches WHERE google_sub=? AND source=? AND client_order_id=?",
        (user, source, client_order_id),
    )).fetchone()
    return _row(row) if row else None


async def list_for(user: str, account_id: str, *, code: str | None = None, source: str | None = None,
                   recent: int = 20) -> list[dict]:
    """진행 중(활성·일시정지) 전부와 최근 종료 `recent`건. code는 매도·매수 어느 다리든 일치하면 포함한다."""
    db = await get_db()
    where, args = "google_sub=? AND account_id=?", [user, account_id]
    if code:
        where += " AND (sell_code=? OR buy_code=?)"
        args.extend([code, code])
    if source:
        where += " AND source=?"
        args.append(source)
    live = await (await db.execute(
        f"SELECT {_COLUMNS} FROM algo_switches WHERE {where} AND state IN ('active','paused') ORDER BY switch_id DESC",
        args,
    )).fetchall()
    done = await (await db.execute(
        f"SELECT {_COLUMNS} FROM algo_switches WHERE {where} AND state NOT IN ('active','paused') "
        "ORDER BY updated_at DESC, switch_id DESC LIMIT ?",
        (*args, recent),
    )).fetchall()
    return [_row(row) for row in [*live, *done]]


async def runnable() -> list[dict]:
    """실행기가 돌볼 교체 매매: 활성 전부와, 미정산 자식 주문이 남은 일시정지·종료 건."""
    db = await get_db()
    rows = await (await db.execute(
        f"SELECT {_COLUMNS} FROM algo_switches s WHERE s.state='active' OR EXISTS ("
        "SELECT 1 FROM broker_orders b LEFT JOIN algo_order_fills f ON f.order_id=b.order_id "
        "WHERE b.google_sub=s.google_sub AND b.source IN ('algo:'||s.sell_algo_id, 'algo:'||s.buy_algo_id) "
        "AND COALESCE(f.settled,0)=0) ORDER BY switch_id"
    )).fetchall()
    return [_row(row) for row in rows]


async def update(switch_id: int, **fields) -> None:
    unknown = set(fields) - _UPDATABLE
    if unknown:
        raise ValueError(f"알 수 없는 교체 매매 필드: {sorted(unknown)}")
    if "last_decision" in fields and fields["last_decision"] is not None:
        fields["last_decision"] = json.dumps(fields["last_decision"], ensure_ascii=False, default=str)
    if "dry_run" in fields:
        fields["dry_run"] = int(bool(fields["dry_run"]))
    if not fields:
        return
    columns = ",".join(f"{name}=?" for name in fields)
    async with transaction() as db:
        await db.execute(
            f"UPDATE algo_switches SET {columns},updated_at=? WHERE switch_id=?",
            (*fields.values(), _now(), switch_id),
        )


async def set_state(switch_id: int, state: str, *, from_states: tuple[str, ...], pause_reason: str | None = None,
                    event_algo_id: int | None = None, event: tuple[str, str] | None = None) -> bool:
    """상태 전이. 현재 상태가 from_states일 때만 바꾸고, 교체 단위 이벤트는 매도 다리에 남긴다."""
    now = _now()
    marks = ",".join("?" for _ in from_states)
    async with transaction() as db:
        cursor = await db.execute(
            f"UPDATE algo_switches SET state=?,pause_reason=?,updated_at=? WHERE switch_id=? AND state IN ({marks})",
            (state, pause_reason, now, switch_id, *from_states),
        )
        changed = cursor.rowcount > 0
        if changed and event and event_algo_id is not None:
            await db.execute(
                "INSERT INTO algo_order_events (algo_id,at,kind,message) VALUES (?,?,?,?)",
                (event_algo_id, now, event[0], event[1]),
            )
        return changed


async def events(sell_algo_id: int, buy_algo_id: int, *, limit: int = 50) -> list[dict]:
    """두 다리 이벤트를 합쳐 최신순으로 돌려준다. 각 행에 leg('sell'|'buy')를 붙인다."""
    db = await get_db()
    rows = await (await db.execute(
        "SELECT at,kind,message,price,quantity,CASE WHEN algo_id=? THEN 'sell' ELSE 'buy' END AS leg "
        "FROM algo_order_events WHERE algo_id IN (?,?) ORDER BY event_id DESC LIMIT ?",
        (sell_algo_id, sell_algo_id, buy_algo_id, limit),
    )).fetchall()
    return [dict(row) for row in rows]
