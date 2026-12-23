"""NH 체결 이력(일자·종목·매매구분 합계). 잔고·현금·NAV를 바꾸지 않는 조회용 사본이다.

같은 NH 계좌를 다른 계좌 행으로 다시 연결해도 두 번 세지 않도록 계좌 지문을 키로 쓴다.
"""

from domain.broker_activity import stamp
from repositories import brokers
from repositories.broker_secrets import BrokerError
from repositories.db import get_db, transaction

DOMESTIC, OVERSEAS = "domestic", "overseas"


async def _insert(db, user: str, link: dict, market: str, rows: list[dict]) -> None:
    """같은 날·종목·매매구분의 체결을 한 행으로 합친다. 평균 단가는 amount/quantity로 구한다."""
    for row in rows:
        await db.execute(
            "INSERT INTO broker_trade_fills (google_sub,account_id,account_fingerprint,market,trade_date,stock_code,symbol,stock_name,"
            "side,currency,quantity,amount,fills) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,1) "
            "ON CONFLICT(google_sub,account_fingerprint,market,trade_date,stock_code,symbol,side,currency) DO UPDATE SET "
            "quantity=quantity+excluded.quantity,amount=amount+excluded.amount,fills=fills+1",
            (user, link["account_id"], link["account_fingerprint"], market, row["date"], row.get("stock_code") or "",
             row.get("symbol") or "", (row.get("stock_name") or "")[:80], row["side"], row["currency"], row["quantity"], row["amount"]))


async def replace_domestic_day(user: str, link: dict, day: str, rows: list[dict]) -> None:
    """하루치 전체 응답으로 교체한다. fetched_at의 날짜가 day보다 뒤면 그날 체결이 확정된 것이다."""
    async with transaction() as db:
        current = await brokers.get_link(user, link["account_id"])
        if current["account_fingerprint"] != link["account_fingerprint"]:
            raise BrokerError("조회 중 계좌 연결이 변경되어 체결 이력 반영을 보류했습니다.")
        await db.execute("DELETE FROM broker_trade_fills WHERE google_sub=? AND account_fingerprint=? AND market=? AND trade_date=?",
                         (user, link["account_fingerprint"], DOMESTIC, day))
        await _insert(db, user, link, DOMESTIC, rows)
        await db.execute(
            "INSERT INTO broker_trade_days (google_sub,account_id,account_fingerprint,trade_date,fetched_at) VALUES (?,?,?,?,?) "
            "ON CONFLICT(google_sub,account_fingerprint,trade_date) DO UPDATE SET account_id=excluded.account_id,fetched_at=excluded.fetched_at",
            (user, link["account_id"], link["account_fingerprint"], day, stamp()))


async def replace_overseas(db, user: str, link: dict, rows: list[dict], start: str, end: str) -> None:
    """이미 받은 해외 거래내역 조회 기간을 통째로 교체한다. 호출자의 동기화 트랜잭션에 참여한다."""
    await db.execute("DELETE FROM broker_trade_fills WHERE google_sub=? AND account_fingerprint=? AND market=? AND trade_date BETWEEN ? AND ?",
                     (user, link["account_fingerprint"], OVERSEAS, start, end))
    await _insert(db, user, link, OVERSEAS, rows)


async def settled_days(user: str, fingerprint: str, since: str) -> set[str]:
    """그날이 지난 뒤에 조회해 더 바뀌지 않는 날짜."""
    db = await get_db()
    rows = await (await db.execute(
        "SELECT trade_date FROM broker_trade_days WHERE google_sub=? AND account_fingerprint=? AND trade_date>=? "
        "AND substr(fetched_at,1,10)>trade_date", (user, fingerprint, since))).fetchall()
    return {row["trade_date"] for row in rows}


async def recent(user: str, account_id: str | None = None, limit: int = 100) -> list[dict]:
    db = await get_db()
    sql, args = "SELECT * FROM broker_trade_fills WHERE google_sub=?", [user]
    if account_id:
        sql, args = sql + " AND account_id=?", [*args, account_id]
    rows = await (await db.execute(sql + " ORDER BY trade_date DESC,rowid DESC LIMIT ?", (*args, limit))).fetchall()
    return [dict(row) for row in rows]


async def last_fetched(user: str) -> dict[str, str]:
    db = await get_db()
    rows = await (await db.execute(
        "SELECT account_id,MAX(fetched_at) AS at FROM broker_trade_days WHERE google_sub=? GROUP BY account_id", (user,))).fetchall()
    return {row["account_id"]: row["at"] for row in rows}
