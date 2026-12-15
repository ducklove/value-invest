"""Portfolio NAV / snapshots / cashflows repository.

Daily + intraday snapshots, NAV/group-weight/constituent history, and atomic
cashflow transactions. NAV, cashflow markers and constituent snapshots share
the repositories.db.transaction boundary.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta

import aiosqlite

from domain.timeutil import KST
from repositories.db import get_db, transaction


async def _refresh_group_snapshots(db: aiosqlite.Connection, google_sub: str | None = None, snap_date: str | None = None):
    """Rebuild pre-aggregated group weights from per-stock snapshots.

    Group trend reads must stay cheap as history grows, so the expensive
    stock-level GROUP BY happens once at snapshot time (or one-time backfill),
    not on every chart request.
    """
    where = []
    params: list[str] = []
    if google_sub is not None:
        where.append("ps.google_sub = ?")
        params.append(google_sub)
    if snap_date is not None:
        where.append("ps.date = ?")
        params.append(snap_date)
    where_sql = "WHERE " + " AND ".join(where) if where else ""

    if google_sub is not None and snap_date is not None:
        await db.execute(
            "DELETE FROM portfolio_group_snapshots WHERE google_sub = ? AND date = ?",
            (google_sub, snap_date),
        )
    elif google_sub is not None:
        await db.execute("DELETE FROM portfolio_group_snapshots WHERE google_sub = ?", (google_sub,))
    else:
        await db.execute("DELETE FROM portfolio_group_snapshots")

    await db.execute(
        f"""
        WITH stock_rows AS (
            SELECT
                ps.google_sub,
                ps.date,
                COALESCE(ps.group_name, up.group_name, '기타') AS group_name,
                ps.stock_code,
                ps.market_value
            FROM portfolio_stock_snapshots ps
            LEFT JOIN user_portfolio up
              ON up.google_sub = ps.google_sub
             AND up.stock_code = ps.stock_code
            {where_sql}
        ),
        day_totals AS (
            SELECT google_sub, date, SUM(market_value) AS total_value
            FROM stock_rows
            GROUP BY google_sub, date
        ),
        group_rows AS (
            SELECT
                google_sub,
                date,
                group_name,
                SUM(market_value) AS market_value,
                COUNT(DISTINCT stock_code) AS stock_count
            FROM stock_rows
            GROUP BY google_sub, date, group_name
        )
        INSERT OR REPLACE INTO portfolio_group_snapshots
        (google_sub, date, group_name, market_value, stock_count, total_value, weight_pct)
        SELECT
            gr.google_sub,
            gr.date,
            gr.group_name,
            gr.market_value,
            gr.stock_count,
            dt.total_value AS total_value,
            CASE
                WHEN dt.total_value != 0
                THEN gr.market_value * 100.0 / dt.total_value
                ELSE NULL
            END AS weight_pct
        FROM group_rows gr
        JOIN day_totals dt
          ON dt.google_sub = gr.google_sub
         AND dt.date = gr.date
        """,
        tuple(params),
    )


async def _refresh_stock_weight_snapshots(db: aiosqlite.Connection, google_sub: str | None = None, snap_date: str | None = None):
    """Rebuild pre-aggregated per-stock weights for group drill-down charts."""
    where = []
    params: list[str] = []
    if google_sub is not None:
        where.append("ps.google_sub = ?")
        params.append(google_sub)
    if snap_date is not None:
        where.append("ps.date = ?")
        params.append(snap_date)
    where_sql = "WHERE " + " AND ".join(where) if where else ""

    if google_sub is not None and snap_date is not None:
        await db.execute(
            "DELETE FROM portfolio_stock_weight_snapshots WHERE google_sub = ? AND date = ?",
            (google_sub, snap_date),
        )
    elif google_sub is not None:
        await db.execute("DELETE FROM portfolio_stock_weight_snapshots WHERE google_sub = ?", (google_sub,))
    else:
        await db.execute("DELETE FROM portfolio_stock_weight_snapshots")

    await db.execute(
        f"""
        WITH stock_rows AS (
            SELECT
                ps.google_sub,
                ps.date,
                ps.stock_code,
                COALESCE(up.stock_name, ps.stock_code) AS stock_name,
                COALESCE(ps.group_name, up.group_name, '기타') AS group_name,
                ps.market_value
            FROM portfolio_stock_snapshots ps
            LEFT JOIN user_portfolio up
              ON up.google_sub = ps.google_sub
             AND up.stock_code = ps.stock_code
            {where_sql}
        ),
        day_totals AS (
            SELECT google_sub, date, SUM(market_value) AS total_value
            FROM stock_rows
            GROUP BY google_sub, date
        ),
        group_totals AS (
            SELECT google_sub, date, group_name, SUM(market_value) AS group_value
            FROM stock_rows
            GROUP BY google_sub, date, group_name
        )
        INSERT OR REPLACE INTO portfolio_stock_weight_snapshots
        (google_sub, date, group_name, stock_code, stock_name, market_value, group_value, total_value, group_weight_pct, portfolio_weight_pct)
        SELECT
            sr.google_sub,
            sr.date,
            sr.group_name,
            sr.stock_code,
            sr.stock_name,
            sr.market_value,
            gt.group_value,
            dt.total_value,
            CASE
                WHEN gt.group_value != 0
                THEN sr.market_value * 100.0 / gt.group_value
                ELSE NULL
            END AS group_weight_pct,
            CASE
                WHEN dt.total_value != 0
                THEN sr.market_value * 100.0 / dt.total_value
                ELSE NULL
            END AS portfolio_weight_pct
        FROM stock_rows sr
        JOIN group_totals gt
          ON gt.google_sub = sr.google_sub
         AND gt.date = sr.date
         AND gt.group_name = sr.group_name
        JOIN day_totals dt
          ON dt.google_sub = sr.google_sub
         AND dt.date = sr.date
        """,
        tuple(params),
    )


async def ensure_initial_snapshot_backfills(db: aiosqlite.Connection) -> None:
    """Run init_db's one-time aggregate snapshot rebuilds when target tables are empty."""
    cursor = await db.execute("SELECT COUNT(*) AS n FROM portfolio_group_snapshots")
    group_snapshot_count = (await cursor.fetchone())["n"]
    if group_snapshot_count == 0:
        await _refresh_group_snapshots(db)

    cursor = await db.execute("SELECT COUNT(*) AS n FROM portfolio_stock_weight_snapshots")
    stock_weight_snapshot_count = (await cursor.fetchone())["n"]
    if stock_weight_snapshot_count == 0:
        await _refresh_stock_weight_snapshots(db)


def _return_snapshot(row) -> dict | None:
    if row is None:
        return None
    result = dict(row)
    result["return_nav"] = result["nav"] * result.get("return_factor", 1)
    return result


async def get_latest_snapshot(google_sub: str) -> dict | None:
    db = await get_db()
    cursor = await db.execute(
        "SELECT date, total_value, total_invested, nav, total_units, distribution_per_unit, return_factor, price_basis, cashflow_cutoff_at FROM portfolio_snapshots WHERE google_sub = ? ORDER BY date DESC LIMIT 1",
        (google_sub,),
    )
    row = await cursor.fetchone()
    return _return_snapshot(row)


async def get_snapshot_by_date(google_sub: str, snap_date: str) -> dict | None:
    db = await get_db()
    cursor = await db.execute(
        "SELECT date, total_value, total_invested, nav, total_units, fx_usdkrw, distribution_per_unit, return_factor, price_basis, cashflow_cutoff_at FROM portfolio_snapshots WHERE google_sub = ? AND date = ?",
        (google_sub, snap_date),
    )
    row = await cursor.fetchone()
    return _return_snapshot(row)


async def get_latest_snapshot_before_date(google_sub: str, snap_date: str) -> dict | None:
    db = await get_db()
    cursor = await db.execute(
        "SELECT date, total_value, total_invested, nav, total_units, fx_usdkrw, distribution_per_unit, return_factor, price_basis, cashflow_cutoff_at FROM portfolio_snapshots WHERE google_sub = ? AND date < ? ORDER BY date DESC LIMIT 1",
        (google_sub, snap_date),
    )
    row = await cursor.fetchone()
    return _return_snapshot(row)


async def save_snapshot(google_sub: str, date: str, total_value: float, total_invested: float, nav: float, total_units: float, fx_usdkrw: float | None = None, *, cashflow_cutoff_at: str | None = None, distribution_per_unit: float | None = None, return_factor: float | None = None, price_basis: str = "legacy_latest"):
    # 단문이지만 공유 커넥션 위의 맨 commit 은 다른 task 의 진행 중 쓰기를
    # 같이 커밋할 수 있어 transaction() 으로 통일한다 (이하 쓰기 헬퍼 동일).
    async with transaction() as db:
        previous = await get_snapshot_by_date(google_sub, date) or {}
        distribution_per_unit = previous.get("distribution_per_unit", 0) if distribution_per_unit is None else distribution_per_unit
        return_factor = previous.get("return_factor", 1) if return_factor is None else return_factor
        await db.execute(
            """INSERT OR REPLACE INTO portfolio_snapshots (google_sub, date, total_value, total_invested, nav, total_units, fx_usdkrw, cashflow_cutoff_at, distribution_per_unit, return_factor, price_basis)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (google_sub, date, total_value, total_invested, nav, total_units, fx_usdkrw, cashflow_cutoff_at, distribution_per_unit, return_factor, price_basis),
        )


async def get_month_end_snapshot(google_sub: str) -> dict | None:
    """Get the portfolio snapshot at the end of the previous month."""
    from datetime import date, timedelta
    month_end = date.today().replace(day=1) - timedelta(days=1)
    db = await get_db()
    cursor = await db.execute(
        "SELECT date, total_value, total_invested, nav, total_units, fx_usdkrw, distribution_per_unit, return_factor, price_basis, cashflow_cutoff_at FROM portfolio_snapshots WHERE google_sub = ? AND date <= ? ORDER BY date DESC LIMIT 1",
        (google_sub, month_end.isoformat()),
    )
    row = await cursor.fetchone()
    return _return_snapshot(row)


async def get_year_start_snapshot(google_sub: str) -> dict | None:
    """Get the last portfolio snapshot of the previous year (YTD base)."""
    from datetime import date
    year_end = date(date.today().year - 1, 12, 31).isoformat()
    db = await get_db()
    cursor = await db.execute(
        "SELECT date, total_value, total_invested, nav, total_units, fx_usdkrw, distribution_per_unit, return_factor, price_basis, cashflow_cutoff_at FROM portfolio_snapshots WHERE google_sub = ? AND date <= ? ORDER BY date DESC LIMIT 1",
        (google_sub, year_end),
    )
    row = await cursor.fetchone()
    return _return_snapshot(row)


async def get_snapshot_on_or_before(google_sub: str, snap_date: str) -> dict | None:
    """정산일 이하의 최신 스냅샷 — Today 카드의 기준선.

    ``get_latest_snapshot_before_date`` 는 date < 인 반면 이쪽은 date <= 다.
    20:00 정산 경계에서 당일 스냅샷이 이미 찍혔다면 그것이 기준이어야 한다.
    """
    db = await get_db()
    cursor = await db.execute(
        "SELECT date, total_value, total_invested, nav, total_units, fx_usdkrw, distribution_per_unit, return_factor, price_basis, cashflow_cutoff_at "
        "FROM portfolio_snapshots WHERE google_sub = ? AND date <= ? ORDER BY date DESC LIMIT 1",
        (google_sub, snap_date),
    )
    row = await cursor.fetchone()
    return _return_snapshot(row)


async def get_cashflows_created_after(google_sub: str, created_after: str) -> list[dict]:
    """기준 정산 이후 잔고에 반영된 거래. 명목 날짜보다 실제 정산 귀속이 우선한다.

    호출자는 기준일의 정산 마커를 넘긴다. 새 스냅샷은 잔고를 읽은 실제
    시점을 쓰고, 이전 스냅샷은 20:00 마커로 호환한다. 이미 기준 정산에
    반영된 거래는 생성 시각이 20시 이후여도 다시 보정하지 않는다.
    """
    db = await get_db()
    snapshot_date = created_after[:10]
    cursor = await db.execute(
        "SELECT cashflow_cutoff_at,price_basis FROM portfolio_snapshots WHERE google_sub = ? AND date = ?",
        (google_sub, snapshot_date),
    )
    snap = await cursor.fetchone()
    cutoff = (snap["cashflow_cutoff_at"] if snap else None) or (snapshot_date + "T20:00:00" if snap and snap["price_basis"] == "legacy_latest" else created_after)
    cursor = await db.execute(
        "SELECT id, date, type, amount, nav_at_time, units_change, applied_snapshot_date, created_at "
        "FROM portfolio_cashflows WHERE google_sub = ? AND "
        "(applied_snapshot_date > ? OR (applied_snapshot_date IS NULL AND created_at > ?)) "
        "ORDER BY created_at ASC, id ASC",
        (google_sub, snapshot_date, cutoff),
    )
    rows = [dict(row) for row in await cursor.fetchall()]
    distributions = await get_distribution_flows(google_sub)
    rows.extend(row for row in distributions if (row["applied_snapshot_date"] and row["applied_snapshot_date"] > snapshot_date)
                or (not row["applied_snapshot_date"] and row["created_at"] > cutoff))
    return sorted(rows, key=lambda row: (row["created_at"], row["id"]))


async def get_nav_input_state(google_sub: str) -> tuple:
    """짧은 트랜잭션 안에서 읽어 평가 전후의 입력 일치를 검증한다."""
    db = await get_db()
    state = []
    for sql in (
        # 증권사 동기화의 updated_at만 바뀌어도 전체 시세를 재조회하던 문제를
        # 막는다. 평가·그룹 귀속에 영향을 주는 입력은 모두 비교한다.
        "SELECT stock_code, quantity, avg_price, avg_price_currency, currency, group_name, pair_long_code "
        "FROM user_portfolio WHERE google_sub = ? ORDER BY stock_code",
        "SELECT account_id, stock_code, quantity, avg_price, avg_price_currency, currency "
        "FROM account_holdings WHERE google_sub = ? ORDER BY account_id, stock_code",
        "SELECT * FROM portfolio_cashflows WHERE google_sub = ? ORDER BY id",
        "SELECT * FROM portfolio_distributions WHERE google_sub = ? ORDER BY id",
        "SELECT * FROM portfolio_dividend_receipts WHERE google_sub = ? ORDER BY id",
        "SELECT * FROM portfolio_snapshots WHERE google_sub = ? ORDER BY date DESC LIMIT 1",
    ):
        cursor = await db.execute(sql, (google_sub,))
        state.append(tuple(tuple(row) for row in await cursor.fetchall()))
    return tuple(state)


async def get_raw_nav_history(google_sub: str) -> list[dict]:
    """저장된 NAV 행 전체, 날짜 오름차순. 정산 기준(price_basis) 구간마다 NAV 척도가 다르다.

    수익률·차트용 이력은 기준 경계를 연결하는
    ``services.portfolio.nav_link.get_nav_history`` 를 쓴다. 이 함수는 감사
    (``include_legacy=true``)와 연결 계산의 원자료다.
    """
    db = await get_db()
    cursor = await db.execute(
        "SELECT date, nav, total_value, total_invested, total_units, fx_usdkrw, distribution_per_unit, return_factor, price_basis, cashflow_cutoff_at FROM portfolio_snapshots WHERE google_sub = ? ORDER BY date ASC",
        (google_sub,),
    )
    return [_return_snapshot(row) for row in await cursor.fetchall()]


async def get_basis_boundaries(google_sub: str, after_date: str | None = None) -> list[tuple[dict, dict]]:
    """정산 기준이 바뀐 인접 스냅샷 쌍 [(이전 구간 마지막 행, 새 구간 첫 행)], 날짜 오름차순.

    ``after_date`` 를 주면 새 구간 첫 행이 그 날짜보다 뒤인 경계만 돌려준다.
    """
    db = await get_db()
    cursor = await db.execute(
        "SELECT prev_date, date FROM ("
        " SELECT date, price_basis, LAG(price_basis) OVER (ORDER BY date) AS prev_basis,"
        " LAG(date) OVER (ORDER BY date) AS prev_date"
        " FROM portfolio_snapshots WHERE google_sub = ?"
        ") WHERE prev_basis IS NOT NULL AND prev_basis != price_basis AND date > ? ORDER BY date",
        (google_sub, after_date or ""),
    )
    pairs = []
    for row in await cursor.fetchall():
        pairs.append((await get_snapshot_by_date(google_sub, row["prev_date"]),
                      await get_snapshot_by_date(google_sub, row["date"])))
    return pairs


async def get_group_weight_history(google_sub: str) -> list[dict]:
    """Return pre-aggregated per-date portfolio group weights."""
    db = await get_db()
    cursor = await db.execute(
        "SELECT COUNT(*) AS n FROM portfolio_group_snapshots WHERE google_sub = ?",
        (google_sub,),
    )
    row = await cursor.fetchone()
    if not row or row["n"] == 0:
        # 재구축은 DELETE + INSERT 두 문장 — 중간 실패 시 집계 테이블이
        # 빈 채로 남지 않도록 명시 트랜잭션으로 묶는다.
        async with transaction() as txn:
            await _refresh_group_snapshots(txn, google_sub=google_sub)

    cursor = await db.execute(
        """
        SELECT gs.date, gs.group_name, gs.market_value, gs.stock_count,
               gs.total_value, gs.weight_pct, ps.fx_usdkrw, ps.total_value AS snapshot_total_value
        FROM portfolio_group_snapshots gs
        LEFT JOIN portfolio_snapshots ps
          ON ps.google_sub = gs.google_sub AND ps.date = gs.date
        WHERE gs.google_sub = ?
        ORDER BY gs.date ASC, gs.market_value DESC
        """,
        (google_sub,),
    )
    return [dict(row) for row in await cursor.fetchall()]


async def get_group_constituent_history(google_sub: str, group_name: str) -> list[dict]:
    """Return pre-aggregated stock weights within one portfolio group."""
    db = await get_db()
    cursor = await db.execute(
        "SELECT COUNT(*) AS n FROM portfolio_stock_weight_snapshots WHERE google_sub = ?",
        (google_sub,),
    )
    row = await cursor.fetchone()
    if not row or row["n"] == 0:
        # 위 get_group_weight_history 와 동일 — 원자적 재구축.
        async with transaction() as txn:
            await _refresh_stock_weight_snapshots(txn, google_sub=google_sub)

    cursor = await db.execute(
        """
        SELECT
            date,
            stock_code,
            stock_name,
            market_value,
            group_value,
            total_value,
            group_weight_pct AS weight_pct,
            portfolio_weight_pct
        FROM portfolio_stock_weight_snapshots
        WHERE google_sub = ?
          AND group_name = ?
        ORDER BY date ASC, market_value DESC
        """,
        (google_sub, group_name),
    )
    return [dict(row) for row in await cursor.fetchall()]


async def get_tag_history(google_sub: str, tag: str) -> list[dict]:
    """Return daily value/portfolio-weight trend for the current tag membership."""
    tag_key = str(tag or "").strip().lstrip("#")
    if not tag_key:
        return []
    rows = await _get_stock_slice_history(
        google_sub,
        "SELECT DISTINCT stock_code FROM portfolio_tags WHERE google_sub = ? AND lower(trim(tag)) = lower(trim(?))",
        (google_sub, tag_key),
    )
    for row in rows:
        row["tag_value"] = row.pop("market_value")
    return rows


async def get_stock_weight_history(google_sub: str, stock_code: str) -> list[dict]:
    """Return a holding's saved daily value and weight across the portfolio."""
    return await _get_stock_slice_history(google_sub, "SELECT ? AS stock_code", (stock_code,))


async def _get_stock_slice_history(google_sub: str, codes_sql: str, codes_params: tuple[str, ...]) -> list[dict]:
    """Use the same constituent denominator as the materialized group weights."""
    db = await get_db()
    cursor = await db.execute(
        f"""
        WITH selected_codes AS ({codes_sql}),
        slice_totals AS (
            SELECT ps.date, SUM(ps.market_value) AS market_value, COUNT(*) AS stock_count
            FROM portfolio_stock_snapshots ps
            JOIN selected_codes sc ON sc.stock_code = ps.stock_code
            WHERE ps.google_sub = ?
            GROUP BY ps.date
        ),
        day_totals AS (
            SELECT date, SUM(market_value) AS total_value
            FROM portfolio_stock_snapshots
            WHERE google_sub = ? AND date >= (SELECT MIN(date) FROM slice_totals)
            GROUP BY date
        )
        SELECT
            dt.date,
            COALESCE(st.market_value, 0) AS market_value,
            COALESCE(st.stock_count, 0) AS stock_count,
            dt.total_value,
            ps.fx_usdkrw,
            ps.total_value AS snapshot_total_value,
            CASE
                WHEN dt.total_value != 0
                THEN COALESCE(st.market_value, 0) * 100.0 / dt.total_value
                ELSE NULL
            END AS weight_pct
        FROM day_totals dt
        LEFT JOIN slice_totals st ON st.date = dt.date
        LEFT JOIN portfolio_snapshots ps
          ON ps.google_sub = ?
         AND ps.date = dt.date
        ORDER BY dt.date ASC
        """,
        (*codes_params, google_sub, google_sub, google_sub),
    )
    return [dict(row) for row in await cursor.fetchall()]


async def get_distribution_flows(google_sub: str) -> list[dict]:
    """일반 입출금과 구분되는, 좌수 변동 없는 분배금 표시·손익 조정용 행."""
    db = await get_db()
    rows = await (await db.execute("SELECT * FROM portfolio_distributions WHERE google_sub=? ORDER BY id", (google_sub,))).fetchall()
    return [{"id": -row["id"], "date": row["date"], "type": "distribution", "amount": row["amount_krw"],
             "nav_at_time": None, "units_change": 0, "applied_snapshot_date": row["applied_snapshot_date"],
             "reversal_of_id": None, "cancelled_at": None, "memo": json.loads(row["result_json"])["memo"],
             "created_at": row["created_at"], "cash_code": f"CASH_{row['currency']}",
             "native_amount": row["amount"], "currency": row["currency"]} for row in rows]


async def get_pending_distributions(google_sub: str, snap_date: str) -> list[dict]:
    db = await get_db()
    rows = await (await db.execute(
        "SELECT id,amount_krw FROM portfolio_distributions WHERE google_sub=? AND date<=? AND applied_snapshot_date IS NULL",
        (google_sub, snap_date),
    )).fetchall()
    return [dict(row) for row in rows]


async def settle_dividend_receipts(google_sub: str, snap_date: str) -> None:
    """현금에 더한 배당 분류를 실제로 반영된 최초 NAV 정산일에 맞춘다."""
    async with transaction() as db:
        rows = await (await db.execute(
            "SELECT id,income_event_id FROM portfolio_dividend_receipts WHERE google_sub=? "
            "AND applied_snapshot_date IS NULL AND date(created_at,'+9 hours')<=?", (google_sub, snap_date),
        )).fetchall()
        for row in rows:
            await db.execute("UPDATE portfolio_income_events SET date=? WHERE id=? AND google_sub=?", (snap_date, row["income_event_id"], google_sub))
            await db.execute("UPDATE portfolio_dividend_receipts SET applied_snapshot_date=? WHERE id=?", (snap_date, row["id"]))


async def get_cashflows(google_sub: str) -> list[dict]:
    db = await get_db()
    cursor = await db.execute(
        "SELECT id, date, type, amount, nav_at_time, units_change, applied_snapshot_date, reversal_of_id, cancelled_at, memo, created_at, "
        "EXISTS(SELECT 1 FROM broker_cashflow_links b WHERE b.cashflow_id=portfolio_cashflows.id) AS from_broker "
        "FROM portfolio_cashflows WHERE google_sub = ? ORDER BY date DESC, created_at DESC",
        (google_sub,),
    )
    rows = [dict(row) for row in await cursor.fetchall()] + await get_distribution_flows(google_sub)
    return sorted(rows, key=lambda row: (row["date"], row["created_at"]), reverse=True)


class CashflowBalanceError(ValueError):
    def __init__(self, balance: float, amount: float):
        self.balance = balance
        self.amount = amount
        super().__init__(f"insufficient CASH_KRW balance: {balance} < {amount}")


class CashflowCancellationError(ValueError):
    pass


async def _sync_cash(db, google_sub: str, delta: float, now: str, account_id: str | None = None) -> str:
    from repositories import account_holdings, accounts, portfolio
    await account_holdings.initialize(db, google_sub)
    aid = account_id or await accounts.get_default_account_id(google_sub)
    await account_holdings.require_account(google_sub, aid, writable=True)
    cash = await account_holdings.get_position(google_sub, 'CASH_KRW', aid)
    balance = float(cash["quantity"]) if cash else 0.0
    if balance + delta < 0:
        raise CashflowBalanceError(balance, -delta)
    if cash or delta > 0:
        await portfolio.save_portfolio_item(google_sub, 'CASH_KRW', (cash or {}).get('stock_name', '원화'),
                                            balance + delta, 1, 'KRW', account_id=aid, avg_price_currency='KRW')
    return aid


async def add_cashflow_and_sync_cash(
    google_sub: str, date: str, cf_type: str, amount: float,
    memo: str | None, nav_at_time: float | None, units_change: float | None,
    account_id: str | None = None,
) -> dict:
    now = datetime.now(KST).replace(tzinfo=None).isoformat()
    if date > now[:10]:
        raise CashflowCancellationError("미래 날짜의 입출금은 등록할 수 없습니다.")
    async with transaction() as db:
        aid = await _sync_cash(db, google_sub, amount if cf_type == "deposit" else -amount, now, account_id)
        cursor = await db.execute(
            "INSERT INTO portfolio_cashflows (google_sub, date, type, amount, nav_at_time, units_change, memo, created_at, account_id) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (google_sub, date, cf_type, amount, nav_at_time, units_change, memo, now, aid),
        )
        return {
            "id": cursor.lastrowid, "date": date, "type": cf_type, "amount": amount,
            "nav_at_time": nav_at_time, "units_change": units_change,
            "memo": memo, "created_at": now, "account_id": aid,
        }


async def delete_cashflow_and_sync_cash(google_sub: str, cf_id: int) -> bool:
    """미정산 거래는 제거하고, 정산된 거래는 오늘의 반대 거래로 취소한다.

    과거 평가액/좌수를 고치면 이후 수익률까지 변하므로 완료된 정산은
    보존한다. 취소 거래도 다음 정산까지 같은 미정산 보정을 받는다.
    """
    now = datetime.now(KST).replace(tzinfo=None).isoformat()
    async with transaction() as db:
        cursor = await db.execute(
            "SELECT * FROM portfolio_cashflows WHERE id = ? AND google_sub = ?", (cf_id, google_sub),
        )
        cf = await cursor.fetchone()
        if not cf:
            return False
        imported = await (await db.execute("SELECT 1 FROM broker_cashflow_links WHERE cashflow_id=?", (cf_id,))).fetchone()
        if imported:
            raise CashflowCancellationError("NH 입출금은 계좌의 수입·입출금 내역에서 분류와 사유를 수정해 주세요.")
        if cf["cancelled_at"]:
            return True  # 중복 요청이 잔고를 두 번 바꾸지 않는다.
        if cf["reversal_of_id"] is not None:
            raise CashflowCancellationError("취소 거래는 삭제할 수 없습니다. 새 입출금으로 정정해 주세요.")
        reverse_delta = -cf["amount"] if cf["type"] == "deposit" else cf["amount"]
        aid = await _sync_cash(db, google_sub, reverse_delta, now, cf["account_id"])
        from domain.market_calendar import closing_at
        started = await (await db.execute("SELECT started_at FROM settlement_history_start WHERE id=1")).fetchone()
        crossed_close = False
        if started:
            first = max(started["started_at"], cf["created_at"])
            probe = date.fromisoformat(first[:10])
            while probe.isoformat() <= now[:10]:
                try:
                    close = closing_at(probe.isoformat())
                except ValueError:
                    # 미확인 거래일도 삭제 대신 반대 거래로 남겨 복원 가능성을 보존한다.
                    crossed_close = True
                    break
                marker = close.replace(tzinfo=None).isoformat(timespec="milliseconds") if close else None
                if marker and first <= marker < now:
                    crossed_close = True
                    break
                probe += timedelta(days=1)
        if cf["applied_snapshot_date"] or crossed_close:
            await db.execute(
                "INSERT INTO portfolio_cashflows (google_sub, date, type, amount, memo, created_at, reversal_of_id, account_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (google_sub, now[:10],
                 "withdrawal" if cf["type"] == "deposit" else "deposit",
                 cf["amount"], f"입출금 취소 (원거래 #{cf_id})", now, cf_id, aid),
            )
            await db.execute("UPDATE portfolio_cashflows SET cancelled_at = ? WHERE id = ?", (now, cf_id))
        else:
            await db.execute("DELETE FROM portfolio_cashflows WHERE id = ? AND google_sub = ?", (cf_id, google_sub))
        return True


async def get_all_users_with_portfolio() -> list[str]:
    db = await get_db()
    cursor = await db.execute("SELECT DISTINCT google_sub FROM user_portfolio")
    return [row["google_sub"] for row in await cursor.fetchall()]


async def get_pending_cashflows(google_sub: str, date: str) -> list[dict]:
    """Cashflows not yet folded into any snapshot's total_units, up to `date`.

    date <= 정산일 이면 전부 대상이다 — 주말 입금(토·일 date, 월요일 정산),
    20:05 정산 이후 입력분(당일 date, 다음 정산), 소급 입력분이 모두 여기로
    들어온다. 과거에는 `date = 정산일` 정확 일치라 이들 유닛이 영구 유실돼
    다음 정산에서 NAV 가 입금액만큼 가짜 상승했다.
    """
    db = await get_db()
    cursor = await db.execute(
        "SELECT id, type, amount, units_change FROM portfolio_cashflows "
        "WHERE google_sub = ? AND date <= ? AND applied_snapshot_date IS NULL",
        (google_sub, date),
    )
    return [dict(row) for row in await cursor.fetchall()]


async def save_stock_snapshots(google_sub: str, date: str, items: list[dict]):
    """일별 종목·그룹·비중을 NAV와 같은 트랜잭션에서 교체한다."""
    async with transaction() as db:
        await db.execute(
            "DELETE FROM portfolio_stock_snapshots WHERE google_sub = ? AND date = ?", (google_sub, date),
        )
        await db.executemany(
            """
            INSERT OR REPLACE INTO portfolio_stock_snapshots
            (google_sub, date, stock_code, market_value, group_name, quantity, unit_price, avg_price_krw, cost_basis, priced_from_fallback, currency, fx_rate)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    google_sub,
                    date,
                    it["stock_code"],
                    it["market_value"],
                    it.get("group_name"),
                    it.get("quantity"),
                    it.get("unit_price"),
                    it.get("avg_price_krw"),
                    it.get("cost_basis"),
                    1 if it.get("priced_from_fallback") else 0,
                    it.get("currency"),
                    it.get("fx_rate"),
                )
                for it in items
            ],
        )
        await _refresh_group_snapshots(db, google_sub=google_sub, snap_date=date)
        await _refresh_stock_weight_snapshots(db, google_sub=google_sub, snap_date=date)


async def get_stock_snapshots_exact_date(google_sub: str, snap_date: str) -> list[dict]:
    """합계와 같은 날짜의 종목별 금액만 반환한다. 누락을 다른 날짜로 채우지 않는다."""
    db = await get_db()
    cursor = await db.execute(
        "SELECT stock_code, market_value, quantity, unit_price, group_name, currency, fx_rate FROM portfolio_stock_snapshots WHERE google_sub = ? AND date = ?",
        (google_sub, snap_date),
    )
    return [dict(row) for row in await cursor.fetchall()]


async def get_stock_snapshots_by_date(google_sub: str, date: str) -> list[dict]:
    """Get per-stock snapshots on or before a given date (latest available)."""
    db = await get_db()
    # Find the latest snapshot date on or before the target date
    cursor = await db.execute(
        "SELECT MAX(date) AS snap_date FROM portfolio_stock_snapshots WHERE google_sub = ? AND date <= ?",
        (google_sub, date),
    )
    row = await cursor.fetchone()
    snap_date = row["snap_date"] if row else None
    if not snap_date:
        return []
    cursor = await db.execute(
        "SELECT stock_code, market_value FROM portfolio_stock_snapshots WHERE google_sub = ? AND date = ?",
        (google_sub, snap_date),
    )
    return [dict(r) for r in await cursor.fetchall()]


async def get_stock_snapshot_rows_on_or_before(google_sub: str, date: str) -> list[dict]:
    """Detailed per-stock snapshot rows on or before a date.

    Used by period reports where the report needs a stable historical
    allocation table, not just the stock_code -> market_value map. Current
    holdings are used only to fill display names/groups when the historical
    snapshot row does not already carry them.
    """
    db = await get_db()
    cursor = await db.execute(
        """
        SELECT MAX(date) AS snap_date
        FROM portfolio_stock_snapshots
        WHERE google_sub = ? AND date <= ?
        """,
        (google_sub, date),
    )
    row = await cursor.fetchone()
    snap_date = row["snap_date"] if row else None
    if not snap_date:
        return []
    cursor = await db.execute(
        """
        SELECT
            ps.date,
            ps.stock_code,
            COALESCE(up.stock_name, ps.stock_code) AS stock_name,
            COALESCE(ps.group_name, up.group_name, '기타') AS group_name,
            ps.market_value,
            ps.quantity,
            ps.unit_price,
            ps.priced_from_fallback,
            ps.avg_price_krw,
            ps.cost_basis
        FROM portfolio_stock_snapshots ps
        LEFT JOIN user_portfolio up
          ON up.google_sub = ps.google_sub
         AND up.stock_code = ps.stock_code
        WHERE ps.google_sub = ?
          AND ps.date = ?
        ORDER BY ps.market_value DESC
        """,
        (google_sub, snap_date),
    )
    return [dict(r) for r in await cursor.fetchall()]


async def get_stock_snapshots_before_date(google_sub: str, date: str) -> list[dict]:
    """Get per-stock snapshots strictly before a date (latest available)."""
    db = await get_db()
    cursor = await db.execute(
        "SELECT MAX(date) AS snap_date FROM portfolio_stock_snapshots WHERE google_sub = ? AND date < ?",
        (google_sub, date),
    )
    row = await cursor.fetchone()
    snap_date = row["snap_date"] if row else None
    if not snap_date:
        return []
    cursor = await db.execute(
        "SELECT stock_code, market_value FROM portfolio_stock_snapshots WHERE google_sub = ? AND date = ?",
        (google_sub, snap_date),
    )
    return [dict(r) for r in await cursor.fetchall()]


async def get_stock_holdings_from(google_sub: str, bound: str) -> list[dict]:
    """bound 이하 마지막 정산일(없으면 첫 정산일)부터의 종목별 보유: date, stock_code, quantity, market_value.

    배당 캘린더의 기준 시점 보유 판정용. 수량은 전 계좌 합산이며 옛 정산은 수량이 없을 수 있다(None).
    """
    db = await get_db()
    row = await (await db.execute(
        "SELECT COALESCE((SELECT MAX(date) FROM portfolio_stock_snapshots WHERE google_sub = ? AND date <= ?),"
        " (SELECT MIN(date) FROM portfolio_stock_snapshots WHERE google_sub = ?)) AS anchor",
        (google_sub, bound, google_sub),
    )).fetchone()
    if not row or not row["anchor"]:
        return []
    cursor = await db.execute(
        "SELECT date, stock_code, quantity, market_value FROM portfolio_stock_snapshots"
        " WHERE google_sub = ? AND date >= ? ORDER BY date",
        (google_sub, row["anchor"]),
    )
    return [dict(r) for r in await cursor.fetchall()]


async def get_stock_prices_since(google_sub: str, since: str) -> list[dict]:
    """since 이후 정산의 종목별 원화 주가: date, stock_code, unit_price, quantity, market_value, fx_rate, currency.

    배당 캘린더의 배당률(주당 배당 ÷ 기준 시점 주가) 계산용. unit_price 가 없는 옛 정산은 호출부가
    market_value / quantity 로 근사한다.
    """
    db = await get_db()
    cursor = await db.execute(
        "SELECT date, stock_code, unit_price, quantity, market_value, fx_rate, currency FROM portfolio_stock_snapshots"
        " WHERE google_sub = ? AND date >= ? ORDER BY date",
        (google_sub, since),
    )
    return [dict(r) for r in await cursor.fetchall()]


async def get_held_codes_since(google_sub: str, since: str) -> list[dict]:
    """since 이후 정산에 보유(수량 > 0, 수량 미기록 정산은 평가액 > 0)로 남은 종목.

    반환: stock_code, last_date(마지막 보유 정산일).
    """
    db = await get_db()
    cursor = await db.execute(
        "SELECT stock_code, MAX(date) AS last_date FROM portfolio_stock_snapshots"
        " WHERE google_sub = ? AND date >= ? AND (quantity > 0 OR (quantity IS NULL AND market_value > 0))"
        " GROUP BY stock_code",
        (google_sub, since),
    )
    return [dict(r) for r in await cursor.fetchall()]


async def get_snapshot_stock_names(google_sub: str, codes: list[str]) -> dict[str, str]:
    """종목코드 → 비중 정산에 남은 가장 최근 종목명(코드만 남은 행 제외). 매도한 종목 표시용."""
    if not codes:
        return {}
    db = await get_db()
    marks = ",".join("?" * len(codes))
    cursor = await db.execute(
        f"SELECT stock_code, stock_name FROM portfolio_stock_weight_snapshots"
        f" WHERE google_sub = ? AND stock_code IN ({marks}) AND stock_name != stock_code ORDER BY date DESC",
        (google_sub, *codes),
    )
    names: dict[str, str] = {}
    for row in await cursor.fetchall():
        names.setdefault(row["stock_code"], row["stock_name"])
    return names


async def get_latest_stock_snapshot_rows(google_sub: str) -> list[dict]:
    """가장 최근 스냅샷 날짜의 종목별 평가액 행 (리밸런싱 현재 비중 기반).

    그룹/이름/수량은 user_portfolio 에서 보강한다 — 그룹 귀속 규칙
    (COALESCE(ps.group_name, up.group_name, '기타'))은 그룹 비중 차트를 만드는
    ``_refresh_group_snapshots`` 와 동일해, 리밸런싱 보고서의 그룹 비중이 UI 의
    그룹 비중과 같은 기준으로 계산된다. quantity 는 근사 주당가
    (market_value / quantity) 계산용 — 스냅샷 이후 수량이 바뀌면 근사치가 된다.
    """
    db = await get_db()
    cursor = await db.execute(
        """
        SELECT
            ps.date,
            ps.stock_code,
            COALESCE(up.stock_name, ps.stock_code) AS stock_name,
            COALESCE(ps.group_name, up.group_name, '기타') AS group_name,
            ps.market_value,
            up.quantity
        FROM portfolio_stock_snapshots ps
        LEFT JOIN user_portfolio up
          ON up.google_sub = ps.google_sub
         AND up.stock_code = ps.stock_code
        WHERE ps.google_sub = ?
          AND ps.date = (
              SELECT MAX(date) FROM portfolio_stock_snapshots WHERE google_sub = ?
          )
        ORDER BY ps.market_value DESC
        """,
        (google_sub, google_sub),
    )
    return [dict(r) for r in await cursor.fetchall()]


async def save_intraday_snapshot(google_sub: str, ts: str, total_value: float):
    async with transaction() as db:
        await db.execute(
            "INSERT OR REPLACE INTO portfolio_intraday (google_sub, ts, total_value) VALUES (?, ?, ?)",
            (google_sub, ts, total_value),
        )


async def get_intraday_snapshots(google_sub: str, date: str) -> list[dict]:
    """Get intraday snapshots for a given date (YYYY-MM-DD)."""
    return await get_intraday_snapshots_between(
        google_sub,
        date + "T00:00",
        date + "T99:99",
        include_start=True,
    )


async def get_intraday_snapshots_between(
    google_sub: str,
    start_ts: str,
    end_ts: str,
    *,
    include_start: bool = False,
) -> list[dict]:
    """Get intraday snapshots in a timestamp range.

    Timestamps are stored as local KST ISO minutes, so lexicographic range
    scans match chronological ordering.
    """
    db = await get_db()
    start_op = ">=" if include_start else ">"
    cursor = await db.execute(
        f"SELECT ts, total_value FROM portfolio_intraday WHERE google_sub = ? AND ts {start_op} ? AND ts < ? ORDER BY ts ASC",
        (google_sub, start_ts, end_ts),
    )
    return [dict(r) for r in await cursor.fetchall()]


async def delete_old_intraday(days_to_keep: int = 7):
    """Remove intraday data older than N days."""
    from datetime import date, timedelta
    cutoff = (date.today() - timedelta(days=days_to_keep)).isoformat()
    async with transaction() as db:
        await db.execute("DELETE FROM portfolio_intraday WHERE ts < ?", (cutoff + "T00:00",))
