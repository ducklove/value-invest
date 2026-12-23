"""증권사 계좌 스냅샷을 완전히 조회한 뒤 원장·합산 잔고를 원자적으로 교체한다."""

import asyncio
import json
from datetime import date, datetime, timedelta, timezone

from domain.broker_assets import is_futures_value
from domain.portfolio_order import initial_order_key
from repositories import account_holdings as holdings
from repositories import broker_activity, broker_cash_reviews, broker_trades, brokers, futures_pairs, portfolio_order
from repositories.broker_secrets import BrokerError
from repositories.db import transaction
from services.brokers import activity, cash_trades
from services.brokers.symbols import domestic_code as domestic_code
from services.brokers.symbols import foreign_code as foreign_code
from services.brokers.symbols import records as records
from services.brokers.symbols import summary as summary

_sync_locks: dict[str, asyncio.Lock] = {}
# 배당 입금은 처리일(trd_dt)보다 실거래일이 앞서는 소급 등록이 있어 넉넉히 겹쳐 다시 읽는다.
ACTIVITY_OVERLAP_DAYS = 30
# 최초 가져오기는 최근 12개월(운영에서 365일 한 번 조회 확인).
ACTIVITY_INITIAL_DAYS = 365
# 자동 동기화의 거래내역 재조회 최소 간격(초). 기간 지정 가져오기는 제한하지 않는다.
ACTIVITY_MIN_INTERVAL = 300
# 가져오기 실패 후 자동 재조회 간격 상한(초). 실패할 때마다 최소 간격의 2배로 늘린다.
ACTIVITY_MAX_BACKOFF = 3600


def _recent(stamp_text: str | None, seconds: float | None = None) -> bool:
    if not stamp_text:
        return False
    try:
        last = datetime.fromisoformat(stamp_text)
    except ValueError:
        return False
    now = datetime.now(activity.KST).replace(tzinfo=None)
    return 0 <= (now - last.replace(tzinfo=None)).total_seconds() < (ACTIVITY_MIN_INTERVAL if seconds is None else seconds)


def _backing_off(state: dict | None) -> bool:
    """연속 실패 후에는 마지막 시도부터 5분·10분·20분…(최대 1시간) 동안 자동 재조회하지 않는다."""
    failures = (state or {}).get("failed_attempts") or 0
    if not failures:
        return False
    return _recent(state.get("attempted_at"), min(ACTIVITY_MIN_INTERVAL * 2 ** (failures - 1), ACTIVITY_MAX_BACKOFF))


async def fetch_snapshot(user: str, link: dict) -> tuple[list[dict], dict]:
    from services.brokers.registry import get_adapter
    return await get_adapter(link.get("provider", "namuh")).fetch_snapshot(user, link)


async def sync_account(user: str, aid: str, *, include_activity: bool = False, start: date | None = None, end: date | None = None) -> dict:
    async with _sync_locks.setdefault(aid, asyncio.Lock()):
        link = await brokers.get_link(user, aid)
        from services.brokers.registry import get_adapter
        adapter = get_adapter(link.get("provider", "namuh"))
        import_activity = include_activity and adapter.definition.activity and link["environment"] == "live"
        if not adapter.definition.activity and (start is not None or end is not None):
            raise BrokerError(f"{adapter.definition.name} 수입·입출금 거래내역 가져오기는 아직 지원하지 않습니다. 잔고는 자동 갱신됩니다.")
        try:
            entries = None
            activity_error = None
            if import_activity:
                previous_state = await broker_activity.state(user, aid)
                last = previous_state["last_import_at"] if previous_state else None
                until = end or datetime.now(activity.KST).date()
                since = start or (date.fromisoformat(last[:10]) - timedelta(days=ACTIVITY_OVERLAP_DAYS)
                                  if last else until - timedelta(days=ACTIVITY_INITIAL_DAYS))
                if start is None:
                    since = max(since, until - timedelta(days=ACTIVITY_INITIAL_DAYS))
            if import_activity and start is None and end is None and (_recent(last) or _backing_off(previous_state)):
                # 배당 전용 통보가 없어 자주 재조회할 이유가 없다. 잔고는 계속 60초마다 갱신한다.
                # 실패한 가져오기도 같은 간격(이후 지수 증가)으로만 재시도해 최초 365일 조회 반복을 막는다.
                import_activity = False
            if import_activity:
                try:
                    entries = await adapter.fetch_activity(user, link, since, until)
                except BrokerError as exc:
                    # NH 운영 응답에는 원장 식별 필드가 없을 수 있다. 거래를 추정하거나
                    # 일부만 저장하지 않고, 독립적으로 검증한 잔고 조회는 계속한다.
                    activity_error = str(exc)
            rows, balances = await fetch_snapshot(user, link)
            futures_mapping = {}
            if link.get("product") == "krfuture":
                from services.brokers.futures_underlyings import underlying_codes
                futures_mapping = await underlying_codes()
            trades = None
            review_namuh_stocks = (include_activity and link.get("provider", "namuh") == "namuh"
                                   and link["environment"] == "live" and link.get("product", "stocks") == "stocks")
            review_trades = review_namuh_stocks and all(key in balances.get("KRW", {}) for key in ("nxt_dd_dca", "nxt2_dd_dca"))
            if review_trades:
                try:
                    # 거래내역의 5분 제한과 무관하게 체결 직후 조회한다. D+2 잔고는 이미 매매를 포함한다.
                    trades = await cash_trades.fetch(user, link, balances)
                except BrokerError as exc:
                    activity_error = activity_error or str(exc)
            from services.portfolio.currencies import CURRENCY_TO_FX_CODE
            from services.portfolio.fx import cached_rate_for_currency
            # 추가 환율 요청 없이 신선한 캐시만 사용한다. 사유 중요도 판단용이며 성과 환산은 하지 않는다.
            review_fx = {currency: cached_rate_for_currency(currency) for currency in CURRENCY_TO_FX_CODE}
            async with transaction() as db:
                current = await brokers.get_link(user, aid)
                if any(current.get(key) != link.get(key) for key in ("credential_id", "account_fingerprint", "product", "provider", "environment")):
                    raise BrokerError("동기화 중 계좌 연결이 변경되었습니다. 다시 시도해 주세요.")
                await holdings.initialize(db, user)
                if futures_mapping:
                    await futures_pairs.capture(user, futures_mapping)
                if entries is not None:
                    await broker_activity.store(user, link, entries)
                    if isinstance(entries, activity.ActivityBatch):
                        await broker_cash_reviews.store_evidence(db, user, link, entries)
                        if entries.stock_trades is not None:
                            await broker_trades.replace_overseas(db, user, link, entries.stock_trades, entries.start, entries.end)
                elif activity_error:
                    await broker_activity.set_error(user, aid, activity_error)
                if trades is not None:
                    await broker_cash_reviews.store_trades(db, user, link, trades)
                previous = await holdings.list_positions(user, aid)
                other = [r for r in await holdings.list_positions(user) if r["account_id"] != aid]
                for row in rows:
                    conflict = next((r for r in other if r["stock_code"] == row["stock_code"] and r["currency"] != row["currency"]), None)
                    if conflict:
                        raise BrokerError(f"{row['stock_code']}의 거래 통화가 다릅니다 "
                                          f"(기존 계좌 {conflict['currency']}, 증권사 {row['currency']}). 종목과 통화를 확인해 주세요.")
                    if not row["stock_code"].startswith("CASH_") and not is_futures_value(row["stock_code"]) and any(r["stock_code"] == row["stock_code"] and r["quantity"] * row["quantity"] < 0 for r in other):
                        raise BrokerError("다른 계좌의 공매도 잔고와 충돌하여 동기화를 보류했습니다.")
                now = datetime.now(timezone.utc).isoformat()
                previous_balances = json.loads(current["balances_json"]) if review_namuh_stocks else {}
                settlement_delta = cash_trades.settlement_delta(previous_balances, balances) if review_trades else None
                foreign_settling = cash_trades.pending_foreign_settlements(previous_balances, balances) if review_namuh_stocks else set()
                await broker_cash_reviews.observe(db, user, current, rows, previous, fx_rates=review_fx,
                                                  trades=trades, settling=review_trades, settlement_delta=settlement_delta,
                                                  foreign_settling=foreign_settling)
                if isinstance(entries, activity.ActivityBatch):
                    await broker_cash_reviews.reconcile_related(db, user)
                created = {r["stock_code"]: r["created_at"] for r in previous}
                await db.execute("DELETE FROM account_holdings WHERE google_sub=? AND account_id=?", (user, aid))
                for row in rows:
                    await db.execute("INSERT INTO account_holdings VALUES (?,?,?,?,?,?,?,?,?,?)", (user, aid, row["stock_code"], row["stock_name"],
                        row["quantity"], row["avg_price"], row["avg_price_currency"], row["currency"], created.get(row["stock_code"], now), now))
                # 신규 합산 항목은 맨 앞에 삽입되므로 역순으로 생성한다.
                codes = {r["stock_code"] for r in previous + rows}
                for code in sorted(codes, key=lambda code: initial_order_key(code, link.get("product")), reverse=True):
                    metadata = {}
                    imported = next((row for row in rows if row["stock_code"] == code and row.get("memo")), None)
                    if imported:
                        # 메모의 만기일 줄만 관리하고 사용자가 쓴 나머지 메모는 보존한다.
                        old = await (await db.execute("SELECT memo FROM user_portfolio WHERE google_sub=? AND stock_code=?", (user, code))).fetchone()
                        notes = [line for line in str(old["memo"] or "").splitlines() if not line.startswith("만기일 ")] if old else []
                        metadata["memo"] = "\n".join([imported["memo"], *notes])
                    await holdings.rebuild(user, code, **metadata)
                if futures_mapping:
                    await futures_pairs.apply(user, futures_mapping)
                if current["last_sync_at"] is None:
                    await portfolio_order.reset(user, aid)
                snapshot = {**balances.get("_snapshot", {}), "synced_at": now} if "_snapshot" in balances else {}
                await db.execute("UPDATE portfolio_accounts SET broker_snapshot_json=? WHERE google_sub=? AND account_id=?",
                                 (json.dumps(snapshot, ensure_ascii=False), user, aid))
                await db.execute("UPDATE broker_account_links SET last_sync_at=?,sync_error=NULL,balances_json=? WHERE google_sub=? AND account_id=?",
                                 (now, json.dumps(balances), user, aid))
            if snapshot.get("display") == "holdings":
                # 커밋 뒤에만 시세 캐시를 바꾼다. 재시작 시에는 저장된 스냅샷에서 복구한다.
                from services.stock_quotes import remember_quote
                for position in snapshot["positions"]:
                    remember_quote(position["stock_code"], {"price": position["current_price"],
                        "date": snapshot["as_of_date"], "fetched_at": now, "source": "namuh_balance"})
            return {"ok": True, "holdings_count": len(rows), "synced_at": now, "balances": balances,
                    "activity_error": activity_error}
        except BrokerError as exc:
            # 잔고 해석 실패를 수입·입출금 조회 오류로 복사하지 않는다.
            # 두 조회가 모두 실패했다면 각자의 원인을 보존한다.
            if import_activity and activity_error:
                await broker_activity.set_error(user, aid, activity_error)
            elif entries is not None:
                # 가져온 내역이 잔고 실패로 함께 롤백됐다. 같은 조회를 매 주기 반복하지 않도록 시도만 기록한다.
                await broker_activity.set_error(user, aid, None)
            async with transaction() as db:
                await db.execute("UPDATE broker_account_links SET sync_error=? WHERE google_sub=? AND account_id=?", (str(exc), user, aid))
            raise
