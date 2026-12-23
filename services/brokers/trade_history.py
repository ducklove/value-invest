"""NH 국내주식 체결 이력 수집. 일자별 주문체결조회만 읽고 주문 API는 쓰지 않는다.

- 다른 앱(MTS·HTS) 주문도 같은 응답에 나온다. 지난 날짜는 그날이 지난 뒤 한 번만 조회한다.
- 해외 체결은 여기서 조회하지 않는다. 5분마다 받는 해외 거래내역(services/brokers/activity.py)에서 함께 저장한다.
- 선물 계좌는 제외한다. 체결 이력 조회가 지난 일자를 돌려주지 않는다(2026-12-23 운영 확인).
"""

import asyncio
import logging
from datetime import date, datetime, timedelta

import aiosqlite

from core.cache import FETCH_ERRORS
from domain.market_calendar import is_trading_day
from domain.timeutil import KST
from repositories import broker_trades, brokers
from repositories.broker_secrets import BrokerError
from services.brokers import namuh
from services.brokers.stock_orders import EXECUTIONS, _execution

logger = logging.getLogger(__name__)
BACKFILL_DAYS = 30
# 한 번에 앱키 잠금을 오래 잡지 않는다. 주문·잔고 조회가 사이에 들어갈 수 있다.
DAYS_PER_RUN = 6
TICK_SECONDS = 600.0
INITIAL_DELAY_SECONDS = 150.0
_COLLECT_ERRORS = (*FETCH_ERRORS, aiosqlite.Error)
_locks: dict[str, asyncio.Lock] = {}


def fills(pages: list[dict], day: str) -> list[dict]:
    """체결 수량이 있는 주문만 남긴다. 목록이 없거나 해석할 수 없으면 빈 날로 확정하지 않는다."""
    result = []
    for page in pages:
        rows = page.get("Output_0")
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise BrokerError("NH 체결내역 응답을 확인할 수 없어 이전 내역을 유지했습니다.")
        for raw in rows:
            row = _execution(raw)
            if not row or row["filled"] <= 0:
                continue
            if row["side"] is None or not row["avg_price"] or not row["code"]:
                raise BrokerError("NH 체결내역의 종목·매매구분·단가를 확인할 수 없어 이전 내역을 유지했습니다.")
            # NH는 NXT 거래 종목의 이름 앞에 '*'를 붙인다.
            result.append({"date": day, "stock_code": row["code"], "stock_name": (row["name"] or "").lstrip("* "),
                           "side": row["side"], "currency": "KRW", "quantity": row["filled"], "amount": row["filled"] * row["avg_price"]})
    return result


async def _collect_day(user: str, link: dict, day: date) -> None:
    pages = await namuh.pages(user, link["credential_id"], EXECUTIONS, {
        "orr_dt": day.strftime("%Y%m%d"), "act_no": link["account_no"], "orr_mkt_cd": "00", "ost_cns_dit": "0"}, "live")
    await broker_trades.replace_domestic_day(user, link, day.isoformat(), fills(pages, day.isoformat()))


def eligible(row: dict) -> bool:
    return row.get("provider") == "namuh" and row.get("environment") == "live" and row.get("product", "stocks") == "stocks"


async def collect_account(user: str, aid: str, *, include_today: bool = False, now: datetime | None = None) -> None:
    """아직 확정하지 않은 최근 거래일을 새 날짜부터 채운다. 소유자가 아니면 get_link가 거절한다."""
    link = await brokers.get_link(user, aid)
    if not eligible(link):
        return
    async with _locks.setdefault(aid, asyncio.Lock()):
        today = (now or datetime.now(KST)).date()
        since = today - timedelta(days=BACKFILL_DAYS)
        done = await broker_trades.settled_days(user, link["account_fingerprint"], since.isoformat())
        past = [today - timedelta(days=offset) for offset in range(1, BACKFILL_DAYS + 1)]
        # 달력에 없는 해(None)는 휴장으로 단정하지 않고 조회한다.
        missing = [day for day in past if day.isoformat() not in done and is_trading_day(day) is not False][:DAYS_PER_RUN]
        if include_today and is_trading_day(today) is not False:
            missing.insert(0, today)
        for day in missing:
            await _collect_day(user, link, day)


async def refresh(user: str, account_id: str | None = None) -> list[dict]:
    """화면에서 부른다. 계좌 하나의 실패가 다른 계좌를 막지 않으며 실패 사유를 돌려준다."""
    errors = []
    for row in await brokers.list_links():
        if row["google_sub"] != user or not eligible(row) or (account_id and row["account_id"] != account_id):
            continue
        try:
            await collect_account(user, row["account_id"], include_today=True)
        except BrokerError as exc:
            errors.append({"account_id": row["account_id"], "message": str(exc)})
    return errors


async def run_loop(stop: asyncio.Event, *, initial_delay_seconds: float = INITIAL_DELAY_SECONDS) -> None:
    """화면을 열지 않아도 지난 거래일 체결을 채운다. 확정된 날은 다시 조회하지 않는다."""
    delay = initial_delay_seconds
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
            return
        except TimeoutError:
            pass
        delay = TICK_SECONDS
        for row in await brokers.list_links():
            if stop.is_set():
                return
            if not eligible(row):
                continue
            try:
                await collect_account(row["google_sub"], row["account_id"])
            except _COLLECT_ERRORS as exc:
                logger.warning("NH 체결 이력 수집 보류: %s", type(exc).__name__)
