"""NH 국내주식 현금 주문: 호가 조회, 주문·취소, 당일 주문 목록, 체결 통보 해석.

- 주문은 보통가(지정가)·시장가를 SOR(통합)·KRX·NXT 중 한 시장으로 보낸다. 시장을 정하지 않으면 시각·종목에 맞는
  기본 시장(domain.stock_orders.venue_plan)으로 보낸다. SOR은 시장 분할 없이(sor_mkt_sli_yn=N) 보낸다.
  KRX 시간외·애프터마켓과 신용은 지원하지 않는다.
- 전송 전에 원장 행을 만든다. 응답을 못 받으면 unknown으로 두고 당일 주문체결조회로 한 번 대조한다.
  같은 조건의 미연결 주문이 정확히 하나일 때만 연결하며 자동 재전송은 없다.
- 체결 상태의 정본은 증권사 주문체결조회다. 다른 앱(MTS·HTS)에서 낸 주문도 같은 목록에 나온다.
https://www.nhplug.com/openapi-docs/krstock/llms-full.txt
"""

import asyncio
import contextlib
import logging
import secrets

from core.cache import MemoryTTLCache, cached_fetch
from domain import stock_orders as rules
from domain.market_calendar import is_trading_day
from domain.timeutil import now_kst
from repositories import accounts, brokers, futures_rollovers
from repositories import broker_orders as ledger
from repositories.broker_secrets import BrokerError
from services.brokers import namuh, namuh_orders

logger = logging.getLogger(__name__)
BOOK = "/krstock/quote/v1/currentPrice"
EXECUTIONS = "/krstock/inquiry/v1/dailyOrderExecution"
SELLABLE = "/krstock/inquiry/v1/sellableQuantity"
BUYABLE = "/krstock/inquiry/v1/buyableQuantity"
_books = MemoryTTLCache("namuh.stock_book", 2)
_executions = MemoryTTLCache("namuh.stock_executions", 3)
# NXT 거래 종목 여부. NH는 NXT에 없는 종목의 NXT 시세 조회를 오류로 돌려준다.
_nxt = MemoryTTLCache("namuh.stock_nxt_listed", 6 * 3600)
NXT_UNLISTED_TTL = 600  # 일시 오류로 '없음'이 된 경우를 오래 붙잡지 않는다.
_locks: dict[tuple[str, str], asyncio.Lock] = {}


class OrderSessionClosed(BrokerError):
    status_code = 409


class OrderLimitExceeded(BrokerError):
    status_code = 403


async def link(user: str, account_id: str) -> dict:
    result = await brokers.get_link(user, account_id)
    if result.get("provider", "namuh") != "namuh" or result.get("product", "stocks") != "stocks":
        raise BrokerError("NH 주식·ETF로 연동한 계좌에서만 국내주식 주문을 낼 수 있습니다.")
    return result


async def eligible_accounts(user: str) -> list[dict]:
    """주문할 수 있는 NH 주식 계좌(이름·환경·가림 계좌번호). 계좌번호 원문은 내보내지 않는다."""
    names = {row["account_id"]: row["name"] for row in await accounts.list_accounts(user)}
    rows = [row for row in await brokers.list_links()
            if row["google_sub"] == user and row.get("provider", "namuh") == "namuh" and row.get("product", "stocks") == "stocks"]
    result = []
    for row in rows:
        detail = await brokers.get_link(user, row["account_id"])
        result.append({"account_id": row["account_id"], "name": names.get(row["account_id"], row["account_id"]),
                       "environment": row["environment"], "account_mask": detail.get("account_mask")})
    return sorted(result, key=lambda row: (row["environment"] != "live", row["name"]))


@contextlib.asynccontextmanager
async def _exclusive(user: str, account_id: str):
    lock = _locks.setdefault((user, account_id), asyncio.Lock())
    async with lock:
        yield


def _check_code(code: str) -> str:
    code = str(code or "").strip().upper()
    if not rules.STOCK_CODE.fullmatch(code):
        raise BrokerError("국내주식 종목코드(6자리)만 주문할 수 있습니다.")
    return code


def _first(pages: list[dict], block: str = "Output_0") -> dict:
    for page in pages:
        value = page.get(block)
        if isinstance(value, list) and value:
            value = value[0]
        if isinstance(value, dict):
            return value
    return {}


def _trading_day(now) -> bool:
    return is_trading_day(now.date()) is not False and now.weekday() < 5


async def _load_book(user: str, target: dict, code: str, venue: str) -> dict:
    pages = await namuh.pages(user, target["credential_id"], BOOK,
                              {"market_cd": rules.VENUE_QUOTE_MARKET[venue], "iem_cd": code}, target["environment"])
    raw = _first(pages)
    if not raw:
        raise BrokerError("NH 호가를 받지 못했습니다. 종목코드와 시세 이용 권한을 확인해 주세요.")
    return rules.book_from_rest(raw, code)


async def nxt_listed(user: str, target: dict, code: str) -> bool:
    """NXT에서 거래하는 종목인가. NXT 시세가 오면 거래 종목이다(조회 결과는 호가 캐시에도 넣는다)."""
    async def load():
        try:
            snapshot = await _load_book(user, target, code, "NXT")
        except BrokerError:
            return False
        _books.set(f"{target['credential_id']}:NXT:{code}", snapshot)
        return bool(snapshot.get("price"))

    return await cached_fetch(_nxt, f"{target['credential_id']}:{code}", load,
                              ttl=lambda listed: None if listed else NXT_UNLISTED_TTL)


async def plan(user: str, target: dict, code: str) -> dict:
    now = now_kst()
    return rules.venue_plan(now, trading_day=_trading_day(now), nxt_listed=await nxt_listed(user, target, code))


async def book(user: str, account_id: str, code: str, *, venue: str | None = None, force: bool = False) -> dict:
    """10단계 호가·상하한가 스냅샷(REST)과 주문 시장 안내. 시장을 안 주면 지금의 기본 시장 호가다.

    SOR은 통합 호가(UNT)를 보여 준다. 실시간 변경분은 /ws/quotes의 orderbook 메시지로 받는다.
    """
    target = await link(user, account_id)
    code = _check_code(code)
    venues = await plan(user, target, code)
    venue = venue or venues["default"] or "KRX"
    if venue not in rules.VENUES:
        raise BrokerError("주문 시장은 SOR·KRX·NXT 중 하나여야 합니다.")
    if venue != "KRX" and not venues["nxt_listed"]:
        raise BrokerError("NXT에서 거래하지 않는 종목입니다. KRX 호가를 보세요.")
    result = await cached_fetch(_books, f"{target['credential_id']}:{venue}:{code}",
                                lambda: _load_book(user, target, code, venue), force=force)
    return {**result, "tick": rules.tick_size(result.get("price") or 1, etf=bool(result.get("etf"))),
            "venue": venue, "venues": venues}


async def capacity(user: str, account_id: str, code: str, side: str, price: float | None) -> dict:
    """주문 가능 수량. 매도는 매도가능수량, 매수는 미수 없는 현금 주문가능수량이다."""
    target = await link(user, account_id)
    code = _check_code(code)
    if side == "sell":
        raw = _first(await namuh.pages(user, target["credential_id"], SELLABLE,
                                       {"act_no": target["account_no"], "iem_cd": code, "cfd_lon_cd": "00"}, target["environment"]))
        return {"side": side, "quantity": int(float(raw.get("sll_pbl_qty") or 0)), "held": int(float(raw.get("bnc_qty") or 0))}
    body = {"ost_dit_cd": "1", "act_no": target["account_no"], "iem_cd": code,
            "nmn_pr_tp_cd": rules.PRICE_TYPE_CODE["market" if price is None else "limit"], "orr_pr": int(price or 0)}
    raw = _first(await namuh.pages(user, target["credential_id"], BUYABLE, body, target["environment"]))
    return {"side": side, "quantity": int(float(raw.get("csh_orr_pbl_qty") or 0)),
            "cash": int(float(raw.get("csh_orr_pbl_amt") or 0))}


def _execution(row: dict) -> dict | None:
    def num(key):
        value = rules._number(row.get(key))
        return value if value is not None else 0

    order_no = str(int(num("itg_orr_no"))) if num("itg_orr_no") else None
    if not order_no:
        return None
    original = str(int(num("org_itg_orr_no"))) if num("org_itg_orr_no") else None
    filled, remaining = int(num("tot_cns_qty")), int(num("ny_cns_qty"))
    reason = str(row.get("orr_rjt_rsn_cd_nm") or "").strip()
    return {"order_no": order_no, "original_no": original, "code": rules.stock_code(row.get("iem_cd")),
            "name": str(row.get("iem_nm") or "").strip() or None, "side": rules._side(row.get("sby_dit_cd_nm")),
            "side_label": str(row.get("sby_dit_cd_nm") or "").strip(), "price_type": str(row.get("nmn_pr_tp_cd_nm") or "").strip(),
            "quantity": int(num("orr_qty")), "price": num("orr_pr") or None, "filled": filled,
            "avg_price": num("cns_avg_uit_pr") or None, "remaining": remaining, "cancelled": int(num("can_qty")),
            "media": str(row.get("orr_mdi") or "").strip() or None,
            "rejected": reason if reason and reason not in {"0000", "정상"} else None,
            "market": str(row.get("rmt_mkt_cd") or "").strip() or None}


async def _broker_orders(user: str, target: dict, order_date: str, *, force: bool = False) -> list[dict]:
    async def load():
        pages = await namuh.pages(user, target["credential_id"], EXECUTIONS,
                                  {"orr_dt": order_date, "act_no": target["account_no"], "orr_mkt_cd": "00", "ost_cns_dit": "0"},
                                  target["environment"])
        rows = []
        for page in pages:
            block = page.get("Output_0")
            for raw in block if isinstance(block, list) else [block] if isinstance(block, dict) else []:
                if isinstance(raw, dict) and (row := _execution(raw)):
                    rows.append(row)
        return rows

    return await cached_fetch(_executions, f"{target['account_id']}:{order_date}", load, force=force)


async def executions(user: str, account_id: str, order_date: str, *, force: bool = False) -> list[dict]:
    """그날의 NH 주문체결조회 행(외부 주문 포함). 분할 주문 실행기가 자식 주문 체결을 확정할 때 쓴다."""
    return await _broker_orders(user, await link(user, account_id), order_date, force=force)


async def reconcile(user: str, account_id: str, order_id: int) -> dict:
    """응답을 못 받은 원장 주문을 다시 대사한다. 이미 주문번호가 있으면 그대로 돌려준다."""
    order = await ledger.get(user, order_id)
    if order["broker_order_no"]:
        return order
    return await _reconcile(user, await link(user, account_id), order)


def _public(order: dict) -> dict:
    return {key: order.get(key) for key in ("order_id", "account_id", "environment", "source", "client_order_id", "stock_code",
                                            "stock_name", "side", "order_type", "quantity", "price", "order_date", "venue",
                                            "broker_order_no", "state", "message", "created_at", "updated_at")}


async def today(user: str, account_id: str, *, code: str | None = None, force: bool = False) -> dict:
    """당일 주문 목록: 증권사 주문체결조회(외부 주문 포함)에 허브 원장의 출처를 붙인다."""
    target = await link(user, account_id)
    order_date = now_kst().strftime("%Y%m%d")
    rows = await _broker_orders(user, target, order_date, force=force)
    local = await ledger.for_day(user, account_id, order_date)
    by_number = {number: row for row in local for number in ledger.numbers(row)}
    merged = []
    for row in rows:
        mine = by_number.get(row["order_no"]) or by_number.get(row["original_no"] or "")
        merged.append({**row, "source": mine["source"] if mine else "external", "order_id": mine["order_id"] if mine else None})
    pending = [_public(row) for row in local if not row["broker_order_no"]]
    if code:
        code = _check_code(code)
        merged = [row for row in merged if row["code"] == code]
        pending = [row for row in pending if row["stock_code"] == code]
    return {"account_id": account_id, "environment": target["environment"], "order_date": order_date,
            "orders": merged, "unconfirmed": pending}


async def _reconcile(user: str, target: dict, order: dict) -> dict:
    """응답을 못 받은 주문을 당일 주문체결조회에서 찾는다. 같은 조건의 미연결 원주문이 하나일 때만 연결한다."""
    try:
        rows = await _broker_orders(user, target, order["order_date"], force=True)
    except BrokerError:
        return order
    known = await ledger.known_numbers(user, order["account_id"], order["order_date"])
    candidates = [row for row in rows if not row["original_no"] and row["order_no"] not in known
                  and row["code"] == order["stock_code"] and row["side"] == order["side"]
                  and row["quantity"] == int(order["quantity"])
                  and (order["price"] is None or float(row["price"] or 0) == float(order["price"]))
                  and (not row.get("market") or row["market"] == order.get("venue", "KRX"))]
    if len(candidates) != 1:
        return order
    await ledger.update(order["order_id"], broker_order_no=candidates[0]["order_no"], state="accepted",
                        message="응답은 받지 못했으나 NH 주문체결조회에서 주문을 확인했습니다.")
    return await ledger.get(user, order["order_id"])


async def place(user: str, account_id: str, request: dict, *, source: str = "hub", api_key: dict | None = None) -> dict:
    """주문 1건. 검증을 통과해야 원장에 기록하고 NH로 보낸다. 자동 재전송은 없다."""
    target = await link(user, account_id)
    if request.get("environment") and request["environment"] != target["environment"]:
        raise BrokerError("요청한 투자 환경(실계좌·모의)과 연결 계좌가 다릅니다.")
    code, side, order_type = _check_code(request["code"]), request["side"], request["order_type"]
    quantity = int(request["quantity"])
    price = None if order_type == "market" else float(request["price"])
    client_order_id = request.get("client_order_id")
    if client_order_id and (existing := await ledger.by_client_id(user, source, client_order_id)):
        return {**_public(existing), "replayed": True}
    async with _exclusive(user, account_id):
        now = now_kst()
        venues = await plan(user, target, code)
        venue = request.get("venue") or venues["default"]
        if not venue:
            raise OrderSessionClosed(rules.closed_message(venues))
        error = rules.session_error(now, trading_day=venues["trading_day"], venue=venue, order_type=order_type,
                                    nxt_listed=venues["nxt_listed"])
        if error:
            raise OrderSessionClosed(error)
        snapshot = await book(user, account_id, code, venue=venue, force=True)
        if price is not None and (error := rules.price_error(price, snapshot)):
            raise BrokerError(error)
        amount = rules.order_amount(quantity, price, snapshot, side)
        order_date = now.strftime("%Y%m%d")
        if api_key:
            if amount is None or amount > api_key["max_order_amount"]:
                raise OrderLimitExceeded(f"주문 금액이 이 키의 주문당 한도({api_key['max_order_amount']:,}원)를 넘습니다.")
            if await ledger.count_for_key(api_key["key_id"], order_date) >= api_key["daily_order_limit"]:
                raise OrderLimitExceeded(f"이 키의 하루 주문 한도({api_key['daily_order_limit']}건)를 모두 사용했습니다.")
        order_id = await ledger.create(user, account_id, environment=target["environment"], source=source,
                                       api_key_id=api_key["key_id"] if api_key else None, client_order_id=client_order_id,
                                       code=code, name=snapshot.get("name"), side=side, order_type=order_type,
                                       quantity=quantity, price=price, order_date=order_date, venue=venue)
        body = {"act_no": target["account_no"], "iem_cd": code, "orr_qty": quantity,
                "nmn_pr_tp_cd": rules.PRICE_TYPE_CODE[order_type], "orr_cnd_dit_cd": "00", "ssl_nmn_pr_dit_cd": "00",
                "rmt_mkt_cd": venue, "sor_mkt_sli_yn": "N"}
        if price is not None:
            body["orr_pr"] = int(price)
        path = namuh_orders.STOCK_BUY if side == "buy" else namuh_orders.STOCK_SELL
        try:
            result = await namuh_orders.submit(user, target["credential_id"], target["environment"], path, body)
        except namuh_orders.OrderOutcomeUnknown as exc:
            await ledger.update(order_id, state="unknown", message=str(exc))
            order = await _reconcile(user, target, await ledger.get(user, order_id))
            _executions.clear()
            logger.warning("NH 주식 주문 결과 불명: order=%s", order_id)
            return _public(order)
        except BrokerError as exc:
            await ledger.update(order_id, state="rejected", message=str(exc))
            raise
        await ledger.update(order_id, broker_order_no=result["order_no"], child_order_nos=",".join(result.get("children") or []) or None,
                            state="accepted", message=result["message"] or "주문이 접수되었습니다.")
        _executions.clear()
        logger.info("NH 주식 주문 접수: order=%s source=%s venue=%s children=%d", order_id, source.split(":")[0], venue,
                    len(result.get("children") or []))
        return _public(await ledger.get(user, order_id))


async def cancel(user: str, account_id: str, order_no: str, *, api_key: dict | None = None) -> dict:
    """미체결 잔량 전부를 취소한다. API 키는 그 키로 낸 주문만 취소할 수 있다."""
    target = await link(user, account_id)
    order_no = str(order_no or "").strip()
    if not order_no.isdigit():
        raise BrokerError("취소할 NH 주문번호가 올바르지 않습니다.")
    async with _exclusive(user, account_id):
        order_date = now_kst().strftime("%Y%m%d")
        rows = await _broker_orders(user, target, order_date, force=True)
        row = next((row for row in rows if row["order_no"] == order_no), None)
        if not row:
            raise BrokerError("오늘 주문에서 해당 주문번호를 찾을 수 없습니다.")
        if row["remaining"] <= 0:
            raise BrokerError("취소할 미체결 수량이 없습니다.")
        if api_key:
            mine = [order for order in await ledger.for_day(user, account_id, order_date)
                    if order_no in ledger.numbers(order) and order.get("source") == f"api:{api_key['key_id']}"]
            if not mine:
                raise OrderLimitExceeded("이 API 키로 낸 주문만 취소할 수 있습니다.")
        body = {"act_no": target["account_no"], "org_mkt_orr_no": int(order_no), "all_pat_dit_cd": "1", "iem_cd": row["code"]}
        try:
            result = await namuh_orders.submit(user, target["credential_id"], target["environment"], namuh_orders.STOCK_CANCEL, body)
        finally:
            _executions.clear()
        local = await ledger.for_day(user, account_id, order_date)
        for order in local:
            if order_no in ledger.numbers(order):
                await ledger.update(order["order_id"], message=f"취소 접수: {result['order_no']}")
        return {"order_no": order_no, "cancel_order_no": result["order_no"], "message": result["message"] or "취소가 접수되었습니다."}


async def fill_event(user: str, account_id: str, environment: str, body: dict) -> dict | None:
    """체결통보 1건 → 브라우저 알림. 허브·API로 낸 주문이면 출처를 붙이고, 아니면 외부 체결이다."""
    fill = rules.fill_from_notice(body)
    if not fill:
        return None
    _executions.clear()
    origin = "external"
    if fill["order_no"]:
        mine = await ledger.match_number(user, account_id, fill["order_no"])
        if mine:
            origin = "api" if mine["source"].startswith("api:") else "algo" if mine["source"].startswith("algo:") else "hub"
            # 우리가 낸 주문은 원장의 매매 방향이 정본이다. 통보 코드(slbygb) 해석은 외부 체결에만 쓰고,
            # 어긋나면 기록해 둔다(코드 값만 — 계좌·주문번호는 남기지 않는다).
            if fill["side"] != mine["side"]:
                logger.info("NH 체결통보 매매구분 코드 %r → %s, 원장 %s", str(body.get("slbygb"))[:4], fill["side"], mine["side"])
            fill["side"] = mine["side"]
        elif await futures_rollovers.has_order_number(user, account_id, fill["order_no"]):
            origin = "hub"
    account = await accounts.get_account(user, account_id)
    return {"type": "fill", "id": secrets.token_hex(8), "account_id": account_id,
            "account_name": (account or {}).get("name"), "environment": environment, "origin": origin, **fill}
