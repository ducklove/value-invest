"""NH 주식선물 롤오버. 보유 근월물을 이후 결제월로 옮기는 주문을 사용자가 확인한 경우에만 보낸다.

두 가지 방식을 지원한다.
- 스프레드: 거래소 스프레드 종목(m_stkfutsp) 주문 1건. 두 월물이 함께 체결되어 한쪽만 남지 않는다.
- 개별 주문: 근월물 청산을 IOC로 먼저 내고, 체결된 수량만큼만 원월물을 IOC로 낸다. 원래 포지션보다
  노출이 커지지 않는다. 원월물이 덜 체결되면 부족분을 화면에서 다시 주문한다(continue_rollover).

매 주문 직전에 실시간 잔고의 청산가능수량, 접속매매 여부, 가격제한폭, 기준가 대비 3% 이내를 확인한다.
NH 주문체결내역은 체결 1건마다 한 행이고 한 주문의 행이 여러 페이지에 걸친다(운영 확인 2026-12-08).
체결수량은 같은 주문번호 행의 합계다.
"""

import asyncio
import contextlib
import logging

import httpx

from core.cache import MemoryTTLCache
from core.http import get_http_client
from domain import futures_rollover as rules
from domain.market_calendar import is_trading_day
from domain.timeutil import now_kst
from repositories import brokers
from repositories import futures_rollovers as ledger
from repositories.broker_secrets import BrokerError
from services.brokers import namuh, namuh_orders
from services.brokers.derivatives import contract_code, domestic_quantity
from services.brokers.futures_contracts import contract_terms
from services.brokers.parsing import number, record_block

logger = logging.getLogger(__name__)
FUTURES_MASTER = "https://www.nhplug.com/instruments/m_stkfut.mst"
SPREAD_MASTER = "https://www.nhplug.com/instruments/m_stkfutsp.mst"
BALANCE = "/krfuture/inquiry/v1/balance"
QUOTE = "/krfuture/quote/v1/day"
HISTORY = "/krfuture/inquiry/v1/orderExecutionHistory"
IOC_POLLS = 4
_masters = MemoryTTLCache("namuh.futures_rollover_masters", 6 * 3600)
_master_lock = asyncio.Lock()
_account_locks: dict[tuple[str, str], asyncio.Lock] = {}


async def masters() -> tuple[list[dict], list[dict]]:
    cached = _masters.get("rows", copy=False)
    if cached:
        return cached
    async with _master_lock:
        cached = _masters.get("rows", copy=False)
        if cached:
            return cached
        client = await get_http_client("namuh")
        try:
            response = await client.get(FUTURES_MASTER, timeout=10)
            response.raise_for_status()
            futures = rules.parse_master(response.content, spread=False)
            if len(futures) < 1000:
                raise ValueError("NH 주식선물 종목마스터 건수 부족")
        except (httpx.HTTPError, ValueError):
            stale = _masters.get("rows", allow_stale=True, copy=False)
            if stale:
                return stale
            raise BrokerError("NH 주식선물 종목마스터를 받지 못했습니다. 잠시 후 다시 시도해 주세요.") from None
        try:
            response = await client.get(SPREAD_MASTER, timeout=10)
            response.raise_for_status()
            spreads = rules.parse_master(response.content, spread=True)
        except (httpx.HTTPError, ValueError):
            # 스프레드 마스터가 없어도 개별 주문 롤오버는 할 수 있다.
            logger.warning("NH 주식선물 스프레드 마스터 조회 실패")
            spreads = []
        _masters.set("rows", (futures, spreads))
        return futures, spreads


async def _link(user: str, account_id: str) -> dict:
    link = await brokers.get_link(user, account_id)
    if link.get("provider", "namuh") != "namuh" or link.get("product") != "krfuture":
        raise BrokerError("NH 국내선물·옵션으로 연동한 계좌에서만 롤오버할 수 있습니다.")
    return link


@contextlib.asynccontextmanager
async def _exclusive(user: str, account_id: str):
    lock = _account_locks.setdefault((user, account_id), asyncio.Lock())
    if lock.locked():
        raise BrokerError("이 계좌의 롤오버 주문을 처리하고 있습니다. 결과를 확인한 뒤 다시 시도해 주세요.")
    async with lock:
        yield


def _optional(row: dict, key: str) -> float | None:
    return number(row, key) if row.get(key) not in (None, "") else None


async def _positions(user: str, link: dict) -> dict[str, dict]:
    """주간 잔고의 계약별 순포지션과 청산가능수량. 주식선물은 야간에 거래하지 않는다."""
    pages = await namuh.pages(user, link["credential_id"], BALANCE, {"act_no": link["account_no"]}, link["environment"])
    grouped: dict[str, dict] = {}
    for page in pages:
        for row in record_block(page, "Output_0"):
            signed = domestic_quantity(row, night=False)
            if not signed:
                continue
            code = contract_code(row)
            item = grouped.setdefault(code, {"raw_name": str(row.get("iem_nm") or code).strip(), "signed": 0.0,
                                             "liquidatable": 0.0, "known": True, "average_price": None, "current_price": None})
            item["signed"] += signed
            if row.get("lqd_pbl_qty") in (None, ""):
                item["known"] = False
            else:
                item["liquidatable"] += number(row, "lqd_pbl_qty")
            item["average_price"] = _optional(row, "avg_pr")
            item["current_price"] = _optional(row, "now_pr")
    positions = {}
    for code, item in grouped.items():
        if not item["signed"]:
            continue
        positions[code] = {"code": code, "name": rules.display_name(item["raw_name"]), "raw_name": item["raw_name"],
                           "side": "long" if item["signed"] > 0 else "short", "quantity": int(abs(item["signed"])),
                           "liquidatable": int(item["liquidatable"]) if item["known"] else None,
                           "average_price": item["average_price"], "current_price": item["current_price"]}
    return positions


async def _quote(user: str, link: dict, code: str) -> dict:
    pages = await namuh.pages(user, link["credential_id"], QUOTE, {"iem_cd": code}, link["environment"])
    block = pages[-1].get("Output_0")
    if isinstance(block, list) and len(block) == 1:
        block = block[0]
    try:
        if not isinstance(block, dict):
            raise ValueError("시세 응답이 비어 있습니다.")
        return rules.normalize_quote(block, code)
    except ValueError as exc:
        raise BrokerError(f"{code} 시세를 확인하지 못했습니다. {exc}") from None


def _pair(futures: list[dict], near_code: str, far_code: str) -> tuple[dict, dict]:
    try:
        return rules.pair(futures, near_code, far_code)
    except ValueError as exc:
        raise BrokerError(str(exc)) from None


def _public_rollover(item: dict) -> dict:
    return {key: value for key, value in item.items() if key != "google_sub"}


async def plan(user: str, account_id: str) -> dict:
    link = await _link(user, account_id)
    futures, spreads = await masters()
    positions = await _positions(user, link)
    by_code = {row["code"]: row for row in futures}
    items = []
    for position in positions.values():
        meta = by_code.get(position["code"])
        item = {key: value for key, value in position.items() if key != "raw_name"}
        if not meta:
            items.append({**item, "supported": False, "reason": "주식선물이 아닌 계약은 롤오버 대상이 아닙니다.", "targets": []})
            continue
        try:
            expiry = (await contract_terms(user, link, position["code"], position["raw_name"]))["expiry_date"]
        except BrokerError:
            expiry = None
        targets = [{"code": row["code"], "month": row["month"], "name": rules.display_name(row["name"]),
                    "spread_code": rules.spread_code(spreads, meta, row),
                    "held_quantity": (positions[row["code"]]["quantity"] * (1 if positions[row["code"]]["side"] == "long" else -1)
                                      if row["code"] in positions else 0)}
                   for row in rules.targets(futures, position["code"])]
        items.append({**item, "supported": bool(targets), "reason": None if targets else "이후 결제월 계약이 없습니다.",
                      "underlying": meta["underlying"], "underlying_name": meta["underlying_name"], "month": meta["month"],
                      "multiplier": meta["multiplier"], "expiry_date": expiry, "targets": targets})
    items.sort(key=lambda row: (row.get("expiry_date") or "9999-99-99", row["code"]))
    now = now_kst()
    return {"account_id": account_id, "account_mask": link["account_mask"], "environment": link["environment"],
            "as_of": now.isoformat(timespec="seconds"),
            "session_error": rules.session_error(now, trading_day=is_trading_day(now.date()), last_trade_date=None),
            "positions": items, "rollovers": [_public_rollover(row) for row in await ledger.recent(user, account_id)]}


async def quotes(user: str, account_id: str, near_code: str, far_code: str, side: str) -> dict:
    link = await _link(user, account_id)
    futures, spreads = await masters()
    near, far = _pair(futures, near_code, far_code)
    spread = rules.spread_code(spreads, near, far)
    near_quote = await _quote(user, link, near["code"])
    far_quote = await _quote(user, link, far["code"])
    spread_quote = await _quote(user, link, spread) if spread else None
    return {"near": near_quote, "far": far_quote, "spread": spread_quote, "spread_code": spread,
            "multiplier": near["multiplier"], "suggestions": rules.suggestions(side, near_quote, far_quote, spread_quote),
            "as_of": now_kst().isoformat(timespec="seconds")}


def _int(value) -> int | None:
    try:
        return int(float(str(value).strip()))
    except (TypeError, ValueError):
        return None


async def _history(user: str, link: dict, order_date: str, order_no: int | None = None) -> list[dict]:
    """해당일 선물옵션 주문·체결 행. 주문번호 역순이므로 더 작은 번호가 보이면 대상 주문의 행을 모두 받은 것이다."""
    def seen_older(page):
        rows = page.get("Output_0")
        return isinstance(rows, list) and any(isinstance(row, dict) and (_int(row.get("fno_orr_no")) or 0) < order_no
                                              for row in rows)

    pages = await namuh.pages(user, link["credential_id"], HISTORY, {
        "act_no": link["account_no"], "orr_dt": order_date, "cns_dit_cd": "0", "sot_dit": "1",
        "sby_dit_cd": "0", "iem_dit": "9"}, link["environment"], until=seen_older if order_no else None)
    return [row for page in pages for row in record_block(page, "Output_0")]


def _spread_fills(rows: list[dict]) -> tuple[int, float | None, bool]:
    """스프레드 체결은 다리마다 한 행씩, 같은 종목코드·같은 수량으로 근월 → 원월 순서로 연달아 기록된다.

    운영 3654(SP 2612-2701 매도 1계약 −600): 10:19:13.379 91,800(근월) · .380 91,200(원월).
    체결 시각순으로 두 행씩 묶어 원월 − 근월을 체결 스프레드로 본다. 짝이 맞지 않으면 아직 반영 중이므로
    (체결 수량 하한, None, True)를 돌려주고 호출자는 확정하지 않는다.
    """
    fills = [row for row in rows if (_int(row.get("frs_cns_qty")) or 0) > 0]
    fills.sort(key=lambda row: _int(row.get("cns_pcs_hur")) or 0)
    total = sum(_int(row.get("frs_cns_qty")) for row in fills)
    pairs = list(zip(fills[::2], fills[1::2]))
    if len(fills) % 2 or any(_int(near.get("frs_cns_qty")) != _int(far.get("frs_cns_qty")) for near, far in pairs):
        return total // 2, None, True
    filled = sum(_int(near.get("frs_cns_qty")) for near, _ in pairs)
    amount = sum(_int(near.get("frs_cns_qty")) * (float(far.get("fno_cns_pr") or 0) - float(near.get("fno_cns_pr") or 0))
                 for near, far in pairs)
    return filled, (amount / filled if filled else None), False


def _fill_state(rows: list[dict], order_no: int, *, spread: bool = False) -> dict | None:
    """주문과 정정·취소로 이어진 후속 주문의 체결 행을 합산한다. 주문 행이 없으면 None(아직 반영 전).

    정정된 원주문은 잔량 0으로 남고 후속 주문이 잔량·체결을 이어받는다(운영 2304→2342→2368).
    스프레드 주문은 체결 1건이 다리별 두 행이므로 _spread_fills로 묶는다.
    """
    family, grown = {order_no}, True
    while grown:
        children = {_int(row.get("fno_orr_no")) for row in rows if _int(row.get("fno_org_orr_no")) in family}
        grown = bool(children - family - {None})
        family |= children - {None}
    own = [row for row in rows if _int(row.get("fno_orr_no")) == order_no]
    if not own:
        return None
    members: dict[int, list[dict]] = {}
    for row in rows:
        number_ = _int(row.get("fno_orr_no"))
        if number_ in family:
            members.setdefault(number_, []).append(row)
    family_rows = [row for group in members.values() for row in group]
    if spread:
        filled, fill_price, incomplete = _spread_fills(family_rows)
    else:
        filled = sum(_int(row.get("frs_cns_qty")) or 0 for row in family_rows)
        amount = sum((_int(row.get("frs_cns_qty")) or 0) * float(row.get("fno_cns_pr") or 0) for row in family_rows)
        fill_price, incomplete = (amount / filled if filled else None), False
    open_by_member = {member: min((_int(row.get("ny_cns_qty")) or 0) for row in group) for member, group in members.items()}
    rejection = next((str(row.get("orr_rjt_rsn_cd_nm") or "").strip() or "거절" for row in own
                      if str(row.get("fno_rjt_rsn_cd") or "").strip() not in {"", "0", "0000"}), None)
    # 취소·정정은 잔량이 남은 마지막 주문번호로 보내야 한다.
    active = max((member for member, remaining in open_by_member.items() if remaining > 0), default=None)
    return {"filled": filled, "fill_price": fill_price, "remaining": sum(open_by_member.values()), "incomplete": incomplete,
            "rejection": rejection, "has_child": len(family) > 1, "active_order_no": active}


async def _track(user: str, link: dict, order: dict, *, polls: int) -> dict:
    order_no = int(order["broker_order_no"])
    for attempt in range(polls):
        try:
            rows = await _history(user, link, order["order_date"], order_no)
        except BrokerError:
            # 주문은 이미 접수됐다. 조회 실패로 요청 전체를 실패시키지 않고 확인 필요로 남긴다.
            logger.warning("NH 롤오버 체결 조회 실패: order=%s", order["order_id"])
            break
        state = _fill_state(rows, order_no, spread=order["leg"] == "spread")
        if state is None:
            continue
        # IOC 잔량은 거래소가 즉시 취소한다. 잔량 표시가 늦어도 세 번째 조회부터는 확정으로 본다.
        # 스프레드 다리 행의 짝이 맞지 않으면 반영 중이므로 확정하지 않는다.
        terminal = not state["incomplete"] and (state["remaining"] == 0 or bool(state["rejection"])
                                                or (order["condition"] == "ioc" and (state["has_child"] or attempt >= 2)))
        fields = {"filled_qty": state["filled"], "fill_price": state["fill_price"], "state": "final" if terminal else "pending"}
        if state["rejection"] and not state["filled"]:
            fields.update(state="rejected", message=f"거래소 거절: {state['rejection']}")
        await ledger.update_order(order["order_id"], **fields)
        order = {**order, **fields, "active_order_no": state["active_order_no"]}
        if terminal:
            break
    return order


async def _reconcile(user: str, link: dict, account_id: str, order: dict) -> dict:
    """응답을 못 받은 주문을 체결내역에서 찾는다. 같은 조건의 미연결 원주문이 정확히 하나일 때만 연결한다."""
    try:
        rows = await _history(user, link, order["order_date"])
    except BrokerError:
        return order
    known = await ledger.known_order_numbers(user, account_id)
    condition = "1" if order["condition"] == "ioc" else "0"
    candidates = {_int(row.get("fno_orr_no")) for row in rows
                  if (_int(row.get("fno_org_orr_no")) or 0) == 0
                  and str(row.get("iem_cd", "")).strip().removeprefix("K") == order["contract"].removeprefix("K")
                  and str(row.get("sby_dit_cd", "")).strip() == rules.SIDE_CODE[order["side"]]
                  and _int(row.get("orr_qty")) == int(order["quantity"])
                  and float(row.get("orr_pr") or 0) == float(order["price"])
                  and str(row.get("frs_orr_cnd_dit_cd", "")).strip() == condition}
    candidates = {value for value in candidates if value and str(value) not in known}
    if len(candidates) != 1:
        return order
    number_ = str(candidates.pop())
    await ledger.update_order(order["order_id"], broker_order_no=number_, state="pending",
                              message="응답은 받지 못했으나 NH 체결내역에서 주문을 확인했습니다.")
    return await _track(user, link, {**order, "broker_order_no": number_, "state": "pending"}, polls=1)


async def _place(user: str, link: dict, account_id: str, rollover_id: int, *, leg: str, contract: str, side: str,
                 quantity: int, price: float, condition: str, order_date: str) -> dict:
    order_id = await ledger.add_order(rollover_id, leg=leg, contract=contract, side=side, quantity=quantity,
                                      price=price, condition=condition, order_date=order_date)
    order = {"order_id": order_id, "leg": leg, "contract": contract, "side": side, "quantity": quantity, "price": price,
             "condition": condition, "order_date": order_date, "broker_order_no": None, "cancel_order_no": None,
             "state": "sending", "filled_qty": 0}
    body = {"act_no": link["account_no"], "sby_dit_cd": rules.SIDE_CODE[side], "iem_cd": contract, "orr_qty": quantity,
            "orr_pr": rules.order_price(price), "fno_nmn_pr_tp_cd": "L", "frs_orr_cnd_dit_cd": "1" if condition == "ioc" else "0"}
    try:
        result = await namuh_orders.submit(user, link["credential_id"], link["environment"], namuh_orders.ORDER, body)
    except namuh_orders.OrderOutcomeUnknown as exc:
        await ledger.update_order(order_id, state="unknown", message=str(exc))
        return await _reconcile(user, link, account_id, {**order, "state": "unknown"})
    except BrokerError as exc:
        await ledger.update_order(order_id, state="rejected", message=str(exc))
        return {**order, "state": "rejected", "message": str(exc)}
    await ledger.update_order(order_id, state="pending", broker_order_no=result["order_no"], message=result["message"] or None)
    order.update(state="pending", broker_order_no=result["order_no"])
    return await _track(user, link, order, polls=IOC_POLLS if condition == "ioc" else 1)


async def _checked_position(user: str, link: dict, near: dict, side: str, quantity: int) -> dict:
    position = (await _positions(user, link)).get(near["code"])
    if not position or position["side"] != side:
        raise BrokerError("화면의 포지션과 현재 잔고가 다릅니다. 새로고침한 뒤 다시 확인해 주세요.")
    if position["liquidatable"] is None:
        raise BrokerError("청산가능수량을 확인하지 못해 주문하지 않았습니다.")
    available = min(position["quantity"], position["liquidatable"])
    if quantity > available:
        raise BrokerError(f"롤오버 수량이 청산가능수량({available:,}계약)을 넘습니다. 미체결 주문이 있는지 확인해 주세요.")
    return position


def _session(near_quote: dict) -> None:
    now = now_kst()
    error = rules.session_error(now, trading_day=is_trading_day(now.date()), last_trade_date=near_quote["last_trade_date"])
    if error:
        raise BrokerError(error)


async def execute(user: str, account_id: str, request: dict) -> dict:
    """사용자가 확인한 롤오버 1건. 검증을 모두 통과해야 원장에 기록하고 주문을 보낸다."""
    link = await _link(user, account_id)
    if request["environment"] != link["environment"]:
        raise BrokerError("화면의 투자 환경과 연결 계좌가 다릅니다. 창을 다시 열어 주세요.")
    async with _exclusive(user, account_id):
        futures, spreads = await masters()
        near, far = _pair(futures, request["near_code"], request["far_code"])
        sides = rules.sides(request["side"])
        mode, quantity = request["mode"], int(request["quantity"])
        spread = rules.spread_code(spreads, near, far) if mode == "spread" else None
        if mode == "spread" and not spread:
            raise BrokerError("이 결제월 조합의 스프레드 종목이 없습니다. 개별 주문으로 롤오버해 주세요.")
        await _checked_position(user, link, near, request["side"], quantity)
        near_quote = await _quote(user, link, near["code"])
        far_quote = await _quote(user, link, far["code"])
        _session(near_quote)
        if mode == "spread":
            spread_quote = await _quote(user, link, spread)
            error = rules.price_error(request["spread_price"], spread_quote, reference=rules.implied_spread(near_quote, far_quote),
                                      band_base=near_quote["price"], label="스프레드")
        else:
            error = (rules.price_error(request["close_price"], near_quote, reference=near_quote["price"],
                                       band_base=near_quote["price"], label="근월물")
                     or rules.price_error(request["open_price"], far_quote, reference=far_quote["price"],
                                          band_base=far_quote["price"], label="원월물"))
        if error:
            raise BrokerError(error)
        rollover_id = await ledger.create(user, account_id, environment=link["environment"], mode=mode,
                                          position_side=request["side"], near=near, far=far, quantity=quantity)
        order_date = rules.today_order_date(now_kst())
        try:
            if mode == "spread":
                await _place(user, link, account_id, rollover_id, leg="spread", contract=spread, side=sides["spread"],
                             quantity=quantity, price=request["spread_price"], condition=request["condition"],
                             order_date=order_date)
            else:
                close = await _place(user, link, account_id, rollover_id, leg="close", contract=near["code"],
                                     side=sides["close"], quantity=quantity, price=request["close_price"],
                                     condition="ioc", order_date=order_date)
                # 청산 체결이 확정된 수량만 원월물로 옮긴다. 결과를 모르면 원월물 주문을 보내지 않는다.
                if close["state"] == "final" and int(close["filled_qty"]) > 0:
                    await _place(user, link, account_id, rollover_id, leg="open", contract=far["code"],
                                 side=sides["open"], quantity=int(close["filled_qty"]), price=request["open_price"],
                                 condition="ioc", order_date=order_date)
        finally:
            await ledger.refresh_status(rollover_id)
        logger.info("NH 선물 롤오버 실행: mode=%s rollover=%s", mode, rollover_id)
        return _public_rollover(await ledger.get(user, account_id, rollover_id))


async def continue_rollover(user: str, account_id: str, rollover_id: int, open_price: float | None = None) -> dict:
    """미확정 주문을 다시 확인하고, 개별 주문 방식의 원월물 부족분을 IOC로 다시 주문한다."""
    link = await _link(user, account_id)
    async with _exclusive(user, account_id):
        rollover = await ledger.get(user, account_id, rollover_id)
        if rollover["environment"] != link["environment"]:
            raise BrokerError("롤오버 기록과 현재 연결 계좌의 투자 환경이 다릅니다.")
        for order in rollover["orders"]:
            if order["state"] in {"unknown", "sending"} and not order["broker_order_no"]:
                await _reconcile(user, link, account_id, order)
            elif order["state"] in {"pending", "unknown"} and order["broker_order_no"]:
                await _track(user, link, order, polls=2)
        await ledger.refresh_status(rollover_id)
        rollover = await ledger.get(user, account_id, rollover_id)
        if open_price is not None:
            if rollover["mode"] != "legs" or rollover["status"] != "imbalanced" or rollover["deficit_qty"] <= 0:
                raise BrokerError("원월물 부족분이 있는 개별 주문 롤오버만 다시 주문할 수 있습니다.")
            far_quote = await _quote(user, link, rollover["far_code"])
            _session(far_quote)
            error = rules.price_error(open_price, far_quote, reference=far_quote["price"], band_base=far_quote["price"],
                                      label="원월물")
            if error:
                raise BrokerError(error)
            side = rules.sides(rollover["position_side"])["open"]
            try:
                await _place(user, link, account_id, rollover_id, leg="open", contract=rollover["far_code"], side=side,
                             quantity=int(rollover["deficit_qty"]), price=open_price, condition="ioc",
                             order_date=rules.today_order_date(now_kst()))
            finally:
                await ledger.refresh_status(rollover_id)
        return _public_rollover(await ledger.get(user, account_id, rollover_id))


async def cancel_working(user: str, account_id: str, rollover_id: int) -> dict:
    """대기 중인 스프레드 일반 주문의 잔량을 취소한다."""
    link = await _link(user, account_id)
    async with _exclusive(user, account_id):
        rollover = await ledger.get(user, account_id, rollover_id)
        working = [order for order in rollover["orders"] if order["state"] == "pending" and order["condition"] == "day"
                   and order["broker_order_no"] and not order["cancel_order_no"]]
        if not working:
            raise BrokerError("취소할 대기 주문이 없습니다.")
        for order in working:
            order = await _track(user, link, order, polls=1)
            remaining = int(order["quantity"]) - int(order["filled_qty"])
            if order["state"] != "pending" or remaining <= 0:
                continue
            body = {"act_no": link["account_no"], "iem_cd": order["contract"], "orr_qty": remaining,
                    "org_orr_no": int(order.get("active_order_no") or order["broker_order_no"])}
            try:
                result = await namuh_orders.submit(user, link["credential_id"], link["environment"], namuh_orders.CANCEL, body)
            except namuh_orders.OrderOutcomeUnknown as exc:
                await ledger.update_order(order["order_id"], message=str(exc), cancel_order_no="unknown")
                continue
            await ledger.update_order(order["order_id"], cancel_order_no=result["order_no"])
            await _track(user, link, {**order, "cancel_order_no": result["order_no"]}, polls=2)
        await ledger.refresh_status(rollover_id)
        return _public_rollover(await ledger.get(user, account_id, rollover_id))


async def history(user: str, account_id: str) -> list[dict]:
    await _link(user, account_id)
    return [_public_rollover(row) for row in await ledger.recent(user, account_id)]
