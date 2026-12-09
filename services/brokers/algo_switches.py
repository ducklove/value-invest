"""교체 매매(분할 주문 2단계) 실행기·옵션 조립·제어. 계약: docs/algo-switch.md

1단계 분할 주문(`services/brokers/algo_orders.py`)의 정산·주문·취소·잠금을 그대로 재사용해
매도·매수 두 다리를 한 회차 안에서 묶어 실행한다.
"""

import logging
import math
import random
from datetime import date, datetime, timedelta

from domain import algo_orders as rules
from domain import algo_switch as switch_rules
from domain.market_calendar import is_trading_day
from domain.timeutil import now_kst
from repositories import algo_orders as algo_repo
from repositories import algo_switches as switch_repo
from repositories.broker_secrets import BrokerError
from services.brokers import algo_orders, stock_orders
from services.brokers import algo_references as refs
from services.notifications import channels

logger = logging.getLogger(__name__)

_PREF_INPUT_KEYS = ("common_price", "preferred_price")
_HOLDING_INPUT_KEYS = ("holding_price", "sub_price", "sub_shares", "others_value", "float_shares")


def _ymd(day: date) -> str:
    return day.strftime("%Y%m%d")


def _date(value: str) -> date:
    return datetime.strptime(value, "%Y%m%d").date()


def _trading(day: date) -> bool:
    known = is_trading_day(day)
    return day.weekday() < 5 if known is None else bool(known)


def _won(value: float | None) -> str:
    return f"{value:,.0f}원" if value is not None else "-"


def _owned(switch: dict, api_key: dict | None) -> None:
    if api_key and switch["source"] != f"api:{api_key['key_id']}":
        raise switch_repo.SwitchNotFound("교체 매매를 찾을 수 없습니다.")


def _metric_label(pair_kind: str) -> str:
    return "괴리율" if pair_kind == "pref_spread" else "지분가치 대비 가격"


def _param_label(pair_kind: str, sell_role: str) -> str:
    if pair_kind == "pref_spread":
        op = "이상" if sell_role == "common" else "이하"
        return f"괴리율(%) {op}일 때 교체"
    op = "이상" if sell_role == "holding" else "이하"
    return f"지분가치 대비 가격(%) {op}일 때 교체"


def _condition_label(pair_kind: str, sell_role: str, param: float) -> str:
    if pair_kind == "pref_spread":
        op = "이상" if sell_role == "common" else "이하"
        return f"괴리율 {param:g}% {op}일 때 교체"
    op = "이상" if sell_role == "holding" else "이하"
    return f"지분가치 대비 가격 {param:g}% {op}일 때 교체"


def _prices_from_inputs(pair_kind: str, raw: dict | None) -> dict | None:
    if not isinstance(raw, dict) or not raw.get("live"):
        return None
    if pair_kind == "pref_spread":
        return {"common": raw.get("common_price"), "preferred": raw.get("preferred_price")}
    if pair_kind == "holding_nav":
        return {
            "holding": raw.get("holding_price"),
            "subsidiary": raw.get("sub_price"),
            "others_value": raw.get("others_value"),
            "sub_shares": raw.get("sub_shares"),
            "float_shares": raw.get("float_shares"),
        }
    return None


def _public_inputs(pair_kind: str, raw: dict | None) -> dict:
    keys = _PREF_INPUT_KEYS if pair_kind == "pref_spread" else _HOLDING_INPUT_KEYS
    source = raw if isinstance(raw, dict) else {}
    return {key: source.get(key) for key in keys}


def _role_price(pair_kind: str, role: str, raw: dict | None) -> float | None:
    if not isinstance(raw, dict):
        return None
    if pair_kind == "pref_spread":
        return raw.get("common_price") if role == "common" else raw.get("preferred_price")
    return raw.get("holding_price") if role == "holding" else raw.get("sub_price")


def _match_pair(pairs: list[dict], pair_kind: str, sell_code: str, buy_code: str) -> tuple[dict, str, str] | None:
    roles = switch_rules.PAIR_ROLES.get(pair_kind)
    if not roles:
        return None
    for pair in pairs or []:
        if not isinstance(pair, dict) or pair.get("pair_kind") != pair_kind:
            continue
        for sell_role, buy_role in ((roles[0], roles[1]), (roles[1], roles[0])):
            sell_info = pair.get(sell_role) or {}
            buy_info = pair.get(buy_role) or {}
            if sell_info.get("code") == sell_code and buy_info.get("code") == buy_code:
                return pair, sell_role, buy_role
    return None


def _leg_references(switch: dict, raw_inputs: dict | None, prices: dict | None,
                    sell_avg: float | None) -> tuple[dict | None, dict | None]:
    if not prices:
        return None, None
    if switch["pair_kind"] == "pref_spread":
        common, preferred = prices.get("common"), prices.get("preferred")
        if switch["sell_role"] == "common":
            buy_val = min(common, sell_avg) if (common is not None and sell_avg is not None) else common
            return {"value": preferred}, {"value": buy_val}
        buy_val = min(preferred, sell_avg) if (preferred is not None and sell_avg is not None) else preferred
        return {"value": common}, {"value": buy_val}
    nav = (raw_inputs or {}).get("nav")
    ref = {"value": nav} if nav is not None else None
    return ref, ref


def _working_amount(working: dict | None) -> float:
    if not working or not working.get("price") or not working.get("remaining"):
        return 0.0
    return float(working["price"]) * int(working["remaining"])


def _short_decision(decision: dict | None, now: datetime) -> dict | None:
    if not decision:
        return None
    return {
        "action": decision["action"],
        "code": decision.get("code"),
        "reason": decision.get("reason"),
        "at": now.isoformat(),
    }


async def _note_switch(switch_id: int, now: datetime, sell_decision: dict | None, buy_decision: dict | None, *,
                       live_metric: float | None, prev: dict | None = None, update_metric: bool = True) -> None:
    prev = prev or {}
    payload = {
        "sell": _short_decision(sell_decision, now) or prev.get("sell"),
        "buy": _short_decision(buy_decision, now) or prev.get("buy"),
        "live_metric": live_metric if update_metric else prev.get("live_metric"),
    }
    await switch_repo.update(switch_id, last_decision=payload)


# ── 공개 형태 ────────────────────────────────────────────────────────────

def public(switch: dict, sell: dict | None = None, buy: dict | None = None) -> dict:
    sell = sell or switch["sell"]
    buy = buy or switch["buy"]
    sell_pub = algo_orders.public(sell)
    buy_pub = algo_orders.public(buy)
    sold_amount = float(sell["filled_amount"])
    bought_amount = float(buy["filled_amount"])
    room = switch_rules.rooms(
        dry_run=switch["dry_run"],
        sell_filled_amount=sold_amount,
        buy_filled_amount=bought_amount,
        buy_working_amount=_working_amount(buy_pub.get("working")),
        buy_price=None,
        sell_final=sell["state"] in algo_repo.FINAL_STATES,
    )
    stored = switch.get("last_decision") or {}
    sell_name = switch.get("sell_name") or switch["sell_code"]
    buy_name = switch.get("buy_name") or switch["buy_code"]
    last_decision = None
    if stored or sell_pub.get("last_decision") or buy_pub.get("last_decision"):
        last_decision = {
            "sell": stored.get("sell") or sell_pub.get("last_decision"),
            "buy": stored.get("buy") or buy_pub.get("last_decision"),
        }
    return {
        "switch_id": switch["switch_id"],
        "account_id": switch["account_id"],
        "environment": switch["environment"],
        "source": "api" if str(switch["source"]).startswith("api:") else switch["source"],
        "client_order_id": switch.get("client_order_id"),
        "pair_kind": switch["pair_kind"],
        "pair_id": switch["pair_id"],
        "sell_role": switch["sell_role"],
        "buy_role": switch["buy_role"],
        "param": switch["param"],
        "label": f"{sell_name} → {buy_name}",
        "condition_label": _condition_label(switch["pair_kind"], switch["sell_role"], switch["param"]),
        "state": switch["state"],
        "pause_reason": switch.get("pause_reason"),
        "dry_run": switch["dry_run"],
        "speed": switch["speed"],
        "start_date": switch["start_date"],
        "end_date": switch["end_date"],
        "sell": sell_pub,
        "buy": buy_pub,
        "sold_amount": sold_amount,
        "bought_amount": bought_amount,
        "unmatched_amount": room["unmatched"],
        "realized_metric": switch_rules.realized_metric(
            switch["pair_kind"],
            switch["sell_role"],
            sell_pub.get("avg_fill_price"),
            buy_pub.get("avg_fill_price"),
        ),
        "live_metric": stored.get("live_metric"),
        "last_decision": last_decision,
        "created_at": switch["created_at"],
        "updated_at": switch["updated_at"],
    }


async def _load_public(user: str, switch: dict) -> dict:
    sell = await algo_repo.get(user, switch["sell_algo_id"])
    buy = await algo_repo.get(user, switch["buy_algo_id"])
    return public(switch, sell, buy)


# ── 옵션 조립 ────────────────────────────────────────────────────────────

async def options(user: str, account_id: str, code: str) -> dict:
    """주문 창의 교체 매매 선택지: 짝별 양방향 후보, 장중 입력값, 과거 분포, 기본 한도."""
    snapshot = await stock_orders.book(user, account_id, code)
    code = snapshot["code"]
    name = snapshot.get("name")
    pairs = await refs.switch_pairs(user, account_id, code)
    candidates = []
    for pair in pairs or []:
        pair_kind = pair.get("pair_kind")
        roles = switch_rules.PAIR_ROLES.get(pair_kind)
        if not roles:
            continue
        raw = await refs.pair_inputs(user, account_id, pair)
        live = bool(isinstance(raw, dict) and raw.get("live"))
        input_error = raw.get("error") if isinstance(raw, dict) else "장중 기준값을 받지 못했습니다."
        prices = _prices_from_inputs(pair_kind, raw)
        metric = raw.get("metric") if live else None
        if metric is None and prices is not None:
            metric = switch_rules.pair_metric(pair_kind, prices)
        weight_pct = raw.get("weight_pct") if (pair_kind == "holding_nav" and live) else None
        directions = [(roles[0], roles[1]), (roles[1], roles[0])]
        # 현재 보고 있는 종목을 파는 방향을 먼저 놓는다.
        directions.sort(key=lambda pair_roles: 0 if (pair.get(pair_roles[0]) or {}).get("code") == code else 1)
        for sell_role, buy_role in directions:
            sell_info = pair.get(sell_role) or {}
            buy_info = pair.get(buy_role) or {}
            sell_code = sell_info.get("code")
            buy_code = buy_info.get("code")
            sell_name = sell_info.get("name") or sell_code
            buy_name = buy_info.get("name") or buy_code
            sell_price = _role_price(pair_kind, sell_role, raw)
            buy_price = _role_price(pair_kind, buy_role, raw)
            if sell_price is None and sell_code == code:
                sell_price = snapshot.get("price")
            if buy_price is None and buy_code == code:
                buy_price = snapshot.get("price")
            band = await refs.pair_band(pair, sell_role, metric)
            default_param = band.get("default_param") if isinstance(band, dict) else None
            sell_lim = buy_lim = None
            if live and default_param is not None and prices is not None:
                sell_lim = switch_rules.leg_limit(pair_kind, "sell", sell_role, default_param, prices=prices)
                buy_lim = switch_rules.leg_limit(pair_kind, "buy", sell_role, default_param, prices=prices)
            available = bool(live and prices is not None)
            error = input_error if not available else None
            candidates.append({
                "pair_kind": pair_kind,
                "pair_id": pair.get("pair_id"),
                "sell_role": sell_role,
                "buy_role": buy_role,
                "sell": {"code": sell_code, "name": sell_name, "price": sell_price},
                "buy": {"code": buy_code, "name": buy_name, "price": buy_price},
                "label": f"{sell_name} 팔고 {buy_name} 사기",
                "param_label": _param_label(pair_kind, sell_role),
                "metric_label": _metric_label(pair_kind),
                "metric": metric,
                "band": band,
                "default_param": default_param,
                "limits": {"sell": sell_lim, "buy": buy_lim},
                "inputs": _public_inputs(pair_kind, raw),
                "weight_pct": weight_pct,
                "available": available,
                "error": error,
            })
    now = now_kst()
    start = rules.start_date(now, is_trading_day)
    days = [_ymd(rules.end_date(start, n, is_trading_day)) for n in range(1, max(rules.DAY_CHOICES) + 1)]
    return {
        "code": code,
        "name": name,
        "candidates": candidates,
        "defaults": {
            "days": 5,
            "speed": "patient",
            "dry_run": True,
            "sell_cost_rate": switch_rules.SELL_COST_RATE,
        },
        "start_date": _ymd(start),
        "day_choices": {str(n): days[n - 1] for n in rules.DAY_CHOICES},
    }


# ── 생성·조회·제어 ───────────────────────────────────────────────────────

async def create(user: str, account_id: str, request: dict, *, source: str = "hub", api_key: dict | None = None) -> dict:
    """교체 매매 1건과 매도·매수 두 다리를 만든다. 첫 주문은 실행기의 다음 회차에 나간다."""
    pair_kind = request["pair_kind"]
    speed = request.get("speed") or "patient"
    quantity = int(request["quantity"])
    days = int(request.get("days") or 5)
    if pair_kind not in switch_rules.PAIR_KINDS or speed not in rules.SPEEDS:
        raise BrokerError("교체 매매 조건이 올바르지 않습니다.")
    if days not in rules.DAY_CHOICES:
        raise BrokerError(f"기간은 {', '.join(map(str, rules.DAY_CHOICES))}거래일 중 하나여야 합니다.")
    if quantity < 1:
        raise BrokerError("매도 수량은 1주 이상이어야 합니다.")
    param = float(request["param"])
    if not switch_rules.valid_param(pair_kind, param):
        raise BrokerError("교체 조건 값이 허용 범위를 벗어났습니다.")
    sell_code, buy_code = request["sell_code"], request["buy_code"]
    if sell_code == buy_code:
        raise BrokerError("매도 종목과 매수 종목은 달라야 합니다.")

    client_order_id = request.get("client_order_id")
    if client_order_id and (existing := await switch_repo.by_client_id(user, source, client_order_id)):
        return {**(await _load_public(user, existing)), "replayed": True}

    target = await stock_orders.link(user, account_id)
    if request.get("environment") and request["environment"] != target["environment"]:
        raise BrokerError("요청한 투자 환경(실계좌·모의)과 연결 계좌가 다릅니다.")

    pairs = await refs.switch_pairs(user, account_id, sell_code)
    matched = _match_pair(pairs, pair_kind, sell_code, buy_code)
    if matched is None:
        raise BrokerError("등록된 교체 매매 짝과 방향이 아닙니다.")
    pair, sell_role, buy_role = matched

    sell_book = await stock_orders.book(user, account_id, sell_code)
    buy_book = await stock_orders.book(user, account_id, buy_code)
    sell_code, buy_code = sell_book["code"], buy_book["code"]
    sell_name = sell_book.get("name") or (pair.get(sell_role) or {}).get("name") or sell_code
    buy_name = buy_book.get("name") or (pair.get(buy_role) or {}).get("name") or buy_code
    sell_price, buy_price = sell_book.get("price"), buy_book.get("price")

    sellable = (await stock_orders.capacity(user, account_id, sell_code, "sell", None))["quantity"]
    if quantity > sellable:
        raise BrokerError(f"매도 가능 수량({sellable:,}주)보다 많습니다.")

    if api_key:
        if not sell_price or sell_price <= 0:
            raise BrokerError("매도 종목 현재가를 확인할 수 없어 주문 한도를 계산하지 못했습니다.")
        estimate = quantity * sell_price
        if estimate > api_key["max_order_amount"]:
            raise stock_orders.OrderLimitExceeded(
                f"교체 매매 매도 금액이 이 키의 주문당 한도({api_key['max_order_amount']:,}원)를 넘습니다."
            )

    if sell_price and buy_price and sell_price > 0 and buy_price > 0:
        buy_quantity = max(1, math.floor(quantity * float(sell_price) * (1 - switch_rules.SELL_COST_RATE) / float(buy_price)))
    else:
        buy_quantity = 1

    raw_inputs = None
    try:
        raw_inputs = await refs.pair_inputs(user, account_id, pair)
    except BrokerError:
        raw_inputs = None
    prices = _prices_from_inputs(pair_kind, raw_inputs)
    live_metric = raw_inputs.get("metric") if (isinstance(raw_inputs, dict) and raw_inputs.get("live")) else None
    if live_metric is None and prices is not None:
        live_metric = switch_rules.pair_metric(pair_kind, prices)
    sell_limit = buy_limit = None
    if prices is not None:
        sell_limit = switch_rules.leg_limit(pair_kind, "sell", sell_role, param, prices=prices, etf=bool(sell_book.get("etf")))
        buy_limit = switch_rules.leg_limit(pair_kind, "buy", sell_role, param, prices=prices, etf=bool(buy_book.get("etf")))

    now = now_kst()
    start = rules.start_date(now, is_trading_day)
    end = rules.end_date(start, days, is_trading_day)
    dry_run = bool(request.get("dry_run", True))
    switch_id = await switch_repo.create(
        user, account_id,
        environment=target["environment"], source=source, client_order_id=client_order_id,
        pair_kind=pair_kind, pair_id=str(pair.get("pair_id") or ""),
        sell_role=sell_role, buy_role=buy_role,
        sell_code=sell_code, sell_name=sell_name, buy_code=buy_code, buy_name=buy_name,
        param=param, sell_quantity=quantity, buy_quantity=buy_quantity,
        speed=speed, dry_run=dry_run, start_date=_ymd(start), end_date=_ymd(end),
    )
    switch = await switch_repo.get(user, switch_id)
    sell_ref, buy_ref = _leg_references(switch, raw_inputs, prices, None)
    initial = {"action": "wait", "code": "created", "reason": "다음 회차에 시작합니다."}
    await algo_orders._note(switch["sell_algo_id"], now, initial, sell_limit, sell_ref, None, sell_book)
    await algo_orders._note(switch["buy_algo_id"], now, initial, buy_limit, buy_ref, None, buy_book)
    await _note_switch(switch_id, now, initial, initial, live_metric=live_metric)
    logger.info("교체 매매 생성: switch=%s source=%s kind=%s days=%s dry_run=%s",
                switch_id, source.split(":")[0], pair_kind, days, dry_run)
    return await _load_public(user, await switch_repo.get(user, switch_id))


async def list_switches(user: str, account_id: str, *, code: str | None = None, api_key: dict | None = None) -> dict:
    source = f"api:{api_key['key_id']}" if api_key else None
    rows = await switch_repo.list_for(user, account_id, code=code, source=source)
    return {"account_id": account_id, "switches": [await _load_public(user, row) for row in rows]}


async def detail(user: str, switch_id: int, *, api_key: dict | None = None) -> dict:
    switch = await switch_repo.get(user, switch_id)
    _owned(switch, api_key)
    events = await switch_repo.events(switch["sell_algo_id"], switch["buy_algo_id"])
    return {**(await _load_public(user, switch)), "events": events}


async def pause(user: str, switch_id: int, *, api_key: dict | None = None) -> dict:
    switch = await switch_repo.get(user, switch_id)
    _owned(switch, api_key)
    first_id, second_id = sorted((switch["sell_algo_id"], switch["buy_algo_id"]))
    async with algo_orders._lock(first_id), algo_orders._lock(second_id):
        switch = await switch_repo.get(user, switch_id)
        _owned(switch, api_key)
        reason = "직접 일시정지했습니다."
        if not await switch_repo.set_state(
            switch_id, "paused", from_states=("active",), pause_reason=reason,
            event_algo_id=switch["sell_algo_id"], event=("paused", reason),
        ):
            raise algo_orders.AlgoStateError("진행 중인 교체 매매만 일시정지할 수 있습니다.")
        for leg_id in (switch["sell_algo_id"], switch["buy_algo_id"]):
            await algo_repo.set_state(leg_id, "paused", from_states=("active",), pause_reason=reason)
            leg = await algo_repo.get(user, leg_id)
            await algo_orders._cancel_working(user, leg, "일시정지")
    return await detail(user, switch_id, api_key=api_key)


async def resume(user: str, switch_id: int, *, api_key: dict | None = None) -> dict:
    switch = await switch_repo.get(user, switch_id)
    _owned(switch, api_key)
    first_id, second_id = sorted((switch["sell_algo_id"], switch["buy_algo_id"]))
    async with algo_orders._lock(first_id), algo_orders._lock(second_id):
        switch = await switch_repo.get(user, switch_id)
        _owned(switch, api_key)
        if switch["state"] != "paused":
            raise algo_orders.AlgoStateError("일시정지한 교체 매매만 재개할 수 있습니다.")
        now = now_kst()
        sell = await algo_repo.get(user, switch["sell_algo_id"])
        buy = await algo_repo.get(user, switch["buy_algo_id"])
        _, sell_problem = await algo_orders._settle(user, sell, now)
        _, buy_problem = await algo_orders._settle(user, buy, now)
        problem = sell_problem or buy_problem
        if problem:
            raise algo_orders.AlgoStateError(problem)
        algo_orders._errors.pop(sell["algo_id"], None)
        algo_orders._errors.pop(buy["algo_id"], None)
        await switch_repo.set_state(
            switch_id, "active", from_states=("paused",),
            event_algo_id=sell["algo_id"], event=("resumed", "다시 시작했습니다."),
        )
        for leg_id in (sell["algo_id"], buy["algo_id"]):
            await algo_repo.set_state(leg_id, "active", from_states=("paused",))
    return await detail(user, switch_id, api_key=api_key)


async def stop(user: str, switch_id: int, *, api_key: dict | None = None) -> dict:
    switch = await switch_repo.get(user, switch_id)
    _owned(switch, api_key)
    first_id, second_id = sorted((switch["sell_algo_id"], switch["buy_algo_id"]))
    async with algo_orders._lock(first_id), algo_orders._lock(second_id):
        switch = await switch_repo.get(user, switch_id)
        _owned(switch, api_key)
        msg = "중단했습니다. 남은 수량은 주문하지 않습니다."
        if not await switch_repo.set_state(
            switch_id, "stopped", from_states=("active", "paused"),
            event_algo_id=switch["sell_algo_id"], event=("stopped", msg),
        ):
            raise algo_orders.AlgoStateError("이미 끝난 교체 매매입니다.")
        for leg_id in (switch["sell_algo_id"], switch["buy_algo_id"]):
            await algo_repo.set_state(leg_id, "stopped", from_states=("active", "paused"))
            leg = await algo_repo.get(user, leg_id)
            await algo_orders._cancel_working(user, leg, "중단")
        switch = await switch_repo.get(user, switch_id)
        sell = await algo_repo.get(user, switch["sell_algo_id"])
        buy = await algo_repo.get(user, switch["buy_algo_id"])
        await _notify(user, switch, f"⏹ {_headline(switch)}\n{msg}\n{_summary_lines(switch, sell, buy)}", "stopped")
    return await detail(user, switch_id, api_key=api_key)


async def go_live(user: str, switch_id: int, *, api_key: dict | None = None) -> dict:
    switch = await switch_repo.get(user, switch_id)
    _owned(switch, api_key)
    first_id, second_id = sorted((switch["sell_algo_id"], switch["buy_algo_id"]))
    async with algo_orders._lock(first_id), algo_orders._lock(second_id):
        switch = await switch_repo.get(user, switch_id)
        _owned(switch, api_key)
        if switch["state"] not in switch_repo.ACTIVE_STATES:
            raise algo_orders.AlgoStateError("이미 끝난 교체 매매입니다.")
        if not switch["dry_run"]:
            raise algo_orders.AlgoStateError("이미 실주문으로 진행 중입니다.")
        await switch_repo.update(switch_id, dry_run=False)
        for leg_id in (switch["sell_algo_id"], switch["buy_algo_id"]):
            await algo_repo.update(leg_id, dry_run=False, last_action_at=None)
        await algo_repo.add_event(switch["sell_algo_id"], "live", "연습 모드를 끄고 실주문으로 전환했습니다.")
    logger.info("교체 매매 실주문 전환: switch=%s", switch_id)
    return await detail(user, switch_id, api_key=api_key)


# ── 알림·상태 전환 헬퍼 ──────────────────────────────────────────────────

def _headline(switch: dict) -> str:
    sell_name = switch.get("sell_name") or switch["sell_code"]
    buy_name = switch.get("buy_name") or switch["buy_code"]
    mode = "(연습)" if switch["dry_run"] else ""
    return f"🔁 교체 매매{mode} — {sell_name} → {buy_name}"


def _summary_lines(switch: dict, sell: dict, buy: dict) -> str:
    sell_avg = rules.progress(sell).get("avg_fill_price")
    buy_avg = rules.progress(buy).get("avg_fill_price")
    sell_line = f"매도 {sell['filled_quantity']:,}/{sell['target_quantity']:,}주"
    if sell_avg:
        sell_line += f" (평균 {_won(sell_avg)})"
    buy_line = f"매수 {buy['filled_quantity']:,}주"
    if buy_avg:
        buy_line += f" (평균 {_won(buy_avg)})"
    lines = [f"{sell_line} · {buy_line}"]
    realized = switch_rules.realized_metric(switch["pair_kind"], switch["sell_role"], sell_avg, buy_avg)
    room = switch_rules.rooms(
        dry_run=switch["dry_run"],
        sell_filled_amount=float(sell["filled_amount"]),
        buy_filled_amount=float(buy["filled_amount"]),
        buy_working_amount=_working_amount((buy.get("last_decision") or {}).get("working")),
        buy_price=None,
        sell_final=sell["state"] in algo_repo.FINAL_STATES,
    )
    tail = []
    if realized is not None:
        tail.append(f"실현 괴리율 {realized:.2f}%")
    if room["unmatched"] > 0 or not switch["dry_run"]:
        tail.append(f"미매칭 {_won(room['unmatched'])}")
    if tail:
        lines.append(" · ".join(tail))
    return "\n".join(lines)


async def _notify(user: str, switch: dict, text: str, key: str) -> None:
    await channels.dispatch(user, text, dedupe_key=f"switch:{switch['switch_id']}:{key}", stock_code=switch["sell_code"])


async def _pause_switch(user: str, switch_id: int, reason: str) -> None:
    """교체 매매 전체 일시정지(잠금 보유 상태에서 호출). 다리별 텔레그램 없이 교체 단위로 1회 알린다."""
    switch = await switch_repo.get(user, switch_id)
    if await switch_repo.set_state(
        switch_id, "paused", from_states=("active",), pause_reason=reason,
        event_algo_id=switch["sell_algo_id"], event=("paused", reason),
    ):
        for leg_id in (switch["sell_algo_id"], switch["buy_algo_id"]):
            await algo_repo.set_state(leg_id, "paused", from_states=("active",), pause_reason=reason)
        switch = await switch_repo.get(user, switch_id)
        sell = await algo_repo.get(user, switch["sell_algo_id"])
        buy = await algo_repo.get(user, switch["buy_algo_id"])
        logger.warning("교체 매매 일시정지: switch=%s", switch_id)
        await _notify(
            user, switch,
            f"⏸ {_headline(switch)}\n일시정지: {reason}\n{_summary_lines(switch, sell, buy)}",
            f"paused:{now_kst().isoformat(timespec='minutes')}",
        )


async def _finish_switch(user: str, switch: dict, sell: dict, buy: dict, state: str, unmatched: float) -> None:
    if state == "completed":
        message = "교체 매매를 마쳤습니다."
        if unmatched > 0:
            message += f" 남은 미매칭 금액 {_won(unmatched)}."
        icon = "✅"
    else:
        message = f"기간이 끝났습니다. 남은 미매칭 금액 {_won(unmatched)}."
        icon = "⏹"
    if await switch_repo.set_state(
        switch["switch_id"], state, from_states=("active",),
        event_algo_id=switch["sell_algo_id"], event=(state, message),
    ):
        switch = await switch_repo.get(user, switch["switch_id"])
        logger.info("교체 매매 종료: switch=%s state=%s", switch["switch_id"], state)
        await _notify(user, switch, f"{icon} {_headline(switch)}\n{message}\n{_summary_lines(switch, sell, buy)}", state)


# ── 한 회차 ─────────────────────────────────────────────────────────────

async def _find_pair(user: str, switch: dict) -> dict | None:
    try:
        pairs = await refs.switch_pairs(user, switch["account_id"], switch["sell_code"])
    except BrokerError:
        return None
    matched = _match_pair(pairs, switch["pair_kind"], switch["sell_code"], switch["buy_code"])
    return matched[0] if matched else None


async def step(user: str, switch_id: int, *, now: datetime | None = None) -> dict | None:
    """교체 매매 1건의 한 회차. 두 다리의 잠금을 모두 잡고 정산 → 한도 → 매도 → 매수 순으로 실행한다."""
    switch = await switch_repo.get(user, switch_id)
    first_id, second_id = sorted((switch["sell_algo_id"], switch["buy_algo_id"]))
    async with algo_orders._lock(first_id), algo_orders._lock(second_id):
        now = now or now_kst()
        switch = await switch_repo.get(user, switch_id)
        sell = await algo_repo.get(user, switch["sell_algo_id"])
        buy = await algo_repo.get(user, switch["buy_algo_id"])
        prev_decision = switch.get("last_decision") or {}

        quiet = not (_trading(now.date()) and rules.ACTIVE_START <= now.time() < rules.ACTIVE_END)
        last = algo_orders._settled_at.get(sell["algo_id"])
        if quiet and last and (now - last).total_seconds() < algo_orders.QUIET_SETTLE_SECONDS and (
            await algo_repo.children(user, sell["algo_id"], unsettled_only=True)
            or await algo_repo.children(user, buy["algo_id"], unsettled_only=True)
        ):
            return None
        algo_orders._settled_at[sell["algo_id"]] = now
        algo_orders._settled_at[buy["algo_id"]] = now

        try:
            sell_working, sell_problem = await algo_orders._settle(user, sell, now)
            buy_working, buy_problem = await algo_orders._settle(user, buy, now)
        except algo_orders._SettleRetry as exc:
            wait = {"action": "wait", "code": "no_orders", "reason": str(exc), "price": None, "quantity": None}
            if switch["state"] == "active":
                if sell["state"] == "active":
                    await algo_orders._note(sell["algo_id"], now, wait, None, None, None, None)
                if buy["state"] == "active":
                    await algo_orders._note(buy["algo_id"], now, wait, None, None, None, None)
                await _note_switch(switch_id, now, wait, wait, live_metric=None, prev=prev_decision, update_metric=False)
            return {"sell": wait, "buy": wait}

        sell = await algo_repo.get(user, sell["algo_id"])
        buy = await algo_repo.get(user, buy["algo_id"])
        problem = sell_problem or buy_problem
        if problem:
            if switch["state"] == "active":
                await _pause_switch(user, switch_id, problem)
            return None
        if switch["state"] != "active":
            return None

        today = now.date()
        today_ymd = _ymd(today)
        trading = _trading(today)
        if trading:
            if sell["day_date"] != today_ymd:
                await algo_repo.update(sell["algo_id"], day_date=today_ymd, day_start_filled=sell["filled_quantity"])
                sell = await algo_repo.get(user, sell["algo_id"])
            if buy["day_date"] != today_ymd:
                await algo_repo.update(buy["algo_id"], day_date=today_ymd, day_start_filled=buy["filled_quantity"])
                buy = await algo_repo.get(user, buy["algo_id"])

        in_hours = trading and rules.ACTIVE_START <= now.time() < rules.ACTIVE_END
        sell_market, buy_market = {}, {}
        raw_inputs, prices, live_metric = None, None, None
        sell_limit = buy_limit = None
        sell_ref = buy_ref = None
        if in_hours:
            try:
                sell_market = await stock_orders.book(user, switch["account_id"], switch["sell_code"], force=True)
                buy_market = await stock_orders.book(user, switch["account_id"], switch["buy_code"], force=True)
            except BrokerError as exc:
                logger.info("교체 매매 시세 실패: switch=%s %s", switch_id, exc)
                wait = {"action": "wait", "code": "no_book", "reason": "시세를 받지 못해 쉽니다.", "price": None, "quantity": None}
                if sell["state"] == "active":
                    await algo_orders._note(sell["algo_id"], now, wait, None, None, sell_working, sell_market)
                if buy["state"] == "active":
                    await algo_orders._note(buy["algo_id"], now, wait, None, None, buy_working, buy_market)
                await _note_switch(switch_id, now, wait, wait, live_metric=None, prev=prev_decision)
                return {"sell": wait, "buy": wait}

            pair = await _find_pair(user, switch)
            if pair is not None:
                try:
                    raw_inputs = await refs.pair_inputs(user, switch["account_id"], pair)
                except BrokerError:
                    raw_inputs = None
                prices = _prices_from_inputs(switch["pair_kind"], raw_inputs)
                if prices is not None:
                    live_metric = raw_inputs.get("metric")
                    if live_metric is None:
                        live_metric = switch_rules.pair_metric(switch["pair_kind"], prices)
                    sell_avg = rules.progress(sell)["avg_fill_price"]
                    sell_limit = switch_rules.leg_limit(
                        switch["pair_kind"], "sell", switch["sell_role"], switch["param"],
                        prices=prices, etf=bool(sell_market.get("etf")),
                    )
                    buy_limit = switch_rules.leg_limit(
                        switch["pair_kind"], "buy", switch["sell_role"], switch["param"],
                        prices=prices, sold_avg=sell_avg, etf=bool(buy_market.get("etf")),
                    )
                    sell_ref, buy_ref = _leg_references(switch, raw_inputs, prices, sell_avg)

        buy_price = buy_market.get("price")
        if not buy_price and buy_market.get("asks"):
            buy_price = buy_market["asks"][0][0]
        buy_working_amt = _working_amount(buy_working)
        days_left = rules.trading_days_left(today, _date(switch["end_date"]), is_trading_day)

        room = switch_rules.rooms(
            dry_run=switch["dry_run"],
            sell_filled_amount=float(sell["filled_amount"]),
            buy_filled_amount=float(buy["filled_amount"]),
            buy_working_amount=buy_working_amt,
            buy_price=buy_price,
            sell_final=sell["state"] in algo_repo.FINAL_STATES,
        )

        sell_decision = None
        dry_sell_amount = 0.0
        if sell["state"] == "active":
            sell_decision = rules.decide(
                now, algo_orders._algo_input(sell), sell_market,
                limit=sell_limit, working=sell_working,
                trading_days_left=days_left, jitter=random.random(),
                hold=room["hold"],
            )
            if not in_hours and sell_decision["code"] == "no_book":
                sell_decision = {
                    **sell_decision,
                    "code": "closed",
                    "reason": "오늘은 주문하지 않는 날입니다." if not trading else "주문 시간이 아닙니다.",
                }
            action = sell_decision["action"]
            if action == "complete":
                await algo_repo.set_state(
                    sell["algo_id"], "completed", from_states=("active",),
                    event=("completed", "매도 목표 수량을 모두 채웠습니다."),
                )
                sell = await algo_repo.get(user, sell["algo_id"])
            elif action == "expire":
                await algo_repo.set_state(
                    sell["algo_id"], "expired", from_states=("active",),
                    event=("expired", "주문 기간이 끝났습니다."),
                )
                sell = await algo_repo.get(user, sell["algo_id"])
            elif action == "cancel":
                await algo_orders._cancel(user, sell, sell_working, sell_decision, now)
            elif action == "place":
                if switch["dry_run"]:
                    dry_sell_amount = float(sell_decision["price"]) * int(sell_decision["quantity"])
                await algo_orders._place(user, sell, sell_market, sell_decision, now)
            await algo_orders._note(sell["algo_id"], now, sell_decision, sell_limit, sell_ref, sell_working, sell_market)

        switch = await switch_repo.get(user, switch_id)
        if switch["state"] != "active":
            await _note_switch(switch_id, now, sell_decision, None, live_metric=live_metric,
                               prev=prev_decision, update_metric=in_hours)
            return {"sell": sell_decision, "buy": None}

        room = switch_rules.rooms(
            dry_run=switch["dry_run"],
            sell_filled_amount=float(sell["filled_amount"]),
            buy_filled_amount=float(buy["filled_amount"]),
            buy_working_amount=buy_working_amt,
            buy_price=buy_price,
            sell_final=sell["state"] in algo_repo.FINAL_STATES,
            dry_sell_amount=dry_sell_amount,
        )

        buy_decision = None
        if buy["state"] == "active":
            if room["buy_done"] and buy_working is None:
                buy_decision = {"action": "complete", "code": "done", "reason": "매도 금액에 맞춰 매수를 마쳤습니다.",
                                "price": None, "quantity": None}
                await algo_repo.set_state(
                    buy["algo_id"], "completed", from_states=("active",),
                    event=("completed", "매도 금액에 맞춰 매수를 마쳤습니다."),
                )
                buy = await algo_repo.get(user, buy["algo_id"])
            else:
                buy_decision = rules.decide(
                    now, algo_orders._algo_input(buy), buy_market,
                    limit=buy_limit, working=buy_working,
                    trading_days_left=days_left, jitter=random.random(),
                    follow_room=room["buy_room"],
                )
                if not in_hours and buy_decision["code"] == "no_book":
                    buy_decision = {
                        **buy_decision,
                        "code": "closed",
                        "reason": "오늘은 주문하지 않는 날입니다." if not trading else "주문 시간이 아닙니다.",
                    }
                action = buy_decision["action"]
                if action == "expire":
                    await algo_repo.set_state(
                        buy["algo_id"], "expired", from_states=("active",),
                        event=("expired", "주문 기간이 끝났습니다."),
                    )
                    buy = await algo_repo.get(user, buy["algo_id"])
                elif action == "cancel":
                    await algo_orders._cancel(user, buy, buy_working, buy_decision, now)
                elif action == "place":
                    await algo_orders._place(user, buy, buy_market, buy_decision, now)
            await algo_orders._note(buy["algo_id"], now, buy_decision, buy_limit, buy_ref, buy_working, buy_market)

        await _note_switch(switch_id, now, sell_decision, buy_decision, live_metric=live_metric,
                           prev=prev_decision, update_metric=in_hours)

        switch = await switch_repo.get(user, switch_id)
        sell = await algo_repo.get(user, sell["algo_id"])
        buy = await algo_repo.get(user, buy["algo_id"])
        if switch["state"] == "active" and sell["state"] in algo_repo.FINAL_STATES and buy["state"] in algo_repo.FINAL_STATES:
            final_state = "completed" if (sell["state"] == "completed" and buy["state"] == "completed") else "expired"
            await _finish_switch(user, switch, sell, buy, final_state, room["unmatched"])

        return {"sell": sell_decision, "buy": buy_decision}


async def _daily_summaries(now: datetime) -> None:
    """장 마감 뒤 오늘 돌았던 교체 매매마다 한 번 요약을 보낸다."""
    today = _ymd(now.date())
    for switch in await switch_repo.runnable():
        if switch["state"] != "active" or switch["summary_date"] == today:
            continue
        sell = await algo_repo.get(switch["google_sub"], switch["sell_algo_id"])
        buy = await algo_repo.get(switch["google_sub"], switch["buy_algo_id"])
        if sell["day_date"] != today and buy["day_date"] != today:
            continue
        await switch_repo.update(switch["switch_id"], summary_date=today)
        days_left = rules.trading_days_left(now.date() + timedelta(days=1), _date(switch["end_date"]), is_trading_day)
        text = f"📊 {_headline(switch)}\n{_summary_lines(switch, sell, buy)}\n남은 기간 {days_left}거래일"
        await _notify(switch["google_sub"], switch, text, f"summary:{today}")


async def tick(now: datetime | None = None) -> int:
    """활성 교체 매매 전부를 한 회차씩 돌린다. 처리한 건수를 돌려준다."""
    now = now or now_kst()
    switches = await switch_repo.runnable()
    for switch in switches:
        try:
            await step(switch["google_sub"], switch["switch_id"], now=now)
        except BrokerError as exc:
            logger.info("교체 매매 회차 실패: switch=%s %s", switch["switch_id"], exc)
        except Exception:  # noqa: BLE001 — 실행기 루프 경계: 한 건의 예외가 다른 교체 매매와 루프를 멈추지 않게 한다
            logger.exception("교체 매매 회차 예외: switch=%s", switch["switch_id"])
    if _trading(now.date()) and now.time() >= algo_orders.SUMMARY_AFTER:
        await _daily_summaries(now)
    return len(switches)
