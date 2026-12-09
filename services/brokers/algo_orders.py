"""분할 주문 실행기 (NH 국내주식). 계약: docs/algo-orders.md

15초마다 활성 분할 주문을 한 건씩 돌본다. 한 회차는 다음 순서다.
1. 자식 주문(broker_orders, source='algo:<id>')을 NH 주문체결조회로 정산한다. 체결 수량을 확정하지 못하면
   0으로 가정하지 않고 일시정지한다(과매수 방지).
2. 정규장 안이면 호가·기준값을 받아 한도가를 계산하고 `domain.algo_orders.decide`로 다음 행동을 정한다.
3. 주문·취소는 `stock_orders.place`/`cancel`을 그대로 쓴다(세션·호가·원장 선기록·결과 불명 대사 재사용).
   결과 불명·거부는 일시정지하고 알린다. 자동 재전송은 없다.
연습 모드는 같은 결정을 이벤트로만 남긴다.
"""

import asyncio
import logging
import math
import random
from datetime import date, datetime, timedelta

from domain import algo_orders as rules
from domain import stock_orders as order_rules
from domain.market_calendar import is_trading_day
from domain.timeutil import now_kst
from repositories import algo_orders as repo
from repositories import broker_orders as ledger
from repositories.broker_secrets import BrokerError
from services.brokers import algo_references as refs
from services.brokers import stock_orders
from services.notifications import channels

logger = logging.getLogger(__name__)

TICK_SECONDS = 15
INITIAL_DELAY_SECONDS = 45
LISTING_GRACE_SECONDS = 90      # 접수 직후에는 주문체결조회에 아직 안 보일 수 있다
SENDING_STALE_SECONDS = 120     # 전송 중 상태로 이보다 오래 남으면 결과 불명으로 보고 대사한다
CANCEL_PENDING_SECONDS = 60     # 취소 요청 뒤 이 시간 안에는 같은 주문을 다시 취소하지 않는다
DRY_RUN_REPEAT_SECONDS = 300
MAX_ERRORS = 3
SUMMARY_AFTER = rules.ACTIVE_END
SIDE_LABEL = order_rules.SIDE_LABEL
_locks: dict[int, asyncio.Lock] = {}
_errors: dict[int, int] = {}
_cancelling: dict[str, datetime] = {}
_settled_at: dict[int, datetime] = {}
QUIET_SETTLE_SECONDS = 300      # 주문 시간 밖에는 미정산 주문 확인을 5분에 한 번만 한다


class AlgoStateError(BrokerError):
    status_code = 409


class _SettleRetry(BrokerError):
    """NH 주문 내역을 이번 회차에 받지 못했다. 걸린 주문이 없다고 가정하지 않고 이번 회차를 건너뛴다."""


def _lock(algo_id: int) -> asyncio.Lock:
    return _locks.setdefault(algo_id, asyncio.Lock())


def _ymd(day: date) -> str:
    return day.strftime("%Y%m%d")


def _date(value: str) -> date:
    return datetime.strptime(value, "%Y%m%d").date()


def _when(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=now_kst().tzinfo)


def _trading(day: date) -> bool:
    known = is_trading_day(day)
    return day.weekday() < 5 if known is None else bool(known)


def _won(value: float | None) -> str:
    return f"{value:,.0f}원" if value is not None else "-"


def _owned(algo: dict, api_key: dict | None) -> None:
    if api_key and algo["source"] != f"api:{api_key['key_id']}":
        raise repo.AlgoNotFound("분할 주문을 찾을 수 없습니다.")


def _not_switch_leg(algo: dict) -> None:
    if algo.get("switch_id") is not None:
        raise AlgoStateError("교체 매매의 다리는 교체 매매에서 제어합니다.")


# ── 공개 형태 ────────────────────────────────────────────────────────────

def public(algo: dict) -> dict:
    decision = algo.get("last_decision") or {}
    progress = rules.progress(algo)
    vwap = decision.get("vwap")
    avg = progress.get("avg_fill_price")
    return {
        "algo_id": algo["algo_id"], "account_id": algo["account_id"], "environment": algo["environment"],
        "source": "api" if str(algo["source"]).startswith("api:") else algo["source"],
        "client_order_id": algo.get("client_order_id"),
        "stock_code": algo["stock_code"], "stock_name": algo.get("stock_name"), "side": algo["side"],
        "target_quantity": algo["target_quantity"], "filled_quantity": algo["filled_quantity"],
        "avg_fill_price": avg, "progress_pct": progress.get("progress_pct"),
        "vwap_diff_pct": round((avg - vwap) / vwap * 100, 2) if avg and vwap else None,
        "start_date": algo["start_date"], "end_date": algo["end_date"],
        "limit_kind": algo["limit_kind"], "limit_param": algo["limit_param"],
        "limit_price": decision.get("limit"), "reference_value": decision.get("reference"),
        "speed": algo["speed"], "max_participation_pct": algo["max_participation_pct"], "vwap_guard": algo["vwap_guard"],
        "max_amount": algo.get("max_amount"), "dry_run": algo["dry_run"], "state": algo["state"],
        "pause_reason": algo.get("pause_reason"), "working": decision.get("working"),
        "last_decision": {key: decision.get(key) for key in ("action", "code", "reason", "at")} if decision else None,
        "created_at": algo["created_at"], "updated_at": algo["updated_at"],
    }


# ── 기준값·한도 ──────────────────────────────────────────────────────────

async def _limit(user: str, algo: dict, market: dict) -> tuple[dict | None, int | None]:
    kind = algo["limit_kind"]
    if kind == "fixed":
        return None, rules.limit_price(kind, algo["side"], algo["limit_param"], None, etf=bool(market.get("etf")))
    metas = await refs.applicable(user, algo["account_id"], algo["stock_code"])
    meta = metas.get(kind)
    if meta is None:
        return {"value": None, "error": "기준 데이터에서 이 종목을 찾지 못했습니다."}, None
    reference = await refs.reference(user, algo["account_id"], algo["stock_code"], kind, meta)
    return reference, rules.limit_price(kind, algo["side"], algo["limit_param"], reference, etf=bool(market.get("etf")))


async def options(user: str, account_id: str, code: str, side: str) -> dict:
    """주문 창의 분할 주문 선택지: 쓸 수 있는 가격 한도, 기준값, 과거 분포, 기본값."""
    if side not in order_rules.SIDES:
        raise BrokerError("매매 방향은 buy 또는 sell이어야 합니다.")
    snapshot = await stock_orders.book(user, account_id, code)
    code, price, etf = snapshot["code"], snapshot.get("price"), bool(snapshot.get("etf"))
    metas = await refs.applicable(user, account_id, code)
    kinds = []
    for kind in rules.LIMIT_KINDS:
        if kind not in metas:
            continue
        meta = metas[kind]
        reference = None if kind == "fixed" else await refs.reference(user, account_id, code, kind, meta)
        band = None
        if kind in ("pref_spread", "holding_nav"):
            current = refs.live_metric(kind, meta, price, (reference or {}).get("value"))
            band = await refs.band(kind, meta, side, current)
        param = refs.default_param(kind, side, price=price, band=band)
        limit = rules.limit_price(kind, side, param, reference, etf=etf) if param is not None else None
        error = (reference or {}).get("error")
        if limit is None and not error and kind != "fixed":
            error = "기준값이나 과거 분포가 없어 기본 한도를 정하지 못했습니다."
        kinds.append({
            "kind": kind, "label": rules.LIMIT_LABEL.get(kind, kind), "param_label": _param_label(kind, side, meta),
            "default_param": param, "limit_price": limit, "band": band,
            "reference": None if reference is None else {key: reference.get(key)
                                                         for key in ("value", "label", "live", "pair_role", "inputs")},
            "available": kind == "fixed" or (reference or {}).get("value") is not None, "error": error,
            "alternatives": meta.get("alternatives") if isinstance(meta, dict) else None,
        })
    try:
        capacity = await stock_orders.capacity(user, account_id, code, side, price)
    except BrokerError as exc:
        capacity = {"error": str(exc)}
    now = now_kst()
    start = rules.start_date(now, is_trading_day)
    days = [_ymd(rules.end_date(start, n, is_trading_day)) for n in range(1, max(rules.DAY_CHOICES) + 1)]
    return {"code": code, "name": snapshot.get("name"), "side": side, "price": price, "etf": etf, "kinds": kinds,
            "defaults": {"days": 5, "speed": "patient", "max_participation_pct": rules.DEFAULT_PARTICIPATION,
                         "vwap_guard": True, "dry_run": True},
            "capacity": capacity, "start_date": _ymd(start), "trading_days": days,
            "day_choices": {str(n): days[n - 1] for n in rules.DAY_CHOICES}}


def _param_label(kind: str, side: str, meta: dict) -> str:
    buy = side == "buy"
    if kind == "fixed":
        return "가격(원) 이하에서 매수" if buy else "가격(원) 이상에서 매도"
    if kind == "pref_spread":
        trading_preferred = meta.get("pair_role") == "common"
        wide = buy == trading_preferred  # 우선주 매수·본주 매도는 괴리율이 넓을 때
        return f"괴리율(%) {'이상' if wide else '이하'}일 때 {'매수' if buy else '매도'}"
    if kind == "holding_nav":
        return f"지분가치 대비 가격(%) {'이하' if buy else '이상'}에서 {'매수' if buy else '매도'}"
    if kind == "spac_liquidation":
        return f"해산가치 대비 가격(%) {'이하' if buy else '이상'}에서 {'매수' if buy else '매도'}"
    return f"NAV 대비 괴리율(%) {'이하' if buy else '이상'}에서 {'매수' if buy else '매도'}"


# ── 생성·제어 ────────────────────────────────────────────────────────────

async def create(user: str, account_id: str, request: dict, *, source: str = "hub", api_key: dict | None = None) -> dict:
    """분할 주문 1건을 만든다. 첫 주문은 실행기의 다음 회차에 나간다."""
    side, kind, speed = request["side"], request["limit_kind"], request.get("speed") or "patient"
    quantity, days = int(request["quantity"]), int(request.get("days") or 5)
    if side not in order_rules.SIDES or kind not in rules.LIMIT_KINDS or speed not in rules.SPEEDS:
        raise BrokerError("분할 주문 조건이 올바르지 않습니다.")
    if days not in rules.DAY_CHOICES:
        raise BrokerError(f"기간은 {', '.join(map(str, rules.DAY_CHOICES))}거래일 중 하나여야 합니다.")
    if quantity < 1:
        raise BrokerError("목표 수량은 1주 이상이어야 합니다.")
    client_order_id = request.get("client_order_id")
    if client_order_id and (existing := await repo.by_client_id(user, source, client_order_id)):
        return {**public(existing), "replayed": True}
    target = await stock_orders.link(user, account_id)
    if request.get("environment") and request["environment"] != target["environment"]:
        raise BrokerError("요청한 투자 환경(실계좌·모의)과 연결 계좌가 다릅니다.")
    snapshot = await stock_orders.book(user, account_id, request["code"])
    code = snapshot["code"]
    param = float(request["limit_param"])
    if not math.isfinite(param):
        raise BrokerError("가격 한도 값이 올바르지 않습니다.")
    reference = None
    if kind != "fixed":
        meta = (await refs.applicable(user, account_id, code)).get(kind)
        if meta is None:
            raise BrokerError("이 종목에는 이 가격 한도를 쓸 수 없습니다.")
        reference = await refs.reference(user, account_id, code, kind, meta)
    limit = rules.limit_price(kind, side, param, reference, etf=bool(snapshot.get("etf")))
    if limit is None:
        raise BrokerError("가격 한도를 계산할 수 없습니다. " + ((reference or {}).get("error") or "한도 값을 확인해 주세요."))
    if side == "sell":
        sellable = (await stock_orders.capacity(user, account_id, code, "sell", None))["quantity"]
        if quantity > sellable:
            raise BrokerError(f"매도 가능 수량({sellable:,}주)보다 많습니다.")
    max_amount = request.get("max_amount")
    max_amount = float(max_amount) if max_amount else None
    if api_key:
        estimate = quantity * (limit if side == "buy" else (snapshot.get("price") or limit))
        if estimate > api_key["max_order_amount"]:
            raise stock_orders.OrderLimitExceeded(
                f"분할 주문 전체 금액이 이 키의 주문당 한도({api_key['max_order_amount']:,}원)를 넘습니다.")
        max_amount = min(max_amount or api_key["max_order_amount"], api_key["max_order_amount"])
    participation = float(request.get("max_participation_pct", rules.DEFAULT_PARTICIPATION))
    if not 0 <= participation <= 100:
        raise BrokerError("거래량 참여 상한은 0~100% 사이여야 합니다.")
    now = now_kst()
    start = rules.start_date(now, is_trading_day)
    end = rules.end_date(start, days, is_trading_day)
    algo_id = await repo.create(
        user, account_id, environment=target["environment"], source=source, client_order_id=client_order_id, code=code,
        name=snapshot.get("name"), side=side, quantity=quantity, start_date=_ymd(start), end_date=_ymd(end),
        limit_kind=kind, limit_param=param, speed=speed, max_participation_pct=participation,
        vwap_guard=bool(request.get("vwap_guard", True)), max_amount=max_amount, dry_run=bool(request.get("dry_run", True)))
    await repo.update(algo_id, last_decision={"action": "wait", "code": "created", "reason": "다음 회차에 시작합니다.",
                                              "at": now.isoformat(), "limit": limit,
                                              "reference": (reference or {}).get("value")})
    logger.info("분할 주문 생성: algo=%s source=%s kind=%s days=%s dry_run=%s", algo_id, source.split(":")[0], kind, days,
                bool(request.get("dry_run", True)))
    return public(await repo.get(user, algo_id))


async def list_algos(user: str, account_id: str, *, code: str | None = None, api_key: dict | None = None) -> dict:
    source = f"api:{api_key['key_id']}" if api_key else None
    rows = await repo.list_for(user, account_id, code=code, source=source)
    return {"account_id": account_id, "algos": [public(row) for row in rows]}


async def detail(user: str, algo_id: int, *, api_key: dict | None = None) -> dict:
    algo = await repo.get(user, algo_id)
    _owned(algo, api_key)
    return {**public(algo), "events": await repo.events(algo_id)}


async def pause(user: str, algo_id: int, *, api_key: dict | None = None) -> dict:
    async with _lock(algo_id):
        algo = await repo.get(user, algo_id)
        _owned(algo, api_key)
        _not_switch_leg(algo)
        if not await repo.set_state(algo_id, "paused", from_states=("active",), pause_reason="직접 일시정지했습니다.",
                                    event=("paused", "직접 일시정지했습니다.")):
            raise AlgoStateError("진행 중인 분할 주문만 일시정지할 수 있습니다.")
        await _cancel_working(user, algo, "일시정지")
    return await detail(user, algo_id, api_key=api_key)


async def resume(user: str, algo_id: int, *, api_key: dict | None = None) -> dict:
    async with _lock(algo_id):
        algo = await repo.get(user, algo_id)
        _owned(algo, api_key)
        _not_switch_leg(algo)
        if algo["state"] != "paused":
            raise AlgoStateError("일시정지한 분할 주문만 재개할 수 있습니다.")
        _, problem = await _settle(user, algo, now_kst())
        if problem:
            raise AlgoStateError(problem)
        _errors.pop(algo_id, None)
        await repo.set_state(algo_id, "active", from_states=("paused",), event=("resumed", "다시 시작했습니다."))
    return await detail(user, algo_id, api_key=api_key)


async def stop(user: str, algo_id: int, *, api_key: dict | None = None) -> dict:
    async with _lock(algo_id):
        algo = await repo.get(user, algo_id)
        _owned(algo, api_key)
        _not_switch_leg(algo)
        if not await repo.set_state(algo_id, "stopped", from_states=("active", "paused"),
                                    event=("stopped", "중단했습니다. 남은 수량은 주문하지 않습니다.")):
            raise AlgoStateError("이미 끝난 분할 주문입니다.")
        await _cancel_working(user, algo, "중단")
    return await detail(user, algo_id, api_key=api_key)


async def go_live(user: str, algo_id: int, *, api_key: dict | None = None) -> dict:
    async with _lock(algo_id):
        algo = await repo.get(user, algo_id)
        _owned(algo, api_key)
        _not_switch_leg(algo)
        if algo["state"] not in repo.ACTIVE_STATES:
            raise AlgoStateError("이미 끝난 분할 주문입니다.")
        if not algo["dry_run"]:
            raise AlgoStateError("이미 실주문으로 진행 중입니다.")
        await repo.update(algo_id, dry_run=False, last_action_at=None)
        await repo.add_event(algo_id, "live", "연습 모드를 끄고 실주문으로 전환했습니다.")
    logger.info("분할 주문 실주문 전환: algo=%s", algo_id)
    return await detail(user, algo_id, api_key=api_key)


async def _cancel_working(user: str, algo: dict, why: str) -> None:
    """일시정지·중단 때 걸린 자식 주문을 취소한다. 실패해도 상태 전환은 유지하고 기록만 남긴다."""
    try:
        working, _ = await _settle(user, algo, now_kst())
    except _SettleRetry as exc:
        await repo.add_event(algo["algo_id"], "error", f"{why} 중 걸린 주문을 확인하지 못했습니다: {exc}")
        return
    if not working or not working.get("order_no"):
        return
    try:
        await stock_orders.cancel(user, algo["account_id"], working["order_no"])
        _cancelling[working["order_no"]] = now_kst()
        await repo.add_event(algo["algo_id"], "cancelled", f"{why}: {_won(working['price'])} 주문을 취소했습니다.",
                             price=working["price"], quantity=working["remaining"])
    except BrokerError as exc:
        await repo.add_event(algo["algo_id"], "error", f"{why} 중 걸린 주문 취소 실패: {exc}")


# ── 정산 ────────────────────────────────────────────────────────────────

async def _settle(user: str, algo: dict, now: datetime) -> tuple[dict | None, str | None]:
    """미정산 자식 주문의 체결을 NH 주문체결조회로 확정한다. (걸린 주문, 문제) 를 돌려준다."""
    algo_id, account_id = algo["algo_id"], algo["account_id"]
    kids = await repo.children(user, algo_id, unsettled_only=True)
    if not kids:
        return None, None
    today = _ymd(now.date())
    rows_by_date: dict[str, list[dict]] = {}
    working: list[dict] = []
    for kid in kids:
        created = _when(kid["created_at"]) or now
        age = (now - created).total_seconds()
        if kid["state"] == "rejected":
            await repo.record_fill(algo_id, kid["order_id"], filled=0, amount=0.0, settled=True)
            continue
        if not kid["broker_order_no"]:
            if kid["state"] == "sending" and age < SENDING_STALE_SECONDS:
                working.append({"order_no": None, "price": kid["price"], "quantity": kid["quantity"],
                                "remaining": kid["quantity"], "filled": 0, "placed_at": created})
                continue
            try:
                kid = {**kid, **await stock_orders.reconcile(user, account_id, kid["order_id"])}
            except BrokerError as exc:
                logger.info("분할 주문 자식 대사 실패: algo=%s order=%s %s", algo_id, kid["order_id"], exc)
            if not kid["broker_order_no"]:
                return None, "결과를 확인하지 못한 주문이 있습니다. NH 앱에서 확인한 뒤 재개하거나 중단해 주세요."
        if kid["order_date"] not in rows_by_date:
            try:
                rows_by_date[kid["order_date"]] = await stock_orders.executions(user, account_id, kid["order_date"], force=True)
            except BrokerError as exc:
                logger.info("분할 주문 체결 조회 실패: algo=%s %s", algo_id, exc)
                raise _SettleRetry("NH 주문 내역을 받지 못했습니다. 잠시 뒤 다시 확인합니다.") from exc
        # 우리 주문번호(원주문·SOR 자주문)로 찾는다. 정정·취소 행은 자기 번호가 따로 있어 여기 걸리지 않는다.
        # SOR 자주문 행이 원주문번호를 달고 와도 우리 번호이므로 체결을 센다(과소 집계 방지).
        numbers = set(ledger.numbers(kid))
        matched = [row for row in rows_by_date[kid["order_date"]] if row["order_no"] in numbers]
        if not matched:
            if kid["order_date"] == today and age < LISTING_GRACE_SECONDS:
                working.append({"order_no": kid["broker_order_no"], "price": kid["price"], "quantity": kid["quantity"],
                                "remaining": kid["quantity"], "filled": 0, "placed_at": created})
                continue
            return None, "NH 주문 내역에서 분할 주문의 주문을 찾지 못했습니다. NH 앱에서 확인한 뒤 재개하거나 중단해 주세요."
        # SOR 부모·자식 번호가 함께 보이면 체결이 큰 쪽(과소 집계 방지)을 쓴다.
        best = max(matched, key=lambda row: (row["filled"], -row["remaining"]))
        filled = int(best["filled"])
        amount = filled * float(best["avg_price"] or kid["price"] or 0)
        remaining = int(best["remaining"]) if kid["order_date"] == today else 0
        before, after = await repo.record_fill(algo_id, kid["order_id"], filled=filled, amount=amount,
                                               settled=remaining <= 0)
        if after > before:
            await repo.add_event(algo_id, "filled", f"{after - before:,}주 체결 ({_won(best['avg_price'] or kid['price'])})",
                                 price=best["avg_price"] or kid["price"], quantity=after - before)
        if remaining > 0:
            working.append({"order_no": best["order_no"], "price": kid["price"], "quantity": kid["quantity"],
                            "remaining": remaining, "filled": filled, "placed_at": created})
    if len(working) > 1:
        return None, "걸린 주문이 둘 이상입니다. NH 앱에서 확인한 뒤 재개하거나 중단해 주세요."
    return (working[0] if working else None), None


# ── 한 회차 ─────────────────────────────────────────────────────────────

def _algo_input(algo: dict) -> dict:
    return {"side": algo["side"], "target_quantity": algo["target_quantity"], "filled_quantity": algo["filled_quantity"],
            "filled_amount": algo["filled_amount"], "day_start_filled": algo["day_start_filled"], "speed": algo["speed"],
            "max_participation_pct": algo["max_participation_pct"], "vwap_guard": algo["vwap_guard"],
            "max_amount": algo.get("max_amount"), "last_action_at": _when(algo.get("last_action_at")),
            "end_date": _date(algo["end_date"])}


async def step(user: str, algo_id: int, *, now: datetime | None = None) -> dict | None:
    """분할 주문 1건의 한 회차. 정한 행동(decision)을 돌려준다."""
    async with _lock(algo_id):
        now = now or now_kst()
        algo = await repo.get(user, algo_id)
        quiet = not (_trading(now.date()) and rules.ACTIVE_START <= now.time() < rules.ACTIVE_END)
        last = _settled_at.get(algo_id)
        if quiet and last and (now - last).total_seconds() < QUIET_SETTLE_SECONDS \
                and await repo.children(user, algo_id, unsettled_only=True):
            return None
        _settled_at[algo_id] = now
        try:
            working, problem = await _settle(user, algo, now)
        except _SettleRetry as exc:
            decision = {"action": "wait", "code": "no_orders", "reason": str(exc), "price": None, "quantity": None}
            if algo["state"] == "active":
                await _note(algo_id, now, decision, None, None, None, None)
            return decision
        algo = await repo.get(user, algo_id)
        if problem:
            if algo["state"] == "active":
                await _pause(user, algo, problem)
            return None
        if algo["state"] != "active":
            return None
        today = now.date()
        trading = _trading(today)
        if trading and algo["day_date"] != _ymd(today):
            await repo.update(algo_id, day_date=_ymd(today), day_start_filled=algo["filled_quantity"])
            algo = await repo.get(user, algo_id)
        in_hours = trading and rules.ACTIVE_START <= now.time() < rules.ACTIVE_END
        market, reference, limit = {}, None, None
        if in_hours:
            try:
                market = await stock_orders.book(user, algo["account_id"], algo["stock_code"], force=True)
            except BrokerError as exc:
                logger.info("분할 주문 시세 실패: algo=%s %s", algo_id, exc)
                decision = {"action": "wait", "code": "no_book", "reason": "시세를 받지 못해 쉽니다.", "price": None,
                            "quantity": None}
                await _note(algo_id, now, decision, None, None, working, market)
                return decision
            reference, limit = await _limit(user, algo, market)
        days_left = rules.trading_days_left(today, _date(algo["end_date"]), is_trading_day)
        decision = rules.decide(now, _algo_input(algo), market, limit=limit, working=working,
                                trading_days_left=days_left, jitter=random.random())
        if not in_hours and decision["code"] == "no_book":
            decision = {**decision, "code": "closed", "reason": "오늘은 주문하지 않는 날입니다." if not trading
                        else "주문 시간이 아닙니다."}
        action = decision["action"]
        if action == "complete":
            await _finish(user, algo, "completed", "목표 수량을 모두 채웠습니다.")
        elif action == "expire":
            await _finish(user, algo, "expired", "기간이 끝났습니다. 남은 수량은 주문하지 않습니다.")
        elif action == "cancel":
            await _cancel(user, algo, working, decision, now)
        elif action == "place":
            await _place(user, algo, market, decision, now)
        await _note(algo_id, now, decision, limit, reference, working, market)
        return decision


async def _note(algo_id: int, now: datetime, decision: dict, limit, reference, working, market) -> None:
    shown = None
    if working:
        shown = {"order_no": working.get("order_no"), "price": working.get("price"), "quantity": working.get("quantity"),
                 "remaining": working.get("remaining")}
    await repo.update(algo_id, last_decision={
        "action": decision["action"], "code": decision.get("code"), "reason": decision.get("reason"),
        "at": now.isoformat(), "limit": limit, "reference": (reference or {}).get("value"),
        "vwap": (market or {}).get("vwap"), "working": shown})


async def _place(user: str, algo: dict, market: dict, decision: dict, now: datetime) -> None:
    algo_id, side = algo["algo_id"], algo["side"]
    price, quantity = int(decision["price"]), int(decision["quantity"])
    label = SIDE_LABEL[side]
    if algo["dry_run"]:
        last = await repo.last_event(algo_id, "dry_run")
        stale = not last or (now - (_when(last["at"]) or now)).total_seconds() >= DRY_RUN_REPEAT_SECONDS
        if stale or last["price"] != price or last["quantity"] != quantity:
            await repo.add_event(algo_id, "dry_run", f"연습: {price:,}원 {quantity:,}주 {label} 주문을 낼 차례입니다.",
                                 price=price, quantity=quantity)
        await repo.update(algo_id, last_action_at=now.isoformat())
        return
    try:
        capacity = await stock_orders.capacity(user, algo["account_id"], algo["stock_code"], side, price)
    except BrokerError as exc:
        await _error(user, algo, f"주문 가능 수량 조회 실패: {exc}")
        return
    if capacity["quantity"] < 1:
        await _pause(user, algo, "주문 가능 현금이 부족합니다." if side == "buy" else "매도 가능 수량이 없습니다.")
        return
    quantity = min(quantity, int(capacity["quantity"]))
    try:
        order = await stock_orders.place(
            user, algo["account_id"],
            {"code": algo["stock_code"], "side": side, "order_type": "limit", "quantity": quantity, "price": float(price),
             "environment": algo["environment"]},
            source=repo.source_of(algo_id))
    except stock_orders.OrderSessionClosed:
        return
    except BrokerError as exc:
        await repo.add_event(algo_id, "error", f"주문 거부: {exc}", price=price, quantity=quantity)
        await _pause(user, algo, f"주문이 거부되었습니다: {exc}")
        return
    _errors.pop(algo_id, None)
    await repo.update(algo_id, last_action_at=now.isoformat())
    if order.get("state") == "unknown":
        await repo.add_event(algo_id, "error", "주문 결과를 확인하지 못했습니다.", price=price, quantity=quantity)
        await _pause(user, algo, "주문 결과를 확인하지 못했습니다. NH 앱에서 확인한 뒤 재개하거나 중단해 주세요.")
        return
    await repo.add_event(algo_id, "placed", f"{price:,}원 {quantity:,}주 {label} 주문", price=price, quantity=quantity)


async def _cancel(user: str, algo: dict, working: dict | None, decision: dict, now: datetime) -> None:
    if not working or not working.get("order_no"):
        return
    order_no = working["order_no"]
    requested = _cancelling.get(order_no)
    if requested and (now - requested).total_seconds() < CANCEL_PENDING_SECONDS:
        return
    try:
        await stock_orders.cancel(user, algo["account_id"], order_no)
    except BrokerError as exc:
        if "미체결 수량이 없습니다" in str(exc):
            return
        await _error(user, algo, f"취소 실패: {exc}")
        return
    _cancelling[order_no] = now
    _errors.pop(algo["algo_id"], None)
    await repo.update(algo["algo_id"], last_action_at=now.isoformat())
    await repo.add_event(algo["algo_id"], "cancelled", f"{_won(working['price'])} 주문 취소 — {decision.get('reason') or ''}".strip(),
                         price=working["price"], quantity=working["remaining"])


async def _error(user: str, algo: dict, message: str) -> None:
    count = _errors.get(algo["algo_id"], 0) + 1
    _errors[algo["algo_id"]] = count
    await repo.add_event(algo["algo_id"], "error", message)
    if count >= MAX_ERRORS:
        await _pause(user, algo, f"오류가 이어져 멈췄습니다: {message}")


def _headline(algo: dict) -> str:
    name = algo.get("stock_name") or algo["stock_code"]
    mode = " (연습)" if algo["dry_run"] else ""
    return f"분할 {SIDE_LABEL[algo['side']]}{mode} — {name}"


def _progress_line(algo: dict) -> str:
    progress = rules.progress(algo)
    avg = progress.get("avg_fill_price")
    line = f"진행 {algo['filled_quantity']:,}/{algo['target_quantity']:,}주"
    return line + (f", 평균 {_won(avg)}" if avg else "")


async def _notify(user: str, algo: dict, text: str, key: str) -> None:
    if algo.get("switch_id") is not None:
        return
    await channels.dispatch(user, text, dedupe_key=f"algo:{algo['algo_id']}:{key}", stock_code=algo["stock_code"])


async def _pause(user: str, algo: dict, reason: str) -> None:
    if algo.get("switch_id") is not None:
        from services.brokers import algo_switches

        await algo_switches._pause_switch(user, algo["switch_id"], reason)
        return
    if await repo.set_state(algo["algo_id"], "paused", from_states=("active",), pause_reason=reason,
                            event=("paused", reason)):
        logger.warning("분할 주문 일시정지: algo=%s", algo["algo_id"])
        await _notify(user, algo, f"⏸ {_headline(algo)}\n일시정지: {reason}\n{_progress_line(algo)}",
                      f"paused:{now_kst().isoformat(timespec='minutes')}")


async def _finish(user: str, algo: dict, state: str, message: str) -> None:
    if await repo.set_state(algo["algo_id"], state, from_states=("active",), event=(state, message)):
        algo = await repo.get(user, algo["algo_id"])
        logger.info("분할 주문 종료: algo=%s state=%s", algo["algo_id"], state)
        icon = "✅" if state == "completed" else "⏹"
        await _notify(user, algo, f"{icon} {_headline(algo)}\n{message}\n{_progress_line(algo)}", state)


async def _daily_summaries(now: datetime) -> None:
    """장 마감 뒤 오늘 돌았던 분할 주문마다 한 번 요약을 보낸다."""
    today = _ymd(now.date())
    for algo in await repo.runnable():
        if algo["state"] != "active" or algo["day_date"] != today or algo["summary_date"] == today:
            continue
        await repo.update(algo["algo_id"], summary_date=today)
        filled_today = algo["filled_quantity"] - algo["day_start_filled"]
        days_left = rules.trading_days_left(now.date() + timedelta(days=1), _date(algo["end_date"]), is_trading_day)
        text = (f"📊 {_headline(algo)}\n오늘 {filled_today:,}주 체결 · {_progress_line(algo)}\n"
                f"남은 기간 {days_left}거래일")
        await _notify(algo["google_sub"], algo, text, f"summary:{today}")


async def tick(now: datetime | None = None) -> int:
    """활성 분할 주문과 교체 매매 전부를 한 회차씩 돌린다. 처리한 건수를 돌려준다."""
    now = now or now_kst()
    algos = await repo.runnable()
    for algo in algos:
        try:
            await step(algo["google_sub"], algo["algo_id"], now=now)
        except BrokerError as exc:
            logger.info("분할 주문 회차 실패: algo=%s %s", algo["algo_id"], exc)
        except Exception:  # noqa: BLE001 — 실행기 루프 경계: 한 건의 예외가 다른 분할 주문과 루프를 멈추지 않게 한다
            logger.exception("분할 주문 회차 예외: algo=%s", algo["algo_id"])
    if _trading(now.date()) and now.time() >= SUMMARY_AFTER:
        await _daily_summaries(now)
    from services.brokers import algo_switches

    switches = await algo_switches.tick(now=now)
    return len(algos) + switches


async def run_loop(stop: asyncio.Event, *, interval_seconds: float = TICK_SECONDS,
                   initial_delay_seconds: float = INITIAL_DELAY_SECONDS) -> None:
    """브라우저 접속과 무관하게 분할 주문을 돌본다. 시작 직후의 잔고·시세 복구와 겹치지 않게 늦게 시작한다."""
    delay = initial_delay_seconds
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
            return
        except TimeoutError:
            pass
        delay = interval_seconds
        try:
            await tick()
        except Exception:  # noqa: BLE001 — 실행기 루프 경계: DB·알림 오류로 루프가 영구히 멈추지 않게 한다
            logger.exception("분할 주문 실행기 회차 예외")
