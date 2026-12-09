"""국내주식 분할 주문의 한도, 일정, 주문 판단."""

from collections.abc import Callable
from datetime import date, datetime, time, timedelta
from fractions import Fraction
from math import ceil, floor
from sys import float_info

from domain.stock_orders import SIDES, tick_size

LIMIT_KINDS = ("fixed", "pref_spread", "holding_nav", "spac_liquidation", "etf_nav")
SPEEDS = ("patient", "normal")
DAY_CHOICES = (1, 3, 5, 10)
ACTIVE_START = time(9, 10)
ACTIVE_END = time(15, 19)
SLICES_PER_DAY = 12
PATIENT_REQUOTE_S = 300
NORMAL_REQUOTE_S = 60
MIN_GAP_S = 60
VI_BUFFER = 0.005
DEFAULT_PARTICIPATION = 5.0

LIMIT_LABEL = {
    "fixed": "고정 가격",
    "pref_spread": "우선주 괴리율",
    "holding_nav": "지주사 지분가치",
    "spac_liquidation": "스팩 해산가치",
    "etf_nav": "ETF NAV 괴리율",
}
SPEED_LABEL = {"patient": "느긋", "normal": "보통"}

TradingCalendar = Callable[[date], bool | None]
_ONE_DAY = timedelta(days=1)
_WINDOW = datetime.combine(date.min, ACTIVE_END) - datetime.combine(date.min, ACTIVE_START)
_VI_BUFFER_RATIO = Fraction(str(VI_BUFFER))


def floor_tick(x: float | Fraction, *, etf: bool = False) -> int:
    """호가 단위로 내린다. 1원 미만은 0으로 내려간다."""
    won = floor(x)
    step = tick_size(won, etf=etf)
    return won // step * step


def ceil_tick(x: float | Fraction, *, etf: bool = False) -> int:
    """호가 단위로 올린다. 가격대 경곗값은 양쪽 단위에 모두 맞는다."""
    step = tick_size(floor(x), etf=etf)
    return -(-ceil(x) // step) * step


def _finite_fraction(value: float | None) -> Fraction | None:
    try:
        return Fraction(str(value))
    except (ValueError, ZeroDivisionError):
        return None


def limit_price(kind: str, side: str, param: float, reference: dict | None, *, etf: bool = False) -> int | None:
    """매수는 내리고 매도는 올려 가격 한도를 지킨다."""
    # 10진 파라미터의 산술 오차로 한도가 한 호가 밀리지 않게 한다.
    rate = _finite_fraction(param)
    if rate is None or kind not in LIMIT_KINDS or side not in SIDES:
        return None

    if kind == "fixed":
        price = rate
    else:
        reference = reference or {}
        value = _finite_fraction(reference.get("value"))
        if value is None or value <= 0:
            return None
        if kind == "pref_spread" and -50 < rate < 100:
            factor = 1 - rate / 100
            role = reference.get("pair_role")
            if role == "common":
                price = value * factor
            elif role == "preferred":
                price = value / factor
            else:
                return None
        elif kind in {"holding_nav", "spac_liquidation"} and 0 < rate <= 300:
            price = value * rate / 100
        elif kind == "etf_nav" and -20 < rate < 20:
            price = value * (1 + rate / 100)
        else:
            return None

    if not 0 < price <= float_info.max:
        return None
    rounded = floor_tick(price, etf=etf) if side == "buy" else ceil_tick(price, etf=etf)
    return rounded or None


def _trades_on(day: date, calendar: TradingCalendar) -> bool:
    result = calendar(day)
    return day.weekday() < 5 if result is None else result


def _next_trading_day(day: date, calendar: TradingCalendar) -> date:
    day += _ONE_DAY
    while not _trades_on(day, calendar):
        day += _ONE_DAY
    return day


def start_date(now: datetime, is_trading_day: TradingCalendar) -> date:
    today = now.date()
    if now.time() < ACTIVE_END and _trades_on(today, is_trading_day):
        return today
    return _next_trading_day(today, is_trading_day)


def end_date(start: date, days: int, is_trading_day: TradingCalendar) -> date:
    day = start
    for _ in range(days - 1):
        day = _next_trading_day(day, is_trading_day)
    return day


def trading_days_left(today: date, end: date, is_trading_day: TradingCalendar) -> int:
    return sum(_trades_on(today + timedelta(days=offset), is_trading_day)
               for offset in range((end - today).days + 1))


def _decision(action: str, code: str, reason: str, *, price: int | None = None, quantity: int | None = None) -> dict:
    return {"action": action, "price": price, "quantity": quantity, "code": code, "reason": reason}


def decide(now: datetime, algo: dict, market: dict, *, limit: int | None, working: dict | None,
           trading_days_left: int, jitter: float = 0.5, follow_room: float | None = None,
           hold: tuple[str, str] | None = None) -> dict:
    """대사된 주문 상태와 KST 시각을 받아 다음 행동 하나를 결정한다."""
    follow = follow_room is not None
    today, clock = now.date(), now.time()
    remaining = algo["target_quantity"] - algo["filled_quantity"]
    has_working = working is not None

    if not follow and remaining <= 0:
        return _decision("cancel" if has_working else "complete", "done", "목표 수량을 채웠습니다.")
    if today > algo["end_date"] or (today == algo["end_date"] and clock >= ACTIVE_END):
        return _decision("cancel" if has_working else "expire", "expired", "주문 기간이 끝났습니다.")
    if clock >= ACTIVE_END:
        return _decision("cancel" if has_working else "wait", "day_end", "오늘 주문 시간이 끝났습니다.")
    if clock < ACTIVE_START:
        return _decision("wait", "before_open", "오전 9시 10분부터 주문합니다.")
    market_status = market.get("market_status")
    if market_status and market_status != "1":
        return _decision("wait", "not_regular", "정규장 거래를 기다립니다.")
    if (market.get("liquidation") or market.get("alert_code") in {"2", "3", "4", "5"}
            or market.get("overheat_code") in {"2", "3"}):
        return _decision("cancel" if has_working else "wait", "market_alert", "종목에 거래 주의 조건이 있습니다.")

    bids, asks = market.get("bids"), market.get("asks")
    if not bids or not asks:
        return _decision("wait", "no_book", "매수·매도 호가를 기다립니다.")
    if limit is None:
        return _decision("cancel" if has_working else "wait", "no_reference", "한도를 계산할 기준값을 기다립니다.")

    buy = algo["side"] == "buy"
    bid, bid_size = bids[0]
    ask, ask_size = asks[0]
    effective = limit
    vwap = market.get("vwap")
    if algo["vwap_guard"] and vwap:
        etf = bool(market.get("etf"))
        effective = min(limit, floor_tick(vwap, etf=etf)) if buy else max(limit, ceil_tick(vwap, etf=etf))
    vwap_binding = effective != limit
    vwap_wait = "VWAP보다 비싸서 쉽니다." if buy else "VWAP보다 싸서 쉽니다."

    if working is not None:
        price = working["price"]
        if (buy and price > effective) or (not buy and price < effective):
            within_limit = price <= limit if buy else price >= limit
            reason = "주문 가격이 VWAP 한도를 벗어났습니다." if within_limit else "주문 가격이 한도를 벗어났습니다."
            return _decision("cancel", "outside_limit", reason)

    day_start = algo["day_start_filled"]
    filled_today = algo["filled_quantity"] - day_start
    normal = algo["speed"] == "normal"
    can_cross = ask <= effective if buy else bid >= effective
    if follow:
        behind = True
        day_quota = slice_qty = expected = 0
    else:
        day_quota = ceil(Fraction(algo["target_quantity"] - day_start, max(1, trading_days_left)))
        slice_qty = max(1, ceil(Fraction(day_quota, SLICES_PER_DAY)))
        elapsed = now - datetime.combine(today, ACTIVE_START, now.tzinfo)
        fraction = Fraction(elapsed // timedelta.resolution, _WINDOW // timedelta.resolution)
        expected = ceil(day_quota * fraction)
        behind = expected - filled_today > slice_qty

    if working is not None:
        price = working["price"]
        age = (now - working["placed_at"]).total_seconds()
        requote_after = NORMAL_REQUOTE_S if normal else PATIENT_REQUOTE_S
        can_catch_up = normal and behind and age >= NORMAL_REQUOTE_S
        lost_top = price < bid <= effective if buy else price > ask >= effective
        if age >= requote_after and lost_top:
            return _decision("cancel", "requote", "새 1호가에 맞추려고 취소합니다.")
        if can_catch_up and can_cross:
            return _decision("cancel", "catch_up", "일정에 맞춰 상대 1호가로 바꾸려고 취소합니다.")
        top_blocked = age >= requote_after and (effective < bid <= limit if buy else effective > ask >= limit)
        cross_blocked = can_catch_up and (effective < ask <= limit if buy else effective > bid >= limit)
        reason = vwap_wait if vwap_binding and (top_blocked or cross_blocked) else "걸린 주문의 체결을 기다립니다."
        return _decision("wait", "working", reason)

    if hold is not None:
        return _decision("wait", hold[0], hold[1])
    if not follow:
        if filled_today >= day_quota:
            return _decision("wait", "day_done", "오늘 주문할 수량을 채웠습니다.")
        if filled_today >= expected + slice_qty:
            return _decision("wait", "ahead", "일정보다 앞서서 쉽니다.")
    last_action = algo.get("last_action_at")
    if last_action is not None and (now - last_action).total_seconds() < MIN_GAP_S * (0.5 + jitter):
        return _decision("wait", "gap", "다음 주문까지 잠시 쉽니다.")

    vi_up, vi_down = market.get("vi_up"), market.get("vi_down")
    if (buy and vi_up and ask >= Fraction(str(vi_up)) * (1 - _VI_BUFFER_RATIO)) or (
            not buy and vi_down and bid <= Fraction(str(vi_down)) * (1 + _VI_BUFFER_RATIO)):
        return _decision("wait", "near_vi", "변동성 완화장치 발동 가격에 가까워 쉽니다.")

    participation = algo["max_participation_pct"]
    allowed = None
    if participation > 0:
        volume = market.get("volume")
        allowed = 0
        if volume:
            allowed = Fraction(str(volume)) * Fraction(str(participation)) // 100 - filled_today
        if allowed < 1:
            return _decision("wait", "participation", "오늘 거래량 대비 주문 한도에 걸려 쉽니다.")

    crossing = normal and behind and can_cross
    if crossing:
        price, level_size = (ask, ask_size) if buy else (bid, bid_size)
        code, reason = "cross", "일정에 맞춰 상대 1호가에 주문합니다."
    else:
        price, level_size = (min(bid, effective) if buy else max(ask, effective)), None
        code, reason = "passive", "한도 안에서 지정가 주문을 냅니다."

    boundary = market.get("lower" if buy else "upper")
    if boundary and (price < boundary if buy else price > boundary):
        limit_in_range = limit >= boundary if buy else limit <= boundary
        reason = vwap_wait if vwap_binding and limit_in_range else "한도가 오늘 가격 범위를 벗어났습니다."
        return _decision("wait", "limit_out_of_range", reason)

    if follow:
        room = _finite_fraction(follow_room)
        funded = int(room // Fraction(str(price))) if room is not None and room > 0 and price > 0 else 0
        if funded < 1:
            return _decision("wait", "funding", "매도 체결을 기다립니다.")
        quantity = funded
    else:
        quantity = min(slice_qty, day_quota - filled_today, remaining)

    if allowed is not None:
        quantity = min(quantity, int(allowed))
    if crossing:
        quantity = min(quantity, floor(level_size))
    if quantity < 1:
        return _decision("wait", "no_book", "상대 1호가 잔량을 기다립니다.")

    max_amount = algo.get("max_amount")
    if max_amount is not None:
        room = Fraction(str(max_amount)) - Fraction(str(algo["filled_amount"]))
        quantity = min(quantity, int(room // Fraction(str(price))))
        if quantity < 1:
            return _decision("wait", "amount_cap", "금액 한도에 걸려 쉽니다.")

    return _decision("place", code, reason, price=int(price), quantity=int(quantity))


def progress(algo: dict) -> dict:
    filled, target = algo["filled_quantity"], algo["target_quantity"]
    return {"avg_fill_price": algo["filled_amount"] / filled if filled else None,
            "progress_pct": round(100 * filled / target, 1) if target else 0.0}
