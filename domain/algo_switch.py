"""교체 매매(분할 주문 2단계) 순수 규칙: 다리별 한도, 미매칭·매수 여력, 실현 지표."""

from fractions import Fraction
from sys import float_info

from domain.algo_orders import ceil_tick, floor_tick, limit_price

PAIR_KINDS = ("pref_spread", "holding_nav")
PAIR_ROLES = {
    "pref_spread": ("common", "preferred"),
    "holding_nav": ("holding", "subsidiary"),
}
SELL_COST_RATE = 0.003

_COST_RATE = Fraction(str(SELL_COST_RATE))
_SWITCH_GAP_HOLD = ("switch_gap", "매수 쪽이 따라올 때까지 쉽니다.")


def _finite_fraction(value) -> Fraction | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return Fraction(str(value))
    except (ValueError, ZeroDivisionError):
        return None


def _pos_fraction(value) -> Fraction | None:
    parsed = _finite_fraction(value)
    return parsed if parsed is not None and parsed > 0 else None


def _nonneg_fraction(value) -> Fraction | None:
    parsed = _finite_fraction(value)
    return parsed if parsed is not None and parsed >= 0 else None


def valid_param(pair_kind: str, param: float) -> bool:
    rate = _finite_fraction(param)
    if rate is None:
        return False
    if pair_kind == "pref_spread":
        return -50 < rate < 100
    if pair_kind == "holding_nav":
        return 0 < rate <= 300
    return False


def leg_limit(pair_kind: str, leg: str, sell_role: str, param: float, *, prices: dict | None,
              sold_avg: float | None = None, etf: bool = False) -> int | None:
    """교체 매매 다리별 가격 한도. 매도는 올림, 매수는 내림한다."""
    if pair_kind not in PAIR_KINDS or leg not in ("sell", "buy") or not isinstance(prices, dict):
        return None
    rate = _finite_fraction(param)
    if rate is None or not valid_param(pair_kind, param):
        return None
    avg = None
    if leg == "buy" and sold_avg is not None:
        avg = _pos_fraction(sold_avg)
        if avg is None:
            return None

    if pair_kind == "pref_spread":
        common = _pos_fraction(prices.get("common"))
        preferred = _pos_fraction(prices.get("preferred"))
        if common is None or preferred is None:
            return None
        if sell_role == "common":
            if leg == "sell":
                return limit_price("pref_spread", "sell", param, {"value": preferred, "pair_role": "preferred"}, etf=etf)
            base = min(common, avg) if avg is not None else common
            return limit_price("pref_spread", "buy", param, {"value": base, "pair_role": "common"}, etf=etf)
        if sell_role == "preferred":
            if leg == "sell":
                return limit_price("pref_spread", "sell", param, {"value": common, "pair_role": "common"}, etf=etf)
            base = min(preferred, avg) if avg is not None else preferred
            return limit_price("pref_spread", "buy", param, {"value": base, "pair_role": "preferred"}, etf=etf)
        return None

    # holding_nav
    holding = _pos_fraction(prices.get("holding"))
    sub = _pos_fraction(prices.get("subsidiary"))
    others = _nonneg_fraction(prices.get("others_value"))
    sub_shares = _pos_fraction(prices.get("sub_shares"))
    float_shares = _pos_fraction(prices.get("float_shares"))
    if None in (holding, sub, others, sub_shares, float_shares):
        return None

    if sell_role == "holding":
        if leg == "sell":
            price = ((others + sub * sub_shares) / float_shares) * rate / 100
        else:
            eff_h = min(holding, avg) if avg is not None else holding
            price = ((eff_h * 100 / rate) * float_shares - others) / sub_shares
            if price <= 0:
                return None
    elif sell_role == "subsidiary":
        if leg == "sell":
            price = ((holding * 100 / rate) * float_shares - others) / sub_shares
            if price <= 0:
                return 1
        else:
            eff_s = min(sub, avg) if avg is not None else sub
            price = ((others + eff_s * sub_shares) / float_shares) * rate / 100
    else:
        return None

    if not 0 < price <= float_info.max:
        return None
    rounded = ceil_tick(price, etf=etf) if leg == "sell" else floor_tick(price, etf=etf)
    return rounded or None


def rooms(*, dry_run: bool, sell_filled_amount: float, buy_filled_amount: float, buy_working_amount: float,
          buy_price: float | None, sell_final: bool, dry_sell_amount: float = 0.0) -> dict:
    """매도·매수 다리의 미매칭 금액, 매도 대기 여부, 매수 여력, 매수 완료 여부를 계산한다."""
    if dry_run:
        dry_sell = _nonneg_fraction(dry_sell_amount) or Fraction(0)
        buy_room = float(dry_sell * (1 - _COST_RATE))
        return {"hold": None, "buy_room": buy_room, "buy_done": bool(sell_final), "unmatched": 0.0}

    sell_amt = _nonneg_fraction(sell_filled_amount) or Fraction(0)
    buy_amt = _nonneg_fraction(buy_filled_amount) or Fraction(0)
    working_amt = _nonneg_fraction(buy_working_amount) or Fraction(0)
    price = _pos_fraction(buy_price)

    net = sell_amt * (1 - _COST_RATE)
    buy_room_f = max(Fraction(0), net - buy_amt)
    unmatched_f = max(Fraction(0), net - buy_amt - working_amt)

    if price is not None:
        held = unmatched_f >= price
    else:
        held = unmatched_f > 0
    hold = _SWITCH_GAP_HOLD if held else None

    if sell_final and working_amt <= 0:
        if buy_room_f <= 0:
            buy_done = True
        elif price is not None:
            buy_done = buy_room_f < price
        else:
            buy_done = False
    else:
        buy_done = False

    return {
        "hold": hold,
        "buy_room": float(buy_room_f),
        "buy_done": buy_done,
        "unmatched": float(unmatched_f),
    }


def realized_metric(pair_kind: str, sell_role: str, sell_avg: float | None, buy_avg: float | None) -> float | None:
    """실현 괴리율(%). 본주↔우선주만 계산하며, 체결이 한쪽이라도 없으면 None."""
    if pair_kind != "pref_spread":
        return None
    s_avg = _pos_fraction(sell_avg)
    b_avg = _pos_fraction(buy_avg)
    if s_avg is None or b_avg is None:
        return None
    if sell_role == "common":
        return round(float((s_avg - b_avg) / s_avg * 100), 2)
    if sell_role == "preferred":
        return round(float((b_avg - s_avg) / b_avg * 100), 2)
    return None


def pair_metric(pair_kind: str, prices: dict | None) -> float | None:
    """현재 짝 지표: 우선주 괴리율(%) 또는 지주사 지분가치 대비 가격(%)."""
    if not isinstance(prices, dict):
        return None
    if pair_kind == "pref_spread":
        common = _pos_fraction(prices.get("common"))
        preferred = _pos_fraction(prices.get("preferred"))
        if common is None or preferred is None:
            return None
        return round(float((common - preferred) / common * 100), 2)
    if pair_kind == "holding_nav":
        holding = _pos_fraction(prices.get("holding"))
        sub = _pos_fraction(prices.get("subsidiary"))
        others = _nonneg_fraction(prices.get("others_value"))
        sub_shares = _pos_fraction(prices.get("sub_shares"))
        float_shares = _pos_fraction(prices.get("float_shares"))
        if None in (holding, sub, others, sub_shares, float_shares):
            return None
        nav = (others + sub * sub_shares) / float_shares
        if nav <= 0:
            return None
        return round(float(holding / nav * 100), 2)
    return None
