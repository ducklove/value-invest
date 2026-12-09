"""교체 매매 순수 규칙: 8개 다리 한도, 매도 평균가 고정, 미매칭/여력, 실현 지표, decide 확장."""

from datetime import date, datetime, timedelta

import pytest

from domain import algo_orders as rules
from domain import algo_switch as sw
from domain.stock_orders import on_tick
from domain.timeutil import KST

TODAY = date(2026, 12, 9)
FRIDAY = date(2026, 12, 11)


def at(hour, minute, second=0, *, day=TODAY):
    return datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=KST)


OPEN = at(9, 10)
LATE = at(14, 0)


# ── leg_limit: 8개 셀 + 평균가 고정 + 지주사 특수 경우 + 호가 반올림 ─────────

def test_pref_spread_contract_example_and_all_four_cells():
    # 계약 예시: C=90000, P=70000, param=24.1 → 본주 매도 92300, 우선주 매수 68300
    prices = {"common": 90000, "preferred": 70000}
    assert sw.leg_limit("pref_spread", "sell", "common", 24.1, prices=prices) == 92300
    assert sw.leg_limit("pref_spread", "buy", "common", 24.1, prices=prices) == 68300

    # 반대 방향(우선주 팔고 본주 사기): s=20 → 우선주 매도 90000*0.8=72000, 본주 매수 70000/0.8=87500
    assert sw.leg_limit("pref_spread", "sell", "preferred", 20, prices=prices) == 72000
    assert sw.leg_limit("pref_spread", "buy", "preferred", 20, prices=prices) == 87500

    # 비정수 결과의 올림/내림 확인: s=21 → P_sell=90000*0.79=71100, C_buy=70000/0.79=88607.59 → 88600
    assert sw.leg_limit("pref_spread", "sell", "preferred", 21, prices=prices) == 71100
    assert sw.leg_limit("pref_spread", "buy", "preferred", 21, prices=prices) == 88600
    # s=21, sell_role=common → C_sell=70000/0.79=88607.59 → 88700, P_buy=90000*0.79=71100
    assert sw.leg_limit("pref_spread", "sell", "common", 21, prices=prices) == 88700
    assert sw.leg_limit("pref_spread", "buy", "common", 21, prices=prices) == 71100


def test_holding_nav_all_four_cells():
    # O=200_000, S=10_000, k=100, N=20 → NAV(10000) = (200_000 + 1_000_000) / 20 = 60_000
    # H=42_000 → r = 42_000 / 60_000 * 100 = 70%
    prices = {"holding": 42000, "subsidiary": 10000, "others_value": 200_000, "sub_shares": 100, "float_shares": 20}

    # 1) 지주사 팔고 자회사 사기 (param=75):
    #    지주사 매도 한도 = NAV(10000)*0.75 = 45000 (올림 → 45000)
    #    자회사 매수 한도 = ((42000*100/75)*20 - 200000) / 100 = (1120000 - 200000) / 100 = 9200 (내림 → 9200)
    assert sw.leg_limit("holding_nav", "sell", "holding", 75, prices=prices) == 45000
    assert sw.leg_limit("holding_nav", "buy", "holding", 75, prices=prices) == 9200

    # 2) 자회사 팔고 지주사 사기 (param=65):
    #    자회사 매도 한도 = ((42000*100/65)*20 - 200000) / 100 = 10923.0769... → 10원 단위 올림 10930
    #    지주사 매수 한도 = NAV(10000)*0.65 = 39000 (내림 → 39000)
    assert sw.leg_limit("holding_nav", "sell", "subsidiary", 65, prices=prices) == 10930
    assert sw.leg_limit("holding_nav", "buy", "subsidiary", 65, prices=prices) == 39000

    # 나머지 자회사 지분가치 O=0도 정상 동작해야 한다(단일 상장 자회사 지주사).
    single = {**prices, "others_value": 0}
    # NAV(10000) = 50000 → sell holding @75% = 37500
    assert sw.leg_limit("holding_nav", "sell", "holding", 75, prices=single) == 37500
    assert sw.leg_limit("holding_nav", "buy", "holding", 75, prices=single) == 11200


def test_buy_leg_locks_on_min_of_live_and_sold_avg():
    # 본주 팔고 우선주 사기: 본주가 95000으로 올랐어도 90000에 팔았으면 90000 기준 고정
    pref = {"common": 95000, "preferred": 70000}
    assert sw.leg_limit("pref_spread", "buy", "common", 24.1, prices=pref, sold_avg=90000) == 68300
    # 매도 평균가가 현재가보다 높으면 현재가 기준(불리하게 사지 않음)
    assert sw.leg_limit("pref_spread", "buy", "common", 24.1, prices={"common": 90000, "preferred": 70000}, sold_avg=95000) == 68300

    # 우선주 팔고 본주 사기: 우선주 현재가 75000, 매도 평균가 70000 → 70000 / 0.8 = 87500
    assert sw.leg_limit("pref_spread", "buy", "preferred", 20, prices={"common": 90000, "preferred": 75000}, sold_avg=70000) == 87500
    # 매도 평균가가 더 높으면 현재가(70000) 사용
    assert sw.leg_limit("pref_spread", "buy", "preferred", 20, prices={"common": 90000, "preferred": 70000}, sold_avg=75000) == 87500

    # 지주사 팔고 자회사 사기: 지주사 현재가 45000, 매도 평균가 42000 → 42000 사용 → 9200
    hold = {"holding": 45000, "subsidiary": 10000, "others_value": 200_000, "sub_shares": 100, "float_shares": 20}
    assert sw.leg_limit("holding_nav", "buy", "holding", 75, prices=hold, sold_avg=42000) == 9200

    # 자회사 팔고 지주사 사기: 자회사 현재가 12000, 매도 평균가 10000 → NAV(10000)=60000 → 60000*0.65=39000
    hold2 = {**hold, "subsidiary": 12000}
    assert sw.leg_limit("holding_nav", "buy", "subsidiary", 65, prices=hold2, sold_avg=10000) == 39000


def test_holding_special_cases_zero_or_negative():
    # O가 매우 커서 ((H*100/param)*N - O) / k <= 0 인 경우
    prices = {"holding": 40000, "subsidiary": 10000, "others_value": 2_000_000, "sub_shares": 100, "float_shares": 20}
    # H*100/100 * 20 = 800_000 < O=2_000_000 → 분자 음수
    # 자회사 매도: 0 이하이면 1원(조건이 가격과 무관)
    assert sw.leg_limit("holding_nav", "sell", "subsidiary", 100, prices=prices) == 1
    # 자회사 매수: 0 이하이면 None(쉰다)
    assert sw.leg_limit("holding_nav", "buy", "holding", 100, prices=prices) is None

    # 정확히 0인 경우도 동일
    exact_zero = {"holding": 40000, "subsidiary": 10000, "others_value": 800_000, "sub_shares": 100, "float_shares": 20}
    assert sw.leg_limit("holding_nav", "sell", "subsidiary", 100, prices=exact_zero) == 1
    assert sw.leg_limit("holding_nav", "buy", "holding", 100, prices=exact_zero) is None


def test_tick_rounding_direction_and_etf():
    # 가격대 경계(50000원 근처: 50000 미만은 50원, 50000 이상은 100원)
    # NAV = (0 + 10000*5) / 1 = 50000; param=99.99 → 49995 exact; param=99.991 → 49995.5
    prices = {"holding": 50000, "subsidiary": 10000, "others_value": 0, "sub_shares": 5, "float_shares": 1}
    sell_lim = sw.leg_limit("holding_nav", "sell", "holding", 99.991, prices=prices)
    buy_lim = sw.leg_limit("holding_nav", "buy", "subsidiary", 99.991, prices=prices)
    assert (sell_lim, buy_lim) == (50000, 49950)
    assert on_tick(sell_lim) and on_tick(buy_lim)
    # ETF는 5원 단위
    assert sw.leg_limit("holding_nav", "sell", "holding", 99.991, prices=prices, etf=True) == 50000
    assert sw.leg_limit("holding_nav", "buy", "subsidiary", 99.991, prices=prices, etf=True) == 49995


@pytest.mark.parametrize(("kind", "leg", "role", "param", "prices", "sold_avg"), [
    ("unknown", "sell", "common", 20, {"common": 90000, "preferred": 70000}, None),
    ("pref_spread", "hold", "common", 20, {"common": 90000, "preferred": 70000}, None),
    ("pref_spread", "sell", "holding", 20, {"common": 90000, "preferred": 70000}, None),
    ("pref_spread", "sell", "common", -50, {"common": 90000, "preferred": 70000}, None),
    ("pref_spread", "sell", "common", 100, {"common": 90000, "preferred": 70000}, None),
    ("pref_spread", "sell", "common", float("nan"), {"common": 90000, "preferred": 70000}, None),
    ("pref_spread", "sell", "common", 20, {"common": 90000}, None),
    ("pref_spread", "sell", "common", 20, {"common": 0, "preferred": 70000}, None),
    ("pref_spread", "buy", "common", 20, {"common": 90000, "preferred": 70000}, 0),
    ("pref_spread", "buy", "common", 20, {"common": 90000, "preferred": 70000}, float("inf")),
    ("holding_nav", "sell", "holding", 0, {"holding": 40000, "subsidiary": 10000, "others_value": 0, "sub_shares": 10, "float_shares": 10}, None),
    ("holding_nav", "sell", "holding", 301, {"holding": 40000, "subsidiary": 10000, "others_value": 0, "sub_shares": 10, "float_shares": 10}, None),
    ("holding_nav", "sell", "holding", 70, {"holding": 40000, "subsidiary": 10000, "others_value": -1, "sub_shares": 10, "float_shares": 10}, None),
    ("holding_nav", "sell", "holding", 70, {"holding": 40000, "subsidiary": 10000, "others_value": 0, "sub_shares": 0, "float_shares": 10}, None),
    ("holding_nav", "sell", "holding", 70, {"holding": 40000, "subsidiary": 10000, "others_value": 0, "sub_shares": 10, "float_shares": 0}, None),
    ("holding_nav", "sell", "holding", 70, None, None),
])
def test_invalid_inputs_return_none(kind, leg, role, param, prices, sold_avg):
    assert sw.leg_limit(kind, leg, role, param, prices=prices, sold_avg=sold_avg) is None


# ── rooms: 실주문·연습 모드 ──────────────────────────────────────────────

def test_rooms_live_hold_and_unmatched():
    # 매도 체결 4,500,000 → net = 4,486,500; 매수 체결 4,440,000 → unmatched = 46,500 (계약 예시)
    r = sw.rooms(dry_run=False, sell_filled_amount=4_500_000, buy_filled_amount=4_440_000,
                 buy_working_amount=0, buy_price=70_000, sell_final=False)
    assert r["unmatched"] == 46_500.0
    assert r["buy_room"] == 46_500.0
    assert r["hold"] is None
    assert r["buy_done"] is False

    # 미매칭 >= 매수 1주 값 → 매도 hold
    r2 = sw.rooms(dry_run=False, sell_filled_amount=100_000, buy_filled_amount=0,
                  buy_working_amount=0, buy_price=70_000, sell_final=False)
    assert r2["unmatched"] == 99_700.0
    assert r2["hold"] == ("switch_gap", "매수 쪽이 따라올 때까지 쉽니다.")

    # 매수 걸린 주문이 미매칭을 커버하면 hold 해제, buy_room은 걸린 금액을 빼지 않는다
    r3 = sw.rooms(dry_run=False, sell_filled_amount=100_000, buy_filled_amount=0,
                  buy_working_amount=70_000, buy_price=70_000, sell_final=False)
    assert r3["unmatched"] == 29_700.0
    assert r3["buy_room"] == 99_700.0
    assert r3["hold"] is None

    # 매수 가격을 모르면 unmatched > 0일 때 쉰다
    r4 = sw.rooms(dry_run=False, sell_filled_amount=10_000, buy_filled_amount=0,
                  buy_working_amount=0, buy_price=None, sell_final=False)
    assert r4["hold"] == ("switch_gap", "매수 쪽이 따라올 때까지 쉽니다.")


def test_rooms_buy_done_conditions():
    # 매도 종료 + 매수 걸린 주문 없음 + 남은 금액 < 매수 1주 → buy_done=True
    r = sw.rooms(dry_run=False, sell_filled_amount=4_500_000, buy_filled_amount=4_440_000,
                 buy_working_amount=0, buy_price=70_000, sell_final=True)
    assert r["buy_done"] is True

    # 매수 걸린 주문이 남아 있으면 buy_done=False
    r_working = sw.rooms(dry_run=False, sell_filled_amount=4_500_000, buy_filled_amount=4_440_000,
                         buy_working_amount=70_000, buy_price=70_000, sell_final=True)
    assert r_working["buy_done"] is False

    # 남은 금액 >= 매수 1주 → buy_done=False
    r_more = sw.rooms(dry_run=False, sell_filled_amount=4_500_000, buy_filled_amount=4_400_000,
                      buy_working_amount=0, buy_price=70_000, sell_final=True)
    assert r_more["buy_done"] is False

    # 매수 가격을 모를 때: 남은 금액 > 0이면 False, 남은 금액 == 0이면 True
    assert sw.rooms(dry_run=False, sell_filled_amount=100_000, buy_filled_amount=0,
                    buy_working_amount=0, buy_price=None, sell_final=True)["buy_done"] is False
    assert sw.rooms(dry_run=False, sell_filled_amount=0, buy_filled_amount=0,
                    buy_working_amount=0, buy_price=None, sell_final=True)["buy_done"] is True


def test_rooms_dry_run():
    r = sw.rooms(dry_run=True, sell_filled_amount=0, buy_filled_amount=0, buy_working_amount=0,
                 buy_price=70_000, sell_final=False, dry_sell_amount=1_000_000)
    assert r == {"hold": None, "buy_room": 997_000.0, "buy_done": False, "unmatched": 0.0}

    r_done = sw.rooms(dry_run=True, sell_filled_amount=0, buy_filled_amount=0, buy_working_amount=0,
                      buy_price=70_000, sell_final=True, dry_sell_amount=0)
    assert r_done == {"hold": None, "buy_room": 0.0, "buy_done": True, "unmatched": 0.0}


# ── realized_metric & pair_metric ────────────────────────────────────────

def test_realized_and_pair_metrics():
    assert sw.realized_metric("pref_spread", "common", 90000, 70000) == 22.22
    assert sw.realized_metric("pref_spread", "preferred", 70000, 90000) == 22.22
    assert sw.realized_metric("pref_spread", "common", 90000, None) is None
    assert sw.realized_metric("pref_spread", "common", None, 70000) is None
    assert sw.realized_metric("holding_nav", "holding", 42000, 10000) is None

    assert sw.pair_metric("pref_spread", {"common": 90000, "preferred": 70000}) == 22.22
    assert sw.pair_metric("holding_nav", {"holding": 42000, "subsidiary": 10000, "others_value": 200_000,
                                          "sub_shares": 100, "float_shares": 20}) == 70.0
    assert sw.pair_metric("pref_spread", {"common": 90000}) is None


# ── decide() 확장: hold & follow_room ────────────────────────────────────

def _decide(*, now=OPEN, side="buy", speed="patient", algo=None, market=None, limit="default",
            working=None, days_left=1, jitter=0.5, follow_room=None, hold=None):
    algo_row = {"side": side, "target_quantity": 120, "filled_quantity": 0, "filled_amount": 0,
                "day_start_filled": 0, "speed": speed, "max_participation_pct": 0,
                "vwap_guard": True, "max_amount": None, "last_action_at": None, "end_date": FRIDAY}
    book = {"price": 10000, "bids": [[10000.0, 4.0], [9990.0, 40.0]],
            "asks": [[10010.0, 3.0], [10020.0, 30.0]], "upper": 13000, "lower": 7000, "etf": False,
            "tick": 10, "market_status": "1", "volume": 10000, "vwap": None,
            "vi_up": None, "vi_down": None, "alert_code": None, "overheat_code": None, "liquidation": False}
    if limit == "default":
        limit = 10100 if side == "buy" else 9900
    return rules.decide(now, {**algo_row, **(algo or {})}, {**book, **(market or {})},
                        limit=limit, working=working, trading_days_left=days_left, jitter=jitter,
                        follow_room=follow_room, hold=hold)


def _working(price, *, now=OPEN, age=0):
    return {"price": price, "quantity": 5, "remaining": 3, "filled": 2, "placed_at": now - timedelta(seconds=age)}


def test_decide_hold_blocks_new_order_but_still_manages_working_order():
    hold = ("switch_gap", "매수 쪽이 따라올 때까지 쉽니다.")
    # 새 주문 차례면 wait(code, reason)
    res = _decide(side="sell", hold=hold)
    assert (res["action"], res["code"], res["reason"]) == ("wait", "switch_gap", "매수 쪽이 따라올 때까지 쉽니다.")

    # 걸린 주문이 한도 밖이면 여전히 취소한다
    out = _decide(side="sell", limit=10050, working=_working(10010), hold=hold)
    assert (out["action"], out["code"]) == ("cancel", "outside_limit")

    # 걸린 주문이 오래되고 1호가가 움직였으면 여전히 재호가 취소한다
    req = _decide(side="sell", limit=9900, working=_working(10020, age=300), hold=hold)
    assert (req["action"], req["code"]) == ("cancel", "requote")

    # 정상 걸린 주문이면 wait("working")
    ok = _decide(side="sell", limit=9900, working=_working(10010, age=10), hold=hold)
    assert (ok["action"], ok["code"]) == ("wait", "working")

    # 목표 달성·만료 등 선행 가드는 hold보다 우선한다
    done = _decide(side="sell", algo={"filled_quantity": 120}, hold=hold)
    assert (done["action"], done["code"]) == ("complete", "done")


def test_decide_follow_room_ignores_schedule_and_uses_funding():
    # 목표 수량을 넘겼어도 follow_room 모드에서는 완료하지 않는다(실행기가 buy_done으로 결정)
    res = _decide(side="buy", algo={"target_quantity": 5, "filled_quantity": 20, "day_start_filled": 0},
                  follow_room=35_000)
    assert (res["action"], res["code"], res["price"], res["quantity"]) == ("place", "passive", 10000, 3)

    # 1주 미만이면 funding 대기
    low = _decide(side="buy", follow_room=9_999)
    assert (low["action"], low["code"], low["reason"]) == ("wait", "funding", "매도 체결을 기다립니다.")
    zero = _decide(side="buy", follow_room=0)
    assert (zero["action"], zero["code"]) == ("wait", "funding")

    # 참여율 상한 적용
    capped = _decide(side="buy", algo={"max_participation_pct": 5}, market={"volume": 40}, follow_room=500_000)
    assert (capped["action"], capped["code"], capped["quantity"]) == ("place", "passive", 2)


def test_decide_follow_room_normal_crosses_and_patient_waits_passively():
    # normal은 장 시작 직후(OPEN)여도 늘 뒤처진 것으로 보아 상대 1호가(ask=10010, size=3)로 바로 낸다
    cross = _decide(now=OPEN, side="buy", speed="normal", limit=10100, follow_room=100_000)
    assert (cross["action"], cross["code"], cross["price"], cross["quantity"]) == ("place", "cross", 10010, 3)

    # 상대 1호가 잔량보다 funding이 적으면 funding 수량만큼만
    small = _decide(now=OPEN, side="buy", speed="normal", limit=10100, follow_room=25_000)
    assert (small["action"], small["code"], small["price"], small["quantity"]) == ("place", "cross", 10010, 2)

    # patient는 1호가 대기
    pat = _decide(now=OPEN, side="buy", speed="patient", limit=10100, follow_room=100_000)
    assert (pat["action"], pat["code"], pat["price"], pat["quantity"]) == ("place", "passive", 10000, 10)

    # normal에서 걸린 주문이 60초 지나면 상대 1호가가 한도 안일 때 catch_up 취소
    cu = _decide(now=OPEN, side="buy", speed="normal", limit=10100, working=_working(10000, age=60), follow_room=100_000)
    assert (cu["action"], cu["code"]) == ("cancel", "catch_up")

    # 최소 간격(gap) 규칙은 그대로 적용
    gap = _decide(now=OPEN, side="buy", algo={"last_action_at": OPEN - timedelta(seconds=10)}, follow_room=100_000)
    assert (gap["action"], gap["code"]) == ("wait", "gap")


def test_decide_defaults_unchanged():
    base = _decide()
    explicit = _decide(follow_room=None, hold=None)
    assert base == explicit
    assert (base["action"], base["code"], base["price"], base["quantity"]) == ("place", "passive", 10000, 10)
