"""분할 주문 한도, 거래일, 판단 우선순위와 수량 상한."""

from datetime import date, datetime, timedelta

import pytest

from domain import algo_orders as rules
from domain.stock_orders import on_tick
from domain.timeutil import KST

TODAY = date(2026, 12, 9)
FRIDAY = date(2026, 12, 11)
SATURDAY = date(2026, 12, 12)
MONDAY = date(2026, 12, 14)
TUESDAY = date(2026, 12, 15)


def at(hour, minute, second=0, *, day=TODAY):
    return datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=KST)


OPEN = at(9, 10)
LATE = at(14, 0)


@pytest.mark.parametrize(("price", "etf", "down", "up"), [
    (1999, False, 1999, 1999), (1999.5, False, 1999, 2000), (2000, False, 2000, 2000),
    (2000.1, False, 2000, 2005), (4999, False, 4995, 5000), (5000, False, 5000, 5000),
    (5000.1, False, 5000, 5010), (19995, False, 19990, 20000), (20000, False, 20000, 20000),
    (20000.1, False, 20000, 20050), (49990, False, 49950, 50000), (50000, False, 50000, 50000),
    (50000.1, False, 50000, 50100), (199950, False, 199900, 200000), (200000, False, 200000, 200000),
    (200000.1, False, 200000, 200500), (499900, False, 499500, 500000), (500000, False, 500000, 500000),
    (500000.1, False, 500000, 501000),
    (1999.5, True, 1999, 2000), (2000.1, True, 2000, 2005), (49999.5, True, 49995, 50000),
    (500000.1, True, 500000, 500005),
])
def test_tick_rounding(price, etf, down, up):
    assert rules.floor_tick(price, etf=etf) == down
    assert rules.ceil_tick(price, etf=etf) == up
    assert down <= price <= up
    assert on_tick(down, etf=etf) and on_tick(up, etf=etf)


@pytest.mark.parametrize(("kind", "param", "reference", "etf", "buy", "sell"), [
    ("fixed", 49990, None, False, 49950, 50000),
    ("fixed", 50001, {"value": None}, True, 50000, 50005),
    ("fixed", 0.7, None, False, None, 1),
    ("pref_spread", 24.1, {"value": 225000, "pair_role": "common"}, False, 170700, 170800),
    ("pref_spread", 20, {"value": 40040, "pair_role": "preferred"}, False, 50000, 50100),
    ("pref_spread", 57, {"value": 10000, "pair_role": "common"}, False, 4300, 4300),
    ("pref_spread", 57, {"value": 4300, "pair_role": "preferred"}, False, 10000, 10000),
    ("pref_spread", -25, {"value": 4000, "pair_role": "common"}, False, 5000, 5000),
    ("pref_spread", -25, {"value": 5000, "pair_role": "preferred"}, False, 4000, 4000),
    ("holding_nav", 300, {"value": 16666}, False, 49950, 50000),
    ("spac_liquidation", 99, {"value": 2101}, False, 2075, 2080),
    ("etf_nav", -8, {"value": 5000}, True, 4600, 4600),
    ("etf_nav", 0.05, {"value": 5000}, True, 5000, 5005),
])
def test_limit_formulas_and_side_rounding(kind, param, reference, etf, buy, sell):
    assert rules.limit_price(kind, "buy", param, reference, etf=etf) == buy
    assert rules.limit_price(kind, "sell", param, reference, etf=etf) == sell


@pytest.mark.parametrize(("kind", "param", "reference"), [
    ("missing", 100, {"value": 100}), ("fixed", 0, None), ("fixed", -1, None),
    ("fixed", float("nan"), None), ("fixed", float("inf"), None), ("fixed", float("-inf"), None),
    ("pref_spread", -50, {"value": 900, "pair_role": "common"}),
    ("pref_spread", 100, {"value": 900, "pair_role": "preferred"}),
    ("pref_spread", 20, {"value": 900, "pair_role": None}),
    ("pref_spread", 20, {"value": 900, "pair_role": "unknown"}),
    ("holding_nav", 0, {"value": 900}), ("holding_nav", 301, {"value": 900}),
    ("holding_nav", 300, {"value": 1e308}), ("holding_nav", 100, None),
    ("spac_liquidation", 301, {"value": 900}), ("spac_liquidation", 100, {"value": 0}),
    ("spac_liquidation", 100, {"value": -900}), ("spac_liquidation", 100, {"value": float("inf")}),
    ("etf_nav", -20, {"value": 900}), ("etf_nav", 20, {"value": 900}), ("etf_nav", 0, {"value": None}),
])
def test_invalid_limits(kind, param, reference):
    for side in ("buy", "sell"):
        assert rules.limit_price(kind, side, param, reference) is None


def calendar(day):
    return {MONDAY: False, TODAY: True}.get(day)  # 나머지는 달력에 없는 해로 가정한다.


@pytest.mark.parametrize(("when", "expected"), [
    (at(7, 0, day=FRIDAY), FRIDAY), (at(15, 18, 59, day=FRIDAY), FRIDAY),
    (at(15, 19, day=FRIDAY), TUESDAY), (at(10, 0, day=SATURDAY), TUESDAY),
    (at(10, 0, day=MONDAY), TUESDAY), (at(10, 0), TODAY),
])
def test_start_date(when, expected):
    assert rules.start_date(when, calendar) == expected


@pytest.mark.parametrize(("days", "expected"), [(1, FRIDAY), (3, date(2026, 12, 16)),
                                               (5, date(2026, 12, 18)), (10, date(2026, 12, 25))])
def test_end_date_and_inclusive_days_left(days, expected):
    assert rules.end_date(FRIDAY, days, calendar) == expected
    assert rules.trading_days_left(FRIDAY, expected, calendar) == days
    assert rules.trading_days_left(SATURDAY, expected, calendar) == days - 1
    assert rules.trading_days_left(expected, expected, calendar) == 1
    assert rules.trading_days_left(MONDAY, MONDAY, calendar) == 0


def decision(*, now=OPEN, side="buy", speed="patient", algo=None, market=None, limit="default",
             working=None, days_left=1, jitter=0.5):
    algo_row = {"side": side, "target_quantity": 120, "filled_quantity": 0, "filled_amount": 0,
                "day_start_filled": 0, "speed": speed, "max_participation_pct": 0,
                "vwap_guard": True, "max_amount": None, "last_action_at": None, "end_date": FRIDAY}
    book = {"price": 10000, "bids": [[10000.0, 4.0], [9990.0, 40.0]],
            "asks": [[10010.0, 3.0], [10020.0, 30.0]], "upper": 13000, "lower": 7000, "etf": False,
            "tick": 10, "market_status": "1", "volume": 10000, "vwap": None,
            "vi_up": None, "vi_down": None, "alert_code": None, "overheat_code": None, "liquidation": False}
    if limit == "default":
        limit = 10100 if side == "buy" else 9900
    return rules.decide(now, {**algo_row, **(algo or {})}, {**book, **(market or {})}, limit=limit, working=working,
                        trading_days_left=days_left, jitter=jitter)


def child(price, *, now=OPEN, age=0):
    return {"price": price, "quantity": 5, "remaining": 3, "filled": 2, "placed_at": now - timedelta(seconds=age)}


def assert_decision(result, action, code, price=None, quantity=None):
    assert set(result) == {"action", "code", "reason", "price", "quantity"}
    assert (result["action"], result["code"], result["price"], result["quantity"]) == (action, code, price, quantity)
    assert isinstance(result["reason"], str) and result["reason"]
    if action == "place":
        assert type(result["price"]) is int and type(result["quantity"]) is int and result["quantity"] > 0


@pytest.mark.parametrize(("params", "code", "idle_action", "working_action"), [
    ({"now": at(15, 19, day=FRIDAY), "algo": {"filled_quantity": 120}}, "done", "complete", "cancel"),
    ({"algo": {"filled_quantity": 121}}, "done", "complete", "cancel"),
    ({"now": at(15, 19, day=FRIDAY)}, "expired", "expire", "cancel"),
    ({"now": at(8, 0, day=SATURDAY)}, "expired", "expire", "cancel"),
    ({"now": at(15, 19), "market": {"market_status": "2"}}, "day_end", "wait", "cancel"),
    ({"now": at(9, 9, 59), "market": {"liquidation": True}}, "before_open", "wait", "wait"),
    ({"market": {"market_status": "2", "liquidation": True}, "limit": None}, "not_regular", "wait", "wait"),
    ({"market": {"liquidation": True, "bids": []}, "limit": None}, "market_alert", "wait", "cancel"),
    ({"market": {"bids": []}, "limit": None}, "no_book", "wait", "wait"),
    ({"market": {"asks": []}}, "no_book", "wait", "wait"),
    ({"limit": None}, "no_reference", "wait", "cancel"),
])
def test_early_guards_in_priority_order(params, code, idle_action, working_action):
    assert_decision(decision(**params), idle_action, code)
    assert_decision(decision(**params, working=child(10000)), working_action, code)


@pytest.mark.parametrize("market", [{"alert_code": code} for code in ("2", "3", "4", "5")]
                         + [{"overheat_code": code} for code in ("2", "3")])
def test_market_alert_codes(market):
    assert_decision(decision(market=market), "wait", "market_alert")
    assert_decision(decision(market=market, working=child(10000)), "cancel", "market_alert")


def test_advisory_flags_unset_market_status_and_active_boundaries_allow_ordering():
    assert_decision(decision(market={"market_status": None, "alert_code": "1", "overheat_code": "1", "caution": True}),
                    "place", "passive", 10000, 10)
    assert_decision(decision(now=at(15, 18, 59, day=FRIDAY)), "place", "passive", 10000, 10)


@pytest.mark.parametrize(("side", "limit", "vwap", "expected", "unguarded"), [
    ("buy", 10100, 9999.9, 9990, 10000), ("sell", 9900, 10010.1, 10020, 10010),
    ("buy", 9990, 10100, 9990, 9990), ("sell", 10020, 9900, 10020, 10020),
])
def test_vwap_tightens_each_side_only_when_stricter(side, limit, vwap, expected, unguarded):
    params = {"side": side, "limit": limit, "market": {"vwap": vwap}}
    assert_decision(decision(**params), "place", "passive", expected, 10)
    assert_decision(decision(**params, algo={"vwap_guard": False}), "place", "passive", unguarded, 10)


@pytest.mark.parametrize(("side", "vwap", "price"), [("buy", 9997, 9995), ("sell", 10011, 10015)])
def test_vwap_uses_etf_tick_size(side, vwap, price):
    assert_decision(decision(side=side, market={"vwap": vwap, "etf": True}), "place", "passive", price, 10)


@pytest.mark.parametrize(("side", "vwap", "order_price", "limit"), [
    ("buy", 9999.9, 10000, 10100), ("sell", 10010.1, 10010, 9900),
])
def test_working_order_outside_vwap_is_cancelled_immediately(side, vwap, order_price, limit):
    result = decision(side=side, limit=limit, market={"vwap": vwap}, working=child(order_price))
    assert_decision(result, "cancel", "outside_limit")
    assert "VWAP" in result["reason"]
    result = decision(side=side, limit=9990 if side == "buy" else 10020, working=child(order_price))
    assert_decision(result, "cancel", "outside_limit")
    assert "VWAP" not in result["reason"]


@pytest.mark.parametrize(("side", "price", "limit", "vwap"), [
    ("buy", 9990, 10100, 9999.9), ("sell", 10020, 9900, 10010.1),
])
def test_working_vwap_reason_when_guard_blocks_requote(side, price, limit, vwap):
    result = decision(now=LATE, side=side, limit=limit, market={"vwap": vwap},
                      working=child(price, now=LATE, age=300))
    assert_decision(result, "wait", "working")
    assert "VWAP" in result["reason"]


@pytest.mark.parametrize(("side", "top", "vwap"), [("buy", 10000, 10009), ("sell", 10010, 10001)])
def test_vwap_blocks_catch_up_without_cancelling_a_valid_working_price(side, top, vwap):
    params = {"now": LATE, "side": side, "speed": "normal", "market": {"vwap": vwap}}
    result = decision(**params, working=child(top, now=LATE, age=60))
    assert_decision(result, "wait", "working")
    assert "VWAP" in result["reason"]
    assert_decision(decision(**params), "place", "passive", top, 10)


@pytest.mark.parametrize(("side", "order_price", "top", "tight_limit"), [
    ("buy", 9990, 10000, 9990), ("sell", 10020, 10010, 10020),
])
@pytest.mark.parametrize(("speed", "seconds"), [("patient", 300), ("normal", 60)])
def test_requote_requires_own_best_within_limit_and_exact_age(side, order_price, top, tight_limit, speed, seconds):
    for age, limit, action, code in [(seconds - 0.000001, top, "wait", "working"),
                                     (seconds, top, "cancel", "requote"),
                                     (seconds, tight_limit, "wait", "working")]:
        result = decision(side=side, speed=speed, limit=limit, working=child(order_price, age=age))
        assert_decision(result, action, code)
    assert_decision(decision(side=side, speed=speed, working=child(top, age=seconds)), "wait", "working")


@pytest.mark.parametrize(("side", "top", "cross_limit"), [("buy", 10000, 10010), ("sell", 10010, 10000)])
def test_working_catch_up_requires_normal_speed_delay_and_crossable_price(side, top, cross_limit):
    for when, speed, age, limit, action, code in [
        (LATE, "normal", 59.999999, cross_limit, "wait", "working"),
        (LATE, "normal", 60, cross_limit, "cancel", "catch_up"),
        (LATE, "normal", 60, top, "wait", "working"),
        (LATE, "patient", 300, cross_limit, "wait", "working"),
        (OPEN, "normal", 60, cross_limit, "wait", "working"),
    ]:
        result = decision(now=when, side=side, speed=speed, limit=limit, working=child(top, now=when, age=age))
        assert_decision(result, action, code)


def test_working_requote_takes_precedence_over_catch_up_and_gap():
    result = decision(now=LATE, speed="normal", working=child(9990, now=LATE, age=60), algo={"last_action_at": LATE})
    assert_decision(result, "cancel", "requote")


@pytest.mark.parametrize(("filled", "baseline", "days", "clock", "action", "code", "quantity"), [
    (0, 0, 3, OPEN, "place", "passive", 4),
    (10, 0, 1, OPEN, "wait", "ahead", None),
    (9, 0, 1, OPEN, "place", "passive", 10),
    (49, 14, 3, at(15, 18, 59), "place", "passive", 1),  # ceil(106 / 3) = 36, 오늘 체결 35주.
    (50, 14, 3, LATE, "wait", "day_done", None),
    (118, 117, 0, LATE, "place", "passive", 1),  # 남은 거래일 분모 하한은 1.
    (119, 0, 1, at(15, 18, 59, day=FRIDAY), "place", "passive", 1),
])
def test_daily_schedule(filled, baseline, days, clock, action, code, quantity):
    result = decision(now=clock, algo={"filled_quantity": filled, "day_start_filled": baseline}, days_left=days)
    assert_decision(result, action, code, 10000 if quantity else None, quantity)


@pytest.mark.parametrize(("jitter", "seconds"), [(0, 30), (0.5, 60), (0.75, 75)])
def test_gap_boundary(jitter, seconds):
    last = OPEN - timedelta(seconds=seconds, microseconds=-1)
    assert_decision(decision(jitter=jitter, algo={"last_action_at": last}), "wait", "gap")
    last -= timedelta(microseconds=1)
    assert_decision(decision(jitter=jitter, algo={"last_action_at": last}), "place", "passive", 10000, 10)


@pytest.mark.parametrize(("side", "quote", "vi", "near"), [
    ("buy", 9950, 10000, True), ("buy", 9940, 10000, False),
    ("sell", 20100, 20000, True), ("sell", 20150, 20000, False),
])
def test_vi_guard_includes_exact_buffer_edge(side, quote, vi, near):
    if side == "buy":
        market, passive = {"asks": [[quote, 10]], "bids": [[9930, 10]], "vi_up": vi}, 9930
    else:
        market, passive = {"bids": [[quote, 10]], "asks": [[20200, 10]], "upper": 25000, "vi_down": vi}, 20200
    result = decision(side=side, market=market)
    if near:
        assert_decision(result, "wait", "near_vi")
    else:
        assert_decision(result, "place", "passive", passive, 10)


@pytest.mark.parametrize(("volume", "pct", "code", "quantity"), [
    (None, 5, "participation", None), (0, 5, "participation", None), (79, 5, "participation", None),
    (80, 5, "passive", 1), (120, 5, "passive", 3), (None, 0, "passive", 9),
    (125, 5.6, "passive", 4),
])
def test_participation_caps_new_quantity_after_today_fills(volume, pct, code, quantity):
    result = decision(now=LATE, algo={"filled_quantity": 23, "day_start_filled": 20, "max_participation_pct": pct},
                      market={"volume": volume})
    assert_decision(result, "place" if quantity else "wait", code, 10000 if quantity else None, quantity)


@pytest.mark.parametrize(("side", "cross", "passive", "quantity"), [
    ("buy", 10010, 10000, 3), ("sell", 10000, 10010, 4),
])
def test_crossing_requires_falling_behind_and_respects_level_one_size(side, cross, passive, quantity):
    edge = OPEN + timedelta(minutes=30, seconds=45)  # 1/12 of the regular window.
    assert_decision(decision(now=edge, side=side, speed="normal", limit=cross), "place", "passive", passive, 10)
    after = edge + timedelta(microseconds=1)
    assert_decision(decision(now=after, side=side, speed="normal", limit=cross), "place", "cross", cross, quantity)
    assert_decision(decision(now=after, side=side, speed="patient", limit=cross), "place", "passive", passive, 10)
    assert_decision(decision(now=LATE, side=side, speed="normal", limit=passive), "place", "passive", passive, 10)


@pytest.mark.parametrize(("side", "market"), [("buy", {"asks": [[10010, 0]]}), ("sell", {"bids": [[10000, 0]]})])
def test_empty_opposing_size_never_places_zero_shares(side, market):
    assert_decision(decision(now=LATE, side=side, speed="normal", market=market), "wait", "no_book")


@pytest.mark.parametrize(("side", "limit", "vwap"), [
    ("buy", 6990, None), ("sell", 13010, None), ("buy", 10100, 6999.9), ("sell", 9900, 13000.1),
])
def test_limit_out_of_daily_range_includes_vwap_reason_if_binding(side, limit, vwap):
    result = decision(side=side, limit=limit, market={"vwap": vwap})
    assert_decision(result, "wait", "limit_out_of_range")
    assert ("VWAP" in result["reason"]) is (vwap is not None)


@pytest.mark.parametrize(("side", "price"), [("buy", 10000), ("sell", 10010)])
@pytest.mark.parametrize("affordable", [0, 1, 2])
def test_amount_cap_accounts_for_prior_fills_and_floors_quantity(side, price, affordable):
    filled = 0.01
    max_amount = price * (affordable + 1)  # 0.01원 차이로 다음 1주에는 부족하다.
    result = decision(now=LATE, side=side, algo={"filled_amount": filled, "max_amount": max_amount})
    if affordable == 0:
        assert_decision(result, "wait", "amount_cap")
    else:
        assert_decision(result, "place", "passive", price, affordable)


def test_amount_cap_uses_cross_price_after_participation_and_quote_size():
    result = decision(now=LATE, speed="normal", algo={"max_participation_pct": 5, "max_amount": 20000},
                      market={"volume": 80})
    assert_decision(result, "place", "cross", 10010, 1)


@pytest.mark.parametrize(("quantity", "amount", "target", "avg", "pct"), [
    (0, 0, 12, None, 0.0), (2, 20010.0, 12, 10005.0, 16.7), (3, 30000.0, 3, 10000.0, 100.0),
])
def test_progress(quantity, amount, target, avg, pct):
    assert rules.progress({"filled_quantity": quantity, "filled_amount": amount, "target_quantity": target}) == {
        "avg_fill_price": avg, "progress_pct": pct,
    }
