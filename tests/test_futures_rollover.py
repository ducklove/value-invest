"""NH 주식선물 롤오버: 마스터·가격 규칙, 주문 전 검증, 스프레드·개별 주문 흐름, 주문 원장."""

import asyncio
from datetime import datetime
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from _harness import TempDbMixin, seed_user
from pydantic import ValidationError

from domain import futures_rollover as rules
from domain.timeutil import KST
from repositories import account_holdings, accounts, brokers
from repositories import futures_rollovers as ledger
from repositories.broker_secrets import BrokerError
from routes import broker_accounts
from services.brokers import futures_rollover, namuh, namuh_orders


def record(code, name, underlying="000880", underlying_name="한화", market=b"1"):
    def pad(text, size):
        raw = text.encode("cp949")
        assert len(raw) <= size
        return raw.ljust(size, b" ")
    row = pad(code, 9) + pad(name, 30) + pad("ENG", 30) + pad(underlying, 6) + pad(underlying_name, 20) + market + b"\n"
    assert len(row) == 97
    return row


FUTURES = b"".join([
    record("KAC96C000", "한화       F 202612 (  10)"),
    record("KAC971000", "한화       F 202701 (  10)"),
    record("KAC972000", "한화       F 202702 (  10)"),
    # 권리조정으로 같은 결제월이 둘이면 그 결제월은 고르지 않는다.
    record("KAC973000", "한화       F 202703 (  10)"),
    record("KAC97X000", "한화       F 202703 (  10)"),
    record("KAGT6C000", "두산       F 202612 (  10)", "000150", "두산"),
    record("KAGT71000", "두산       F 202701 (  10)", "000150", "두산"),
    record("K1016C000", "코스피200   F 202612", "KOSPI2", "코스피200"),
])
SPREADS = b"".join([
    record("KDC96C71S", "한화       SP 2612-2701 (  10)"),
    record("KDC96C72S", "한화       SP 2612-2702 (  10)"),
    record("KDGT6C71S", "두산       SP 2612-2701 (  10)", "000150", "두산"),
])
NOW = datetime(2026, 12, 8, 10, 0, tzinfo=KST)


def quote(code, price, bid, ask, *, bid_size=10, ask_size=10, last="20261210", upper=None, lower=None, cncc="0"):
    return {"iem_cd": code.removeprefix("K"), "iem_nm": code + " (  10)", "prpr": price, "bidp1": bid, "askp1": ask,
            "bidp_rsqn1": bid_size, "askp_rsqn1": ask_size, "mxpr": upper if upper is not None else price * 1.3,
            "llam": lower if lower is not None else price * 0.7, "last_tr_date": last, "cncc_cls_code": cncc,
            "bsop_hour": "10:00:00", "dynmc_prc_lmt_yn": "N"}


def balance_row(code, name, qty, side="매도", lqd=None):
    return {"iem_cd": code, "iem_nm": name, "sby_dit_nm": side, "sby_dit_nm2": side, "bf_dd_ny_stl_qty": qty,
            "byn_cns_qty": 0, "sll_cns_qty": 0, "lqd_pbl_qty": qty if lqd is None else lqd, "avg_pr": 90000, "now_pr": 92200}


class FakeNH:
    """운영 응답 모양: 체결 1건당 한 행, 주문번호 역순, 페이지당 3행."""

    def __init__(self):
        self.balance = [balance_row("KAC96C000", "한화       F 202612 (  10)", 50),
                        balance_row("KAC971000", "한화       F 202701 (  10)", 100),
                        balance_row("KAGT6C000", "두산       F 202612 (  10)", 10)]
        self.quotes = {
            "KAC96C000": quote("KAC96C000", 92200, 92000, 92300),
            "KAC971000": quote("KAC971000", 91900, 92100, 92400, last="20270114"),
            "KAC972000": quote("KAC972000", 92500, 92300, 92700, last="20270210"),
            "KDC96C71S": quote("KDC96C71S", 300, -2800, 300, upper=9400, lower=-8400),
            "KAGT6C000": quote("KAGT6C000", 621000, 620000, 621000),
            "KAGT71000": quote("KAGT71000", 623000, 622000, 624000, last="20270114"),
            "KDGT6C71S": quote("KDGT6C71S", 3000, 2000, 3000, upper=64000, lower=-64000),
        }
        self.history, self.orders, self.plan = [], [], []
        self.next_no = 2400
        self.history_calls = 0
        self.clock = 101913000

    async def pages(self, user, cid, path, body, environment="live", *, until=None):
        if path == futures_rollover.BALANCE:
            return [{"Output_0": self.balance, "Output_1": {}}]
        if path == futures_rollover.QUOTE:
            return [{"Output_0": self.quotes[body["iem_cd"]]}]
        if path == futures_rollover.HISTORY:
            self.history_calls += 1
            rows = sorted(self.history, key=lambda row: -row["fno_orr_no"])
            pages = [{"Output_0": rows[i:i + 3]} for i in range(0, len(rows), 3)] or [{}]
            result = []
            for page in pages:
                result.append(page)
                if until and until(page):
                    break
            return result
        raise AssertionError(path)

    def add_rows(self, number, body, fills, remaining, parent=0):
        common = {"fno_orr_no": number, "fno_org_orr_no": parent, "frs_orr_cnd_dit_cd": body.get("frs_orr_cnd_dit_cd", "0"),
                  "sby_dit_cd": body.get("sby_dit_cd", "2"), "iem_cd": body["iem_cd"], "orr_qty": body["orr_qty"],
                  "orr_pr": float(body.get("orr_pr", 0)), "ny_cns_qty": remaining, "fno_rjt_rsn_cd": "0000",
                  "orr_rjt_rsn_cd_nm": "정상"}
        if not fills:
            self.history.append({**common, "frs_cns_qty": 0, "fno_cns_pr": 0.0, "cns_pcs_hur": ""})
        for qty, price in fills:
            if body["iem_cd"].endswith("S"):
                # 운영처럼 스프레드 체결 1건은 근월 → 원월 다리 행 두 개다. 응답은 시각 역순이다.
                legs = [(self.SPREAD_NEAR, self.tick()), (self.SPREAD_NEAR + price, self.tick())]
            else:
                legs = [(price, self.tick())]
            for leg_price, at in legs:
                self.history.insert(0, {**common, "frs_cns_qty": qty, "fno_cns_pr": float(leg_price), "cns_pcs_hur": at})

    SPREAD_NEAR = 92000

    def tick(self):
        self.clock += 1
        return str(self.clock)

    async def submit(self, user, cid, environment, path, body):
        self.orders.append((path, dict(body)))
        spec = self.plan.pop(0)
        if isinstance(spec, Exception):
            if spec.args and spec.args[-1] == "recorded":
                self.next_no += 1
                self.add_rows(self.next_no, body, [], 0)
            raise spec
        self.next_no += 1
        if path == namuh_orders.CANCEL:
            for row in self.history:
                if row["fno_orr_no"] == body["org_orr_no"]:
                    row["ny_cns_qty"] = 0
            self.add_rows(self.next_no, {**body, "orr_pr": 0}, [], 0, parent=body["org_orr_no"])
        else:
            self.add_rows(self.next_no, body, spec.get("fills", []), spec.get("remaining", 0))
        return {"order_no": str(self.next_no), "code": "00000", "message": "주문이 완료되었습니다."}


def test_master_parsing_targets_and_spread_codes():
    futures = rules.parse_master(FUTURES, spread=False)
    spreads = rules.parse_master(SPREADS, spread=True)
    assert "K1016C000" not in {row["code"] for row in futures}  # 주식선물 형식이 아닌 행
    assert [row["code"] for row in rules.targets(futures, "KAC96C000")] == ["KAC971000", "KAC972000"]
    near, far = rules.pair(futures, "KAC96C000", "KAC971000")
    assert rules.spread_code(spreads, near, far) == "KDC96C71S"
    assert spreads[0]["near_month"] == "202612" and spreads[0]["far_month"] == "202701"
    with pytest.raises(ValueError):
        rules.pair(futures, "KAC96C000", "KAGT71000")
    with pytest.raises(ValueError):
        rules.pair(futures, "KAC971000", "KAC96C000")
    with pytest.raises(ValueError):
        rules.parse_master(FUTURES[:-1], spread=False)


def test_quote_suggestions_compare_spread_book_with_legs():
    fake = FakeNH()
    near, far = (rules.normalize_quote(fake.quotes[code], code) for code in ("KAC96C000", "KAC971000"))
    spread = rules.normalize_quote(fake.quotes["KDC96C71S"], "KDC96C71S")
    assert spread["bid"] == -2800 and spread["lower"] == -8400
    short = rules.suggestions("short", near, far, spread)
    # 매도 포지션: 근월물 매수(매도호가 92,300) → 원월물 매도(매수호가 92,100) = −200. 스프레드 매수호가 −2,800보다 낫다.
    assert short["legs"] == {"close_price": 92300, "open_price": 92100, "spread": -200, "depth": 10}
    assert short["spread"]["price"] == -2800 and short["better"] == "legs"
    doosan = [rules.normalize_quote(fake.quotes[c], c) for c in ("KAGT6C000", "KAGT71000", "KDGT6C71S")]
    assert rules.suggestions("short", *doosan)["better"] == "spread"
    assert rules.suggestions("long", *doosan)["legs"]["spread"] == 4000
    empty = rules.normalize_quote({**fake.quotes["KAC971000"], "bidp_rsqn1": 0}, "KAC971000")
    assert empty["bid"] is None and rules.suggestions("short", near, empty, None)["legs"]["spread"] is None
    with pytest.raises(ValueError):
        rules.normalize_quote(fake.quotes["KAC96C000"], "KAC971000")


def test_session_and_price_guards():
    trading = {"trading_day": True}
    assert rules.session_error(NOW, last_trade_date=None, **trading) is None
    assert "접속매매" in rules.session_error(NOW.replace(hour=8, minute=59), last_trade_date=None, **trading)
    assert "15:35" in rules.session_error(NOW.replace(hour=15, minute=40), last_trade_date=None, **trading)
    assert "15:10" in rules.session_error(NOW.replace(day=10, hour=15, minute=15), last_trade_date="2026-12-10", **trading)
    assert "휴장" in rules.session_error(NOW, trading_day=False, last_trade_date=None)
    near = rules.normalize_quote(FakeNH().quotes["KAC96C000"], "KAC96C000")
    assert rules.price_error(92300, near, reference=92200, band_base=92200, label="근월물") is None
    assert "3%" in rules.price_error(96000, near, reference=92200, band_base=92200, label="근월물")
    assert "가격제한" in rules.price_error(200000, near, reference=92200, band_base=92200, label="근월물")
    auction = rules.normalize_quote({**FakeNH().quotes["KAC96C000"], "cncc_cls_code": "1"}, "KAC96C000")
    assert "동시호가" in rules.price_error(92300, auction, reference=92200, band_base=92200, label="근월물")
    assert rules.order_price(92300.0) == 92300 and isinstance(rules.order_price(92300.0), int)
    assert rules.order_price(-2800.0) == -2800


def test_summarize_states():
    def order(leg, qty, filled, state="final", condition="ioc", cancel=None):
        return {"leg": leg, "quantity": qty, "filled_qty": filled, "state": state, "condition": condition, "cancel_order_no": cancel}
    legs = {"mode": "legs", "requested_qty": 50}
    assert rules.summarize(legs, [order("close", 50, 30), order("open", 30, 20)])["status"] == "imbalanced"
    assert rules.summarize(legs, [order("close", 50, 30), order("open", 30, 20)])["deficit_qty"] == 10
    assert rules.summarize(legs, [order("close", 50, 50), order("open", 50, 50)])["status"] == "done"
    assert rules.summarize(legs, [order("close", 50, 0)])["status"] == "no_fill"
    assert rules.summarize(legs, [order("close", 50, 0, state="rejected")])["status"] == "failed"
    assert rules.summarize(legs, [order("close", 50, 0, state="unknown")])["status"] == "needs_check"
    spread = {"mode": "spread", "requested_qty": 10}
    assert rules.summarize(spread, [order("spread", 10, 4)])["status"] == "partial"
    assert rules.summarize(spread, [order("spread", 10, 4, state="pending", condition="day")])["working_qty"] == 6
    assert rules.summarize(spread, [order("spread", 10, 4, state="pending", condition="day", cancel="9")])["status"] == "needs_check"


def test_spread_fill_rows_are_paired_by_leg():
    # 운영 3654: SP 2612-2701 매도 1계약 −600 IOC. 다리별 두 행이 시각 역순으로 온다.
    common = {"fno_orr_no": 3654, "fno_org_orr_no": 0, "iem_cd": "KDC96C71S", "orr_qty": 1, "orr_pr": -600.0,
              "ny_cns_qty": 0, "fno_rjt_rsn_cd": "0000", "frs_cns_qty": 1}
    rows = [{**common, "fno_cns_pr": 91200.0, "cns_pcs_hur": "101913380"},
            {**common, "fno_cns_pr": 91800.0, "cns_pcs_hur": "101913379"}]
    state = futures_rollover._fill_state(rows, 3654, spread=True)
    assert (state["filled"], state["fill_price"], state["incomplete"]) == (1, -600.0, False)
    # 같은 행을 일반 선물처럼 더하면 2계약 @91,500이 된다(수정 전 오류).
    assert futures_rollover._fill_state(rows, 3654)["filled"] == 2
    # 다리 한쪽만 반영된 순간에는 확정하지 않는다.
    partial = futures_rollover._fill_state(rows[:1], 3654, spread=True)
    assert (partial["filled"], partial["fill_price"], partial["incomplete"]) == (0, None, True)
    # 여러 번 체결되면 체결별 스프레드를 수량 가중 평균한다.
    more = rows + [{**common, "frs_cns_qty": 2, "fno_cns_pr": 91700.0, "cns_pcs_hur": "101920001"},
                   {**common, "frs_cns_qty": 2, "fno_cns_pr": 91300.0, "cns_pcs_hur": "101920002"}]
    state = futures_rollover._fill_state(more, 3654, spread=True)
    assert (state["filled"], state["fill_price"]) == (3, (-600 + 2 * -400) / 3)


class FuturesRolloverTests(TempDbMixin):
    async def seed(self):
        await seed_user()
        await account_holdings.ensure("u1")
        self.aid = (await accounts.create_account("u1", name="NH 선물"))["account_id"]
        self.cid = await brokers.store_credential("u1", "test-rollover-key", "test-rollover-secret")
        await brokers.link_account("u1", self.aid, self.cid, "12345678901", "live", product="krfuture")
        self.fake = FakeNH()
        futures_rollover._account_locks.clear()
        futures_rollover._masters.set("rows", (rules.parse_master(FUTURES, spread=False), rules.parse_master(SPREADS, spread=True)))
        self.patchers = [patch.object(namuh, "pages", AsyncMock(side_effect=self.fake.pages)),
                         patch.object(namuh_orders, "submit", AsyncMock(side_effect=self.fake.submit)),
                         patch.object(futures_rollover, "now_kst", lambda: NOW),
                         patch.object(futures_rollover, "contract_terms",
                                      AsyncMock(return_value={"multiplier": 10.0, "expiry_date": "2026-12-10"}))]
        for patcher in self.patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

    def spread_request(self, **changes):
        return {"mode": "spread", "near_code": "KAC96C000", "far_code": "KAC971000", "side": "short", "quantity": 50,
                "environment": "live", "condition": "ioc", "spread_price": 100.0, "close_price": None, "open_price": None,
                **changes}

    def legs_request(self, **changes):
        return {"mode": "legs", "near_code": "KAC96C000", "far_code": "KAC971000", "side": "short", "quantity": 50,
                "environment": "live", "condition": "ioc", "spread_price": None, "close_price": 92300.0,
                "open_price": 92100.0, **changes}

    async def test_plan_lists_positions_with_targets_and_spreads(self):
        self.fake.balance.append(balance_row("K1016C000", "코스피200 F 202612", 1, side="매수"))
        result = await futures_rollover.plan("u1", self.aid)
        by_code = {row["code"]: row for row in result["positions"]}
        hanwha = by_code["KAC96C000"]
        self.assertEqual((hanwha["side"], hanwha["quantity"], hanwha["liquidatable"]), ("short", 50, 50))
        self.assertEqual([(t["code"], t["spread_code"], t["held_quantity"]) for t in hanwha["targets"]],
                         [("KAC971000", "KDC96C71S", -100), ("KAC972000", "KDC96C72S", 0)])
        self.assertFalse(by_code["K1016C000"]["supported"])
        self.assertEqual(result["environment"], "live")
        self.assertIsNone(result["session_error"])
        self.assertNotIn("12345678901", str(result))

    async def test_spread_ioc_rolls_in_one_order_and_sums_fill_rows(self):
        self.fake.plan.append({"fills": [(20, 100), (8, 100), (8, 100), (14, 100)]})
        result = await futures_rollover.execute("u1", self.aid, self.spread_request())
        path, body = self.fake.orders[0]
        self.assertEqual(path, namuh_orders.ORDER)
        self.assertEqual(body, {"act_no": "12345678901", "sby_dit_cd": "1", "iem_cd": "KDC96C71S", "orr_qty": 50,
                                "orr_pr": 100, "fno_nmn_pr_tp_cd": "L", "frs_orr_cnd_dit_cd": "1"})
        self.assertIsInstance(body["orr_pr"], int)
        self.assertEqual(len(self.fake.orders), 1)
        self.assertEqual((result["status"], result["rolled_qty"]), ("done", 50))
        self.assertEqual(result["orders"][0]["fill_price"], 100)
        self.assertNotIn("google_sub", result)

    async def test_legs_close_first_then_open_only_filled_and_continue_deficit(self):
        self.fake.plan += [{"fills": [(25, 92300), (5, 92300)]}, {"fills": [(20, 92100)]}]
        result = await futures_rollover.execute("u1", self.aid, self.legs_request())
        (close_path, close), (_, open_) = self.fake.orders
        self.assertEqual((close["sby_dit_cd"], close["iem_cd"], close["orr_qty"]), ("2", "KAC96C000", 50))
        self.assertEqual((open_["sby_dit_cd"], open_["iem_cd"], open_["orr_qty"]), ("1", "KAC971000", 30))
        self.assertEqual((result["status"], result["closed_qty"], result["opened_qty"], result["deficit_qty"]),
                         ("imbalanced", 30, 20, 10))
        with self.assertRaises(BrokerError):
            await futures_rollover.continue_rollover("u1", self.aid, result["rollover_id"], open_price=99000)
        self.fake.plan.append({"fills": [(10, 92000)]})
        result = await futures_rollover.continue_rollover("u1", self.aid, result["rollover_id"], open_price=92000)
        self.assertEqual(self.fake.orders[-1][1]["orr_qty"], 10)
        self.assertEqual((result["status"], result["rolled_qty"], result["deficit_qty"]), ("partial", 30, 0))

    async def test_close_without_fill_never_opens_far_month(self):
        self.fake.plan.append({"fills": []})
        result = await futures_rollover.execute("u1", self.aid, self.legs_request())
        self.assertEqual(len(self.fake.orders), 1)
        self.assertEqual(result["status"], "no_fill")

    async def test_unknown_close_outcome_stops_and_reconciles_from_history(self):
        self.fake.plan.append(namuh_orders.OrderOutcomeUnknown("응답 유실"))
        result = await futures_rollover.execute("u1", self.aid, self.legs_request())
        self.assertEqual(len(self.fake.orders), 1)
        self.assertEqual(result["status"], "needs_check")
        self.assertEqual(result["orders"][0]["state"], "unknown")
        # NH에 실제로 접수되어 있었다면 다시 확인할 때 주문번호를 연결한다. 원월물은 자동으로 보내지 않는다.
        self.fake.plan.append(namuh_orders.OrderOutcomeUnknown("응답 유실", "recorded"))
        second = await futures_rollover.execute("u1", self.aid, self.legs_request(quantity=10))
        self.assertEqual(second["orders"][0]["broker_order_no"], str(self.fake.next_no))
        self.assertEqual(len(self.fake.orders), 2)
        self.assertEqual(second["status"], "no_fill")

    async def test_guards_reject_before_any_order_or_ledger_row(self):
        cases = [
            (self.spread_request(quantity=51), "청산가능수량"),
            (self.spread_request(side="long"), "현재 잔고"),
            (self.spread_request(environment="mock"), "투자 환경"),
            (self.spread_request(spread_price=-2800.0), "3%"),
            (self.legs_request(close_price=99000.0), "근월물"),
            (self.spread_request(far_code="KAC972000", near_code="KAGT6C000"), "기초자산"),
        ]
        for request, message in cases:
            with self.subTest(message=message):
                with self.assertRaisesRegex(BrokerError, message):
                    await futures_rollover.execute("u1", self.aid, request)
        self.fake.balance[0]["lqd_pbl_qty"] = 20
        with self.assertRaisesRegex(BrokerError, "청산가능수량\\(20"):
            await futures_rollover.execute("u1", self.aid, self.spread_request(quantity=30))
        self.fake.balance[0]["lqd_pbl_qty"] = 50
        with patch.object(futures_rollover, "now_kst", lambda: NOW.replace(hour=15, minute=50)):
            with self.assertRaisesRegex(BrokerError, "접속매매"):
                await futures_rollover.execute("u1", self.aid, self.spread_request())
        self.fake.quotes["KDC96C71S"]["cncc_cls_code"] = "1"
        with self.assertRaisesRegex(BrokerError, "동시호가"):
            await futures_rollover.execute("u1", self.aid, self.spread_request())
        self.assertEqual(self.fake.orders, [])
        self.assertEqual(await ledger.recent("u1", self.aid), [])

    async def test_only_namuh_futures_accounts_and_one_run_at_a_time(self):
        other = (await accounts.create_account("u1", name="NH 주식"))["account_id"]
        cid = await brokers.store_credential("u1", "test-stock-key-1", "test-stock-secret-1")
        await brokers.link_account("u1", other, cid, "12345678902", "live", product="stocks")
        with self.assertRaisesRegex(BrokerError, "국내선물"):
            await futures_rollover.plan("u1", other)
        await seed_user("u2", "two@example.com")
        with self.assertRaises(BrokerError):
            await futures_rollover.plan("u2", self.aid)
        lock = futures_rollover._account_locks.setdefault(("u1", self.aid), asyncio.Lock())
        async with lock:
            with self.assertRaisesRegex(BrokerError, "처리하고 있습니다"):
                await futures_rollover.execute("u1", self.aid, self.spread_request())

    async def test_resting_spread_order_can_be_cancelled_and_follows_modifications(self):
        self.fake.plan.append({"fills": [(4, 200)], "remaining": 6})
        result = await futures_rollover.execute("u1", self.aid, self.spread_request(quantity=10, condition="day", spread_price=200.0))
        self.assertEqual(self.fake.orders[0][1]["frs_orr_cnd_dit_cd"], "0")
        self.assertEqual((result["status"], result["working_qty"]), ("working", 6))
        original = int(result["orders"][0]["broker_order_no"])
        # MTS에서 정정하면 후속 주문번호가 잔량·체결을 이어받는다.
        for row in self.fake.history:
            row["ny_cns_qty"] = 0
        self.fake.next_no += 1
        self.fake.add_rows(self.fake.next_no, {"iem_cd": "KDC96C71S", "orr_qty": 6, "orr_pr": 100}, [(2, 100)], 4, parent=original)
        self.fake.plan.append({})
        result = await futures_rollover.cancel_working("u1", self.aid, result["rollover_id"])
        cancel_path, cancel = self.fake.orders[-1]
        self.assertEqual((cancel_path, cancel["org_orr_no"], cancel["orr_qty"]), (namuh_orders.CANCEL, original + 1, 4))
        self.assertEqual((result["status"], result["rolled_qty"]), ("partial", 6))
        with self.assertRaisesRegex(BrokerError, "대기 주문"):
            await futures_rollover.cancel_working("u1", self.aid, result["rollover_id"])

    async def test_route_validation(self):
        with self.assertRaises(ValidationError):
            broker_accounts.RolloverRequest.model_validate({**self.legs_request(), "condition": "day"})
        with self.assertRaises(ValidationError):
            broker_accounts.RolloverRequest.model_validate({**self.spread_request(), "spread_price": None})
        with self.assertRaises(ValidationError):
            broker_accounts.RolloverRequest.model_validate({**self.spread_request(), "near_code": "005930"})
        with self.assertRaises(ValidationError):
            broker_accounts.RolloverRequest.model_validate({**self.spread_request(), "quantity": 1.5})
        self.fake.plan.append({"fills": [(50, 100)]})
        with patch.object(broker_accounts, "user_id", AsyncMock(return_value="u1")):
            payload = broker_accounts.RolloverRequest.model_validate(self.spread_request())
            result = await broker_accounts.rollover_execute(self.aid, None, payload)
        self.assertEqual(result["status"], "done")


class NamuhOrderSubmitTests(TempDbMixin):
    async def seed(self):
        await seed_user()
        self.cid = await brokers.store_credential("u1", "test-order-key", "test-order-secret")
        namuh._locks.clear()
        namuh._last_call.clear()

    async def send(self, respond, path=namuh_orders.ORDER):
        tokens = AsyncMock(side_effect=["old-token", "new-token"])
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            with patch.object(namuh_orders, "get_http_client", AsyncMock(return_value=client)), \
                 patch.object(namuh, "token", tokens), patch.object(namuh, "MIN_CALL_INTERVAL", 0):
                return await namuh_orders.submit("u1", self.cid, "live", path, {"act_no": "12345678901", "orr_qty": 1})

    async def test_accepts_only_with_order_number(self):
        seen = []

        def ok(request):
            seen.append(request)
            return httpx.Response(200, json={"rsp_cd": "00000", "rsp_msg": "정상처리", "Output_0": {"orr_no": 2417, "ost_pcs_rlt": 0}})
        self.assertEqual((await self.send(ok))["order_no"], "2417")
        self.assertEqual(seen[0].url.host, "api.nhplug.com")
        self.assertEqual(seen[0].url.path, "/krfuture/order/v1/day")
        with self.assertRaisesRegex(namuh_orders.OrderOutcomeUnknown, "주문번호가 없습니다"):
            await self.send(lambda request: httpx.Response(200, json={"rsp_cd": "40310", "rsp_msg": "증거금 부족 12345678901"}))
        with self.assertRaisesRegex(BrokerError, "거절") as caught:
            await self.send(lambda request: httpx.Response(400, json={"rsp_cd": "IGW00001", "rsp_msg": "형식 오류"}))
        self.assertNotIsInstance(caught.exception, namuh_orders.OrderOutcomeUnknown)
        self.assertEqual(namuh_orders.safe_message("계좌 12345678901 증거금 부족"), "계좌 ••• 증거금 부족")
        # 국내주식 주문은 시장 주문번호(mkt_orr_no)를 받아야 접수된 것이다.
        stock = lambda request: httpx.Response(200, json={"rsp_cd": "00000", "Output_0": {"mkt_orr_no": 31, "orr_no": 0}})  # noqa: E731
        self.assertEqual((await self.send(stock, path=namuh_orders.STOCK_BUY))["order_no"], "31")
        with self.assertRaises(namuh_orders.OrderOutcomeUnknown):
            await self.send(lambda request: httpx.Response(200, json={"rsp_cd": "00000", "Output_0": {"orr_no": 31}}),
                            path=namuh_orders.STOCK_SELL)

    async def test_lost_response_is_unknown_and_never_resent(self):
        calls = []

        def lost(request):
            calls.append(request)
            raise httpx.ReadTimeout("lost", request=request)
        with self.assertRaises(namuh_orders.OrderOutcomeUnknown):
            await self.send(lost)
        self.assertEqual(len(calls), 1)

        def refused(request):
            raise httpx.ConnectError("refused", request=request)
        with self.assertRaises(BrokerError) as caught:
            await self.send(refused)
        self.assertNotIsInstance(caught.exception, namuh_orders.OrderOutcomeUnknown)
        with self.assertRaisesRegex(namuh_orders.OrderOutcomeUnknown, "서버 오류"):
            await self.send(lambda request: httpx.Response(503))

    async def test_token_refresh_retry_and_path_allowlist(self):
        auth = []

        def respond(request):
            auth.append(request.headers["Authorization"])
            if len(auth) == 1:
                return httpx.Response(401)
            return httpx.Response(200, json={"Output_0": {"orr_no": "7"}})
        self.assertEqual((await self.send(respond))["order_no"], "7")
        self.assertEqual(auth, ["Bearer old-token", "Bearer new-token"])
        with self.assertRaisesRegex(BrokerError, "허용되지 않은"):
            await self.send(respond, path="/krstock/order/v1/creditBuy")
        self.assertNotIn("/krfuture/order/v1/day", namuh.READ_PATHS)
