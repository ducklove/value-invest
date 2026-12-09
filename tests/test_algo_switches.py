"""교체 매매 실행기·저장소·REST API: 생성 검증, 연습 모드, 실주문 연동·고정, 일시정지, 중단, 완료·만료, API 키."""

from datetime import timezone
from unittest.mock import AsyncMock, patch

import httpx
from test_algo_orders import TEN, AlgoBase, AlgoFake, at
from test_stock_orders import execution, rest_book

from core.app_factory import create_app
from repositories import algo_orders as algo_repo
from repositories import algo_switches as switch_repo
from repositories import broker_orders as ledger
from repositories import order_api_keys
from repositories.broker_secrets import BrokerError
from routes import broker_orders as order_routes
from services.brokers import algo_orders, algo_switches, namuh, namuh_orders, stock_orders

SAMSUNG_PAIR = {
    "pair_kind": "pref_spread",
    "pair_id": "samsung",
    "common": {"code": "005930", "name": "삼성전자"},
    "preferred": {"code": "005935", "name": "삼성전자우"},
}
SK_PAIR = {
    "pair_kind": "holding_nav",
    "pair_id": "sk",
    "holding": {"code": "034730", "name": "SK"},
    "subsidiary": {"code": "000660", "name": "SK하이닉스", "shares": 146_100_000.0},
    "meta": {
        "pair_id": "sk", "total_shares": 72_000_000.0, "treasury_shares": 2_000_000.0,
        "subsidiaries": [{"code": "000660", "name": "SK하이닉스", "shares": 146_100_000.0}],
    },
}


class SwitchFake(AlgoFake):
    """종목별 호가·매도가능수량·매수가능현금을 따로 유지하는 NH 가짜 클라이언트."""

    def __init__(self):
        super().__init__()
        self.books = {
            "005930": {**rest_book("005930", 90000), "iem_nm": "*삼성전자", "stck_mxpr": 117000, "stck_llam": 63000,
                       "wghn_avrg_prc": 90000, "acml_vol": 1_000_000},
            "005935": {**rest_book("005935", 70000), "iem_nm": "*삼성전자우", "stck_mxpr": 91000, "stck_llam": 49000,
                       "wghn_avrg_prc": 70000, "acml_vol": 1_000_000},
            "034730": {**rest_book("034730", 80000), "iem_nm": "*SK", "stck_mxpr": 104000, "stck_llam": 56000,
                       "wghn_avrg_prc": 80000, "acml_vol": 1_000_000},
            "000660": {**rest_book("000660", 200000), "iem_nm": "*SK하이닉스", "stck_mxpr": 260000, "stck_llam": 140000,
                       "wghn_avrg_prc": 200000, "acml_vol": 1_000_000},
        }
        self.sellable = {"005930": 100.0, "005935": 100.0, "034730": 50.0, "000660": 50.0}
        self.buyable_qty = 1000
        self.buyable_amt = 100_000_000
        self.nxt = set(self.books)
        self.capacity_calls = []

    def set_price(self, code, price, *, vwap=None):
        base = {**rest_book(code, price), "iem_nm": self.books[code]["iem_nm"],
                "stck_mxpr": int(price * 1.3), "stck_llam": int(price * 0.7),
                "wghn_avrg_prc": price if vwap is None else vwap, "acml_vol": 1_000_000}
        self.books[code] = base

    async def pages(self, user, cid, path, body, environment="live", *, until=None):
        if path == stock_orders.BOOK:
            self.quotes.append((body["market_cd"], body["iem_cd"]))
            raw = self.books.get(body["iem_cd"], self.book)
            return [{"Output_0": {**raw, "iem_cd": body["iem_cd"], "market_status": "1"}}]
        if path == stock_orders.SELLABLE:
            self.capacity_calls.append(("sell", body.get("iem_cd")))
            qty = self.sellable.get(body.get("iem_cd"), 0.0)
            return [{"Output_0": {"sll_pbl_qty": qty, "bnc_qty": qty}}]
        if path == stock_orders.BUYABLE:
            self.capacity_calls.append(("buy", body.get("iem_cd")))
            return [{"Output_0": {"csh_orr_pbl_qty": self.buyable_qty, "csh_orr_pbl_amt": self.buyable_amt}}]
        return await super().pages(user, cid, path, body, environment, until=until)

    async def submit(self, user, cid, environment, path, body):
        if path == namuh_orders.STOCK_CANCEL:
            return await super().submit(user, cid, environment, path, body)
        result = await super(AlgoFake, self).submit(user, cid, environment, path, body)
        number = result["children"][0] if self.child_rows and result["children"] else result["order_no"]
        self.executions.append({
            **execution(int(number), code=body["iem_cd"], qty=body["orr_qty"], price=float(body["orr_pr"]),
                        side="현금매수" if path == namuh_orders.STOCK_BUY else "현금매도"),
            "rmt_mkt_cd": body["rmt_mkt_cd"],
        })
        return result

    def fill_code(self, code, quantity=None, *, price=None):
        row = next(r for r in reversed(self.executions) if r["iem_cd"] == code and r["ny_cns_qty"] > 0)
        qty = row["ny_cns_qty"] if quantity is None else quantity
        row["tot_cns_qty"] += qty
        row["ny_cns_qty"] -= qty
        row["cns_avg_uit_pr"] = row["orr_pr"] if price is None else price


class SwitchBase(AlgoBase):
    async def seed(self):
        await super().seed()
        self.fake = SwitchFake()
        namuh.pages.side_effect = self.fake.pages
        namuh_orders.submit.side_effect = self.fake.submit
        self.pairs = [SAMSUNG_PAIR]
        self.pair_inputs_override = None
        self.band_map = {
            ("samsung", "common"): {"metric": "괴리율", "unit": "%", "low": 17.2, "p20": 19.8, "p50": 21.9, "p80": 24.1,
                                    "high": 27.5, "current": 22.22, "current_pct": 61, "days": 250, "default_param": 24.1},
            ("samsung", "preferred"): {"metric": "괴리율", "unit": "%", "low": 17.2, "p20": 19.8, "p50": 21.9, "p80": 24.1,
                                       "high": 27.5, "current": 22.22, "current_pct": 61, "days": 250, "default_param": 19.8},
        }
        extra = [
            patch.object(algo_switches.refs, "switch_pairs", AsyncMock(side_effect=self._switch_pairs), create=True),
            patch.object(algo_switches.refs, "pair_inputs", AsyncMock(side_effect=self._pair_inputs), create=True),
            patch.object(algo_switches.refs, "pair_band", AsyncMock(side_effect=self._pair_band), create=True),
            patch.object(algo_switches, "now_kst", lambda: TEN),
            patch.object(algo_switches.channels, "dispatch", AsyncMock(return_value=1)),
        ]
        for patcher in extra:
            patcher.start()
            self.addCleanup(patcher.stop)

    async def _switch_pairs(self, user, account_id, code):
        return [p for p in self.pairs if code in {
            (p.get("common") or {}).get("code"),
            (p.get("preferred") or {}).get("code"),
            (p.get("holding") or {}).get("code"),
            (p.get("subsidiary") or {}).get("code"),
        }]

    async def _pair_inputs(self, user, account_id, pair):
        if self.pair_inputs_override is not None:
            return dict(self.pair_inputs_override)
        if pair["pair_kind"] == "pref_spread":
            c = float(self.fake.books[pair["common"]["code"]]["stck_prpr"])
            p = float(self.fake.books[pair["preferred"]["code"]]["stck_prpr"])
            return {"live": True, "error": None, "common_price": c, "preferred_price": p,
                    "metric": round((c - p) / c * 100, 2)}
        h = float(self.fake.books[pair["holding"]["code"]]["stck_prpr"])
        s = float(self.fake.books[pair["subsidiary"]["code"]]["stck_prpr"])
        k = float(pair["subsidiary"]["shares"])
        n = 70_000_000.0
        others = 1.2e12
        nav = (others + s * k) / n
        return {"live": True, "error": None, "holding_price": h, "sub_price": s, "sub_shares": k,
                "others_value": others, "float_shares": n, "nav": nav,
                "weight_pct": round(s * k / (others + s * k) * 100, 1), "metric": round(h / nav * 100, 1), "inputs": []}

    async def _pair_band(self, pair, sell_role, current):
        return self.band_map.get((pair["pair_id"], sell_role))

    def switch_request(self, **changes):
        return {
            "pair_kind": "pref_spread", "sell_code": "005930", "buy_code": "005935",
            "quantity": 12, "days": 1, "param": 22.0, "speed": "patient",
            "dry_run": False, "environment": "live", "client_order_id": None, **changes,
        }

    async def create_switch(self, **changes):
        return await algo_switches.create("u1", self.aid, self.switch_request(**changes))

    async def step_switch(self, switch, when=TEN):
        stock_orders._executions.clear()
        stamp = lambda: when.astimezone(timezone.utc).isoformat(timespec="seconds")  # noqa: E731
        with patch.object(stock_orders, "now_kst", lambda: when), \
                patch.object(algo_orders, "now_kst", lambda: when), \
                patch.object(algo_switches, "now_kst", lambda: when), \
                patch.object(ledger, "_now", stamp), \
                patch.object(algo_repo, "_now", stamp), \
                patch.object(switch_repo, "_now", stamp):
            return await algo_switches.step("u1", switch["switch_id"], now=when)


class SwitchOptionsAndCreateTests(SwitchBase):
    async def test_options_cover_both_directions_with_contract_limits_and_no_capacity_calls(self):
        opts = await algo_switches.options("u1", self.aid, "005930")
        self.assertEqual((opts["code"], opts["name"]), ("005930", "삼성전자"))
        self.assertEqual(self.fake.capacity_calls, [])
        self.assertEqual(len(opts["candidates"]), 2)
        first, second = opts["candidates"]
        # 본주(005930)를 파는 방향이 먼저 온다
        self.assertEqual((first["sell_role"], first["buy_role"], first["default_param"]), ("common", "preferred", 24.1))
        self.assertEqual(first["limits"], {"sell": 92300, "buy": 68300})
        self.assertEqual(first["inputs"], {"common_price": 90000.0, "preferred_price": 70000.0})
        self.assertEqual(first["label"], "삼성전자 팔고 삼성전자우 사기")
        self.assertEqual(first["param_label"], "괴리율(%) 이상일 때 교체")
        self.assertTrue(first["available"])
        self.assertEqual((second["sell_role"], second["buy_role"], second["default_param"]), ("preferred", "common", 19.8))
        self.assertEqual(opts["defaults"]["sell_cost_rate"], 0.003)

    async def test_options_reports_unavailable_inputs_and_holding_weight(self):
        self.pairs = [SK_PAIR]
        self.band_map[("sk", "holding")] = {"metric": "지분가치 대비 가격", "unit": "%", "low": 40.0, "p20": 45.0, "p50": 55.0,
                                            "p80": 65.0, "high": 80.0, "current": 57.1, "current_pct": 60, "days": 250,
                                            "default_param": 65.0}
        opts = await algo_switches.options("u1", self.aid, "034730")
        self.assertIsNotNone(opts["candidates"][0]["weight_pct"])
        self.assertTrue(opts["candidates"][0]["available"])

        self.pair_inputs_override = {"live": False, "error": "자회사 장중 시세 없음"}
        unavail = await algo_switches.options("u1", self.aid, "034730")
        self.assertFalse(unavail["candidates"][0]["available"])
        self.assertEqual(unavail["candidates"][0]["limits"], {"sell": None, "buy": None})
        self.assertIn("자회사", unavail["candidates"][0]["error"])

    async def test_create_validation_replay_and_buy_estimate(self):
        with self.assertRaisesRegex(BrokerError, "짝과 방향"):
            await self.create_switch(buy_code="000660")
        with self.assertRaisesRegex(BrokerError, "매도 가능 수량"):
            await self.create_switch(quantity=101)  # sellable=100
        with self.assertRaisesRegex(BrokerError, "투자 환경"):
            await self.create_switch(environment="mock")
        with self.assertRaisesRegex(BrokerError, "기간"):
            await self.create_switch(days=2)
        with self.assertRaisesRegex(BrokerError, "허용 범위"):
            await self.create_switch(param=100)

        first = await self.create_switch(quantity=10, client_order_id="sw-1")
        self.assertEqual((first["state"], first["sell_role"], first["buy_role"]), ("active", "common", "preferred"))
        self.assertEqual(first["label"], "삼성전자 → 삼성전자우")
        # 매수 추정 수량: floor(10 * 90000 * 0.997 / 70000) = 12
        self.assertEqual(first["buy"]["target_quantity"], 12)
        self.assertEqual(first["sell"]["target_quantity"], 10)
        self.assertTrue(first["sell"]["vwap_guard"] and first["buy"]["vwap_guard"])

        again = await self.create_switch(quantity=10, client_order_id="sw-1")
        self.assertEqual((again["switch_id"], again["replayed"]), (first["switch_id"], True))

        # 3단계(텔레그램 제안) 인터페이스: source="telegram" 저장·공개 및 client_order_id 멱등 재생
        tg = await algo_switches.create("u1", self.aid, self.switch_request(quantity=5, client_order_id="tg-1"),
                                        source="telegram")
        self.assertEqual((tg["source"], tg["sell"]["source"], tg["buy"]["source"]), ("telegram", "telegram", "telegram"))
        tg_replay = await algo_switches.create("u1", self.aid, self.switch_request(quantity=5, client_order_id="tg-1"),
                                               source="telegram")
        self.assertEqual((tg_replay["switch_id"], tg_replay["replayed"], tg_replay["source"]),
                         (tg["switch_id"], True, "telegram"))


class SwitchExecutionTests(SwitchBase):
    async def test_dry_run_records_events_on_both_legs_and_buy_follows_sell(self):
        # param=22.0, C=90000, P=70000 → sell_limit=ceil(70000/0.78)=89800, buy_limit=floor(90000*0.78)=70200
        sw = await self.create_switch(quantity=12, dry_run=True, param=22.0)
        decisions = await self.step_switch(sw)
        self.assertEqual(decisions["sell"]["action"], "place")
        self.assertEqual(decisions["buy"]["action"], "place")
        self.assertEqual(self.sent(), [])  # 연습 모드는 실제 주문을 보내지 않는다

        detail = await algo_switches.detail("u1", sw["switch_id"])
        dry_legs = {e["leg"] for e in detail["events"] if e["kind"] == "dry_run"}
        self.assertEqual(dry_legs, {"sell", "buy"})
        # 매도 1주(90,100원) → 매수 여력 90,100*0.997=89,829.7 → 70,000원 1주 매수
        buy_ev = next(e for e in detail["events"] if e["kind"] == "dry_run" and e["leg"] == "buy")
        self.assertEqual((buy_ev["price"], buy_ev["quantity"]), (70000, 1))

    async def test_live_sell_fill_triggers_buy_with_proceeds_cap_and_sold_avg_lock(self):
        # 1) 매도 1주 주문 (90,100원)
        sw = await self.create_switch(quantity=12, param=22.0, dry_run=False)
        await self.step_switch(sw, at(10, 0))
        self.assertEqual(len(self.sent()), 1)
        self.assertEqual(self.sent()[0]["iem_cd"], "005930")
        sell_price = self.sent()[0]["orr_pr"]  # 90100

        # 2) 매도 체결 후 본주 현재가가 96,000원으로 상승해도 매수 한도는 매도 평균가(90,100)로 고정된다!
        #    live 기준이면 96000*0.78 = 74880 → 74800이지만, sold_avg=90100 기준이면 90100*0.78 = 70278 → 70200.
        self.fake.fill_code("005930")
        self.fake.set_price("005930", 96000)
        self.fake.set_price("005935", 71000, vwap=71000)  # 매수 1호가 71000 > 한도 70200 → 주문가는 반드시 70200 이하!
        decisions = await self.step_switch(sw, at(10, 2))

        # 미매칭(90100*0.997=89829.7 >= 71000)이므로 매도 다리는 switch_gap 대기
        self.assertEqual((decisions["sell"]["action"], decisions["sell"]["code"]), ("wait", "switch_gap"))
        # 매수 다리는 매도 평균가 고정 한도(70200) 이하, 순매도금 // 70200 = 1주 주문
        self.assertEqual(decisions["buy"]["action"], "place")
        buy_orders = [b for b in self.sent() if b["iem_cd"] == "005935"]
        self.assertEqual(len(buy_orders), 1)
        self.assertEqual(buy_orders[0]["orr_pr"], 70200)
        self.assertEqual(buy_orders[0]["orr_qty"], 1)
        self.assertLessEqual(buy_orders[0]["orr_pr"] * buy_orders[0]["orr_qty"], sell_price * 0.997)

    async def test_sell_is_held_while_unmatched_exceeds_one_buy_share(self):
        # 매수 다리가 VWAP/한도 범위 밖으로 못 사면 미매칭이 남아 매도 다리가 계속 쉰다.
        sw = await self.create_switch(quantity=24, param=22.0, dry_run=False)
        await self.step_switch(sw, at(10, 0))
        self.fake.fill_code("005930")  # 2주 * 90100 = 180,200 → net = 179,659.4

        # 우선주 하한가가 75,000이고 매수 한도는 70,200 → 매수 주문 불가(limit_out_of_range)
        self.fake.books["005935"]["stck_llam"] = 75000
        d1 = await self.step_switch(sw, at(10, 2))
        self.assertEqual((d1["sell"]["action"], d1["sell"]["code"]), ("wait", "switch_gap"))
        self.assertEqual((d1["buy"]["action"], d1["buy"]["code"]), ("wait", "limit_out_of_range"))
        self.assertEqual(len(self.sent()), 1)  # 추가 매도 없음!

    async def test_unknown_outcome_pauses_whole_switch_with_single_telegram(self):
        sw = await self.create_switch(quantity=12, param=22.0, dry_run=False)
        self.fake.plan = [namuh_orders.OrderOutcomeUnknown("응답 없음")]
        await self.step_switch(sw, at(10, 0))

        detail = await algo_switches.detail("u1", sw["switch_id"])
        self.assertEqual(detail["state"], "paused")
        self.assertEqual(detail["sell"]["state"], "paused")
        self.assertEqual(detail["buy"]["state"], "paused")
        # 교체 단위 텔레그램만 정확히 1회 발송(다리별 algo: 알림 없음)
        self.assertEqual(algo_switches.channels.dispatch.await_count, 1)
        kwargs = algo_switches.channels.dispatch.await_args.kwargs
        self.assertTrue(kwargs["dedupe_key"].startswith(f"switch:{sw['switch_id']}:paused:"))
        self.assertEqual(kwargs["stock_code"], "005930")

        # 미확인 주문이 대사되기 전에는 재개 거부
        with patch.object(stock_orders, "now_kst", lambda: at(10, 5)), \
                patch.object(algo_switches, "now_kst", lambda: at(10, 5)):
            with self.assertRaises(algo_orders.AlgoStateError):
                await algo_switches.resume("u1", sw["switch_id"])

    async def test_stop_cancels_working_orders_on_both_legs(self):
        sw = await self.create_switch(quantity=24, param=22.0, dry_run=False)
        # 1) 첫 매도 2주 체결 → buy 2주 걸림(140,000), 남은 unmatched=39,659 < 70,000 → 매도 hold 해제
        await self.step_switch(sw, at(10, 0))
        self.fake.fill_code("005930")
        await self.step_switch(sw, at(10, 2))  # buy 주문 접수
        await self.step_switch(sw, at(10, 4))  # 두 번째 sell 주문 접수(두 다리 모두 걸린 주문 상태!)
        open_orders = [row for row in self.fake.executions if row["ny_cns_qty"] > 0]
        self.assertEqual({row["iem_cd"] for row in open_orders}, {"005930", "005935"})

        with patch.object(stock_orders, "now_kst", lambda: at(10, 5)), \
                patch.object(algo_orders, "now_kst", lambda: at(10, 5)), \
                patch.object(algo_switches, "now_kst", lambda: at(10, 5)):
            stopped = await algo_switches.stop("u1", sw["switch_id"])
        self.assertEqual(stopped["state"], "stopped")
        self.assertEqual((stopped["sell"]["state"], stopped["buy"]["state"]), ("stopped", "stopped"))
        cancels = [body for path, body in self.fake.orders if path == namuh_orders.STOCK_CANCEL]
        self.assertEqual(len(cancels), 2)
        self.assertTrue(all(row["ny_cns_qty"] == 0 for row in self.fake.executions))

    async def test_completion_when_sell_done_and_buy_funded_below_one_share(self):
        # 1주 매도(90,100원) → net=89,829.7 → 1주 매수(70,000원) → 잔여 19,829.7 < 70,000 → 완료!
        sw = await self.create_switch(quantity=1, param=22.0, dry_run=False)
        await self.step_switch(sw, at(10, 0))  # sell 1주 접수
        self.fake.fill_code("005930")
        await self.step_switch(sw, at(10, 2))  # sell 완료 + buy 1주 접수
        mid = await algo_switches.detail("u1", sw["switch_id"])
        self.assertEqual((mid["state"], mid["sell"]["state"], mid["buy"]["state"]), ("active", "completed", "active"))

        self.fake.fill_code("005935")
        await self.step_switch(sw, at(10, 4))  # buy 체결 정산 → 잔여 < 1주 → buy 완료 → 교체 완료
        done = await algo_switches.detail("u1", sw["switch_id"])
        self.assertEqual((done["state"], done["sell"]["state"], done["buy"]["state"]), ("completed", "completed", "completed"))
        self.assertEqual(done["realized_metric"], round((90100 - 70000) / 90100 * 100, 2))
        algo_switches.channels.dispatch.assert_awaited()
        self.assertEqual(algo_switches.channels.dispatch.await_args.kwargs["dedupe_key"], f"switch:{sw['switch_id']}:completed")

    async def test_expiry_reports_unmatched_amount(self):
        sw = await self.create_switch(quantity=12, param=22.0, dry_run=False)
        await self.step_switch(sw, at(10, 0))
        self.fake.fill_code("005930")  # 1주 체결(90,100) → net=89,829.7 미매칭
        # 장 마감 이후 만료 회차
        await self.step_switch(sw, at(15, 25))
        done = await algo_switches.detail("u1", sw["switch_id"])
        self.assertEqual(done["state"], "expired")
        self.assertAlmostEqual(done["unmatched_amount"], 90100 * 0.997, places=1)
        expired_event = next(e for e in done["events"] if e["kind"] == "expired" and "미매칭" in e["message"])
        self.assertIn("89,830원", expired_event["message"])
        text = algo_switches.channels.dispatch.await_args.args[1]
        self.assertIn("미매칭", text)
        self.assertIn("89,830원", text)

    async def test_pause_resume_keeps_completed_leg_and_go_live_updates_both_legs(self):
        sw = await self.create_switch(quantity=1, param=22.0, dry_run=True)
        live = await algo_switches.go_live("u1", sw["switch_id"])
        self.assertFalse(live["dry_run"] or live["sell"]["dry_run"] or live["buy"]["dry_run"])

        # sell 완료 후 buy만 active인 상태에서 pause → resume 하면 sell은 completed 유지
        await self.step_switch(sw, at(10, 0))
        self.fake.fill_code("005930")
        await self.step_switch(sw, at(10, 2))
        with patch.object(stock_orders, "now_kst", lambda: at(10, 3)), \
                patch.object(algo_orders, "now_kst", lambda: at(10, 3)), \
                patch.object(algo_switches, "now_kst", lambda: at(10, 3)):
            paused = await algo_switches.pause("u1", sw["switch_id"])
            self.assertEqual((paused["state"], paused["sell"]["state"], paused["buy"]["state"]),
                             ("paused", "completed", "paused"))
            resumed = await algo_switches.resume("u1", sw["switch_id"])
            self.assertEqual((resumed["state"], resumed["sell"]["state"], resumed["buy"]["state"]),
                             ("active", "completed", "active"))

    async def test_phase1_tick_drives_switches_and_excludes_legs_and_sends_one_daily_summary(self):
        sw = await self.create_switch(quantity=12, days=3, param=22.0, dry_run=True)
        # 1단계 runnable/list에는 다리가 포함되지 않는다
        self.assertEqual(await algo_repo.runnable(), [])
        self.assertEqual((await algo_orders.list_algos("u1", self.aid))["algos"], [])

        # 1단계 tick()이 교체 매매를 실행한다
        count = await algo_orders.tick(now=at(10, 0))
        self.assertEqual(count, 1)
        # 장 마감 뒤 하루 요약은 1회만 발송
        algo_switches.channels.dispatch.reset_mock()
        await algo_orders.tick(now=at(15, 25))
        await algo_orders.tick(now=at(15, 30))
        self.assertEqual(algo_switches.channels.dispatch.await_count, 1)
        self.assertEqual(algo_switches.channels.dispatch.await_args.kwargs["dedupe_key"],
                         f"switch:{sw['switch_id']}:summary:20261209")

    async def test_phase1_control_on_leg_raises_409(self):
        sw = await self.create_switch(quantity=12, dry_run=True)
        sell_id = sw["sell"]["algo_id"]
        for fn in (algo_orders.pause, algo_orders.resume, algo_orders.stop, algo_orders.go_live):
            with self.assertRaises(algo_orders.AlgoStateError) as ctx:
                await fn("u1", sell_id)
            self.assertEqual(ctx.exception.status_code, 409)
            self.assertIn("교체 매매의 다리는 교체 매매에서 제어합니다.", str(ctx.exception))

    async def test_buy_leg_unknown_outcome_pauses_whole_switch_once(self):
        sw = await self.create_switch(quantity=12, param=22.0, dry_run=False)
        await self.step_switch(sw, at(10, 0))
        self.fake.fill_code("005930")
        self.fake.plan = [namuh_orders.OrderOutcomeUnknown("매수 응답 없음")]
        await self.step_switch(sw, at(10, 2))
        det = await algo_switches.detail("u1", sw["switch_id"])
        self.assertEqual((det["state"], det["sell"]["state"], det["buy"]["state"]), ("paused", "paused", "paused"))
        self.assertEqual(algo_switches.channels.dispatch.await_count, 1)
        self.assertTrue(algo_switches.channels.dispatch.await_args.kwargs["dedupe_key"].startswith(f"switch:{sw['switch_id']}:paused:"))

    async def test_outside_hours_makes_no_quote_calls_and_unavailable_inputs_wait(self):
        sw = await self.create_switch(quantity=12, param=22.0, dry_run=False)
        before = len(self.fake.quotes)
        res = await self.step_switch(sw, at(8, 0))
        self.assertEqual((res["sell"]["action"], res["buy"]["action"]), ("wait", "wait"))
        self.assertEqual(len(self.fake.quotes), before)

        self.pair_inputs_override = {"live": False, "error": "시세 없음"}
        res2 = await self.step_switch(sw, at(10, 0))
        self.assertEqual((res2["sell"]["code"], res2["buy"]["code"]), ("no_reference", "no_reference"))
        self.assertEqual(self.sent(), [])

    async def test_holding_nav_switch_executes_and_sets_null_realized_metric(self):
        self.pairs = [SK_PAIR]
        sw = await self.create_switch(pair_kind="holding_nav", sell_code="034730", buy_code="000660",
                                      quantity=12, param=15.0, dry_run=False)
        await self.step_switch(sw, at(10, 0))
        self.assertEqual(len(self.sent()), 1)
        self.assertEqual(self.sent()[0]["iem_cd"], "034730")
        det = await algo_switches.detail("u1", sw["switch_id"])
        self.assertIsNone(det["realized_metric"])
        self.assertEqual(det["pair_kind"], "holding_nav")


class SwitchApiTests(SwitchBase):
    async def _client(self):
        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=create_app(), raise_app_exceptions=False),
            base_url="http://test",
        )

    async def test_routes_order_leg_409_phase1_exclusion_and_api_key_ownership(self):
        async with await self._client() as client:
            with patch("core.deps.get_current_user", AsyncMock(return_value={"google_sub": "u1"})):
                headers = {"X-Requested-With": "fetch"}

                # 경로 순서: /api/orders/algo/switch/options가 /{algo_id}에 삼켜지지 않아야 한다
                opts = await client.get("/api/orders/algo/switch/options",
                                        params={"account_id": self.aid, "code": "005930"})
                self.assertEqual(opts.status_code, 200, opts.text)
                self.assertEqual(len(opts.json()["candidates"]), 2)

                body = {**self.switch_request(), "account_id": self.aid}
                # 세션 요청은 environment 필수 (422)
                missing = await client.post("/api/orders/algo/switch", json={**body, "environment": None}, headers=headers)
                self.assertEqual(missing.status_code, 422)

                made = await client.post("/api/orders/algo/switch", json=body, headers=headers)
                self.assertEqual(made.status_code, 200, made.text)
                sw_data = made.json()
                sw_id = sw_data["switch_id"]
                sell_leg_id = sw_data["sell"]["algo_id"]

                # code 필터는 매도·매수 어느 다리든 매칭한다
                by_buy = await client.get("/api/orders/algo/switch", params={"account_id": self.aid, "code": "005935"})
                self.assertEqual([row["switch_id"] for row in by_buy.json()["switches"]], [sw_id])

                # 1단계 목록에는 다리가 나오지 않는다
                algos = await client.get("/api/orders/algo", params={"account_id": self.aid})
                self.assertEqual(algos.json()["algos"], [])

                # 1단계 다리 제어는 409
                leg_pause = await client.post(f"/api/orders/algo/{sell_leg_id}/pause", json={}, headers=headers)
                self.assertEqual(leg_pause.status_code, 409)
                self.assertIn("교체 매매에서 제어합니다", leg_pause.text)

                # 상세 + 일시정지 + 중단
                det = await client.get(f"/api/orders/algo/switch/{sw_id}")
                self.assertEqual(det.status_code, 200)
                self.assertIn("events", det.json())
                paused = await client.post(f"/api/orders/algo/switch/{sw_id}/pause", json={}, headers=headers)
                self.assertEqual(paused.status_code, 200)
                self.assertEqual(paused.json()["state"], "paused")

            # API 키 소유권 격리 및 주문당 금액 한도
            key = await order_api_keys.create("u1", self.aid, name="bot", max_order_amount=500_000, daily_order_limit=10)
            auth = {"Authorization": "Bearer " + key["key"]}
            hidden = await client.get(f"/api/orders/algo/switch/{sw_id}", headers=auth)
            self.assertEqual(hidden.status_code, 404)
            order_routes._key_calls.clear()
            hidden_act = await client.post(f"/api/orders/algo/switch/{sw_id}/resume", json={}, headers=auth)
            self.assertEqual(hidden_act.status_code, 404)

            # 12주 * 90,000 = 1,080,000 > 500,000 → 403
            key_body = {k: v for k, v in body.items() if k != "account_id"}
            order_routes._key_calls.clear()
            too_big = await client.post("/api/orders/algo/switch", json=key_body, headers=auth)
            self.assertEqual(too_big.status_code, 403)

            # 5주 * 90,000 = 450,000 <= 500,000 → 200
            order_routes._key_calls.clear()
            ok = await client.post("/api/orders/algo/switch", json={**key_body, "quantity": 5}, headers=auth)
            self.assertEqual(ok.status_code, 200, ok.text)
            mine = await client.get("/api/orders/algo/switch", headers=auth)
            self.assertEqual([row["switch_id"] for row in mine.json()["switches"]], [ok.json()["switch_id"]])
