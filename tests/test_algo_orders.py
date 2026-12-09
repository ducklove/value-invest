"""분할 주문 실행기: 생성 검증, 연습 모드, 자식 주문 정산(과매수 방지), 일시정지·중단, API 키 범위."""

from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import httpx
from test_stock_orders import FakeNH, StockOrderBase, execution

from core.app_factory import create_app
from domain.timeutil import KST
from repositories import algo_orders as repo
from repositories import broker_orders as ledger
from repositories import order_api_keys
from repositories.broker_secrets import BrokerError
from routes import broker_orders as order_routes
from services.brokers import algo_orders, namuh, namuh_orders, stock_orders

TEN = datetime(2026, 12, 9, 10, 0, tzinfo=KST)


def at(hour, minute, second=0, day=9):
    return datetime(2026, 12, day, hour, minute, second, tzinfo=KST)


class AlgoFake(FakeNH):
    """주문을 받으면 주문체결조회에 미체결 행을 만들고, 취소하면 잔량을 없앤다."""

    def __init__(self):
        super().__init__()
        self.book = {**self.book, "wghn_avrg_prc": 70500, "acml_vol": 1_000_000}
        self.child_rows = False  # True면 SOR 자주문번호로만 행을 만든다

    async def submit(self, user, cid, environment, path, body):
        if path == namuh_orders.STOCK_CANCEL:
            self.orders.append((path, dict(body)))
            for row in self.executions:
                if int(row["itg_orr_no"]) == int(body["org_mkt_orr_no"]):
                    row["can_qty"], row["ny_cns_qty"] = row["ny_cns_qty"], 0
            self.next_no += 1
            return {"order_no": str(self.next_no), "children": [], "code": "00000", "message": "취소"}
        result = await super().submit(user, cid, environment, path, body)
        number = result["children"][0] if self.child_rows and result["children"] else result["order_no"]
        self.executions.append({**execution(int(number), qty=body["orr_qty"], price=float(body["orr_pr"]),
                                            side="현금매수" if path == namuh_orders.STOCK_BUY else "현금매도"),
                                "rmt_mkt_cd": body["rmt_mkt_cd"]})
        return result

    async def pages(self, user, cid, path, body, environment="live", *, until=None):
        pages = await super().pages(user, cid, path, body, environment, until=until)
        if path == stock_orders.BOOK:
            pages[0]["Output_0"]["market_status"] = "1"  # 정규장
        return pages

    def fill(self, quantity=None):
        row = self.executions[-1]
        quantity = row["ny_cns_qty"] if quantity is None else quantity
        row["tot_cns_qty"] += quantity
        row["ny_cns_qty"] -= quantity
        row["cns_avg_uit_pr"] = row["orr_pr"]


class AlgoBase(StockOrderBase):
    async def seed(self):
        await super().seed()
        self.fake = AlgoFake()
        namuh.pages.side_effect = self.fake.pages
        namuh_orders.submit.side_effect = self.fake.submit
        self.refs = {"fixed": {}}
        extra = [patch.object(algo_orders.refs, "applicable", AsyncMock(side_effect=lambda *a: dict(self.refs))),
                 patch.object(algo_orders, "now_kst", lambda: TEN),
                 patch.object(algo_orders.channels, "dispatch", AsyncMock(return_value=1))]
        for patcher in extra:
            patcher.start()
            self.addCleanup(patcher.stop)
        algo_orders._locks.clear()
        algo_orders._errors.clear()
        algo_orders._cancelling.clear()
        algo_orders._settled_at.clear()

    def algo_request(self, **changes):
        return {"code": "005930", "side": "buy", "quantity": 100, "days": 1, "limit_kind": "fixed", "limit_param": 70500,
                "speed": "patient", "max_participation_pct": 5, "vwap_guard": True, "max_amount": None,
                "dry_run": False, "environment": "live", "client_order_id": None, **changes}

    async def create(self, **changes):
        return await algo_orders.create("u1", self.aid, self.algo_request(**changes))

    async def step(self, algo, when=TEN):
        stock_orders._executions.clear()
        stamp = lambda: when.astimezone(timezone.utc).isoformat(timespec="seconds")  # noqa: E731
        with patch.object(stock_orders, "now_kst", lambda: when), patch.object(ledger, "_now", stamp), \
                patch.object(repo, "_now", stamp):
            return await algo_orders.step("u1", algo["algo_id"], now=when)

    def sent(self):
        return [body for path, body in self.fake.orders if path in (namuh_orders.STOCK_BUY, namuh_orders.STOCK_SELL)]


class AlgoCreateTests(AlgoBase):
    async def test_create_sets_trading_day_window_and_defaults_to_dry_run(self):
        algo = await algo_orders.create("u1", self.aid, {k: v for k, v in self.algo_request(days=3).items() if k != "dry_run"})
        self.assertEqual((algo["state"], algo["dry_run"], algo["start_date"], algo["end_date"]), ("active", True, "20261209", "20261211"))
        self.assertEqual((algo["limit_price"], algo["stock_name"], algo["source"]), (70500, "삼성전자", "hub"))
        self.assertEqual(self.fake.orders, [])  # 만들 때는 주문을 보내지 않는다

    async def test_create_rejects_unavailable_kind_oversell_and_env_mismatch(self):
        with self.assertRaisesRegex(BrokerError, "쓸 수 없습니다"):
            await self.create(limit_kind="pref_spread", limit_param=20)
        with self.assertRaisesRegex(BrokerError, "매도 가능 수량"):
            await self.create(side="sell", quantity=8)  # 매도가능 7주
        with self.assertRaisesRegex(BrokerError, "투자 환경"):
            await self.create(environment="mock")
        with self.assertRaisesRegex(BrokerError, "기간"):
            await self.create(days=2)

    async def test_client_order_id_replays(self):
        first = await self.create(client_order_id="a-1")
        again = await self.create(client_order_id="a-1")
        self.assertEqual((again["algo_id"], again["replayed"]), (first["algo_id"], True))


class AlgoOptionsTests(AlgoBase):
    async def test_options_list_kinds_with_reference_band_and_limit(self):
        self.refs = {"fixed": {}, "pref_spread": {"pair_id": "samsung_elec", "pair_role": "common", "pair_code": "005930",
                                                  "pair_name": "삼성전자", "traded_role": "preferred"}}
        reference = {"value": 90000.0, "label": "삼성전자 현재가", "live": True, "pair_role": "common", "inputs": [], "error": None}
        band = {"metric": "괴리율", "unit": "%", "low": 17.0, "p20": 20.0, "p50": 22.0, "p80": 24.0, "high": 27.0,
                "current": 22.2, "current_pct": 55, "days": 250, "default_param": 24.0}
        with patch.object(algo_orders.refs, "reference", AsyncMock(return_value=reference)), \
                patch.object(algo_orders.refs, "band", AsyncMock(return_value=band)):
            options = await algo_orders.options("u1", self.aid, "005935", "buy")
        kinds = {row["kind"]: row for row in options["kinds"]}
        self.assertEqual(list(kinds), ["fixed", "pref_spread"])
        self.assertEqual((kinds["fixed"]["default_param"], kinds["fixed"]["limit_price"]), (70000.0, 70000))
        spread = kinds["pref_spread"]
        self.assertEqual((spread["limit_price"], spread["available"], spread["band"]["p80"]), (68400, True, 24.0))
        self.assertIn("이상일 때 매수", spread["param_label"])
        self.assertEqual(spread["reference"]["pair_role"], "common")
        self.assertEqual((options["start_date"], options["day_choices"]["3"], options["capacity"]["quantity"]),
                         ("20261209", "20261211", 12))
        self.assertTrue(options["defaults"]["dry_run"])

    async def test_unavailable_reference_is_reported_not_hidden(self):
        self.refs = {"fixed": {}, "holding_nav": {"pair_id": "x", "subsidiaries": []}}
        reference = {"value": None, "label": "주당 지분가치", "live": False, "error": "자회사 장중 시세를 확인하지 못했습니다: A"}
        with patch.object(algo_orders.refs, "reference", AsyncMock(return_value=reference)), \
                patch.object(algo_orders.refs, "band", AsyncMock(return_value=None)):
            options = await algo_orders.options("u1", self.aid, "005930", "buy")
        holding = next(row for row in options["kinds"] if row["kind"] == "holding_nav")
        self.assertEqual((holding["available"], holding["limit_price"]), (False, None))
        self.assertIn("자회사", holding["error"])


class AlgoRunTests(AlgoBase):
    async def test_dry_run_records_the_decision_without_sending(self):
        algo = await self.create(dry_run=True)
        decision = await self.step(algo)
        self.assertEqual(decision["action"], "place")
        self.assertEqual(self.sent(), [])
        events = await repo.events(algo["algo_id"])
        self.assertEqual(events[0]["kind"], "dry_run")
        self.assertLessEqual(events[0]["price"], 70500)
        await self.step(algo, at(10, 0, 20))  # 같은 결정은 5분 안에 다시 기록하지 않는다
        self.assertEqual(sum(1 for e in await repo.events(algo["algo_id"]) if e["kind"] == "dry_run"), 1)

    async def test_live_algo_places_one_child_waits_then_settles_fills(self):
        algo = await self.create()
        decision = await self.step(algo)
        self.assertEqual(decision["action"], "place")
        [body] = self.sent()
        self.assertLessEqual(body["orr_pr"], 70500)  # 한도 이하
        self.assertLessEqual(body["orr_pr"], 70000)  # 매수 1호가를 넘지 않는다(상대 호가를 긁지 않음)
        children = await repo.children("u1", algo["algo_id"])
        self.assertEqual(len(children), 1)
        self.assertEqual(children[0]["state"], "accepted")
        # 걸린 주문이 있으면 새 주문을 내지 않는다.
        await self.step(algo, at(10, 0, 30))
        self.assertEqual(len(self.sent()), 1)
        self.fake.fill()
        await self.step(algo, at(10, 1, 0))
        after = await algo_orders.detail("u1", algo["algo_id"])
        self.assertEqual(after["filled_quantity"], body["orr_qty"])
        self.assertEqual(after["avg_fill_price"], body["orr_pr"])
        self.assertIn("filled", [e["kind"] for e in after["events"]])
        # 정산이 끝나고 간격이 지나면 다음 조각을 낸다.
        await self.step(algo, at(10, 3, 0))
        self.assertEqual(len(self.sent()), 2)

    async def test_child_missing_from_nh_list_pauses_instead_of_assuming_zero(self):
        algo = await self.create()
        await self.step(algo)
        self.fake.executions.clear()  # NH 주문체결조회에서 사라짐
        await self.step(algo, at(10, 3, 0))
        after = await repo.get("u1", algo["algo_id"])
        self.assertEqual(after["state"], "paused")
        self.assertIn("찾지 못했습니다", after["pause_reason"])
        self.assertEqual(len(self.sent()), 1)
        algo_orders.channels.dispatch.assert_awaited()

    async def test_unreadable_execution_list_skips_the_tick(self):
        algo = await self.create()
        await self.step(algo)
        original = self.fake.pages

        async def failing(user, cid, path, body, environment="live", *, until=None):
            if path == stock_orders.EXECUTIONS:
                raise BrokerError("일시 오류")
            return await original(user, cid, path, body, environment, until=until)

        with patch("services.brokers.namuh.pages", AsyncMock(side_effect=failing)):
            decision = await self.step(algo, at(10, 5, 0))
        self.assertEqual(decision["code"], "no_orders")
        self.assertEqual(len(self.sent()), 1)  # 걸린 주문을 모르면 새 주문을 내지 않는다
        self.assertEqual((await repo.get("u1", algo["algo_id"]))["state"], "active")

    async def test_unknown_outcome_pauses_and_resume_waits_for_reconciliation(self):
        algo = await self.create()
        self.fake.plan = [namuh_orders.OrderOutcomeUnknown("응답 없음")]
        await self.step(algo)
        after = await repo.get("u1", algo["algo_id"])
        self.assertEqual(after["state"], "paused")
        with patch.object(stock_orders, "now_kst", lambda: at(10, 5)):
            with self.assertRaises(algo_orders.AlgoStateError):
                await algo_orders.resume("u1", algo["algo_id"])

    async def test_sor_parent_and_child_rows_count_fills_once(self):
        algo = await self.create()
        await self.step(algo)
        parent = self.fake.executions[-1]
        child_no = str(9000 + int(parent["itg_orr_no"]))
        self.fake.fill(3)
        self.fake.executions.append({**parent, "itg_orr_no": int(child_no)})
        await self.step(algo, at(10, 1))
        self.assertEqual((await repo.get("u1", algo["algo_id"]))["filled_quantity"], 3)

    async def test_sor_child_row_linked_to_parent_still_counts(self):
        algo = await self.create()
        await self.step(algo)
        parent = self.fake.executions[-1]
        child = {**parent, "itg_orr_no": 9000 + int(parent["itg_orr_no"]), "org_itg_orr_no": parent["itg_orr_no"],
                 "tot_cns_qty": 2, "ny_cns_qty": parent["orr_qty"] - 2}
        self.fake.executions.append(child)
        await self.step(algo, at(10, 1))
        self.assertEqual((await repo.get("u1", algo["algo_id"]))["filled_quantity"], 2)

    async def test_fill_listed_under_sor_child_number_is_settled(self):
        self.fake.child_rows = True
        algo = await self.create()
        await self.step(algo)
        self.fake.fill()
        await self.step(algo, at(10, 1))
        after = await repo.get("u1", algo["algo_id"])
        self.assertEqual((after["state"], after["filled_quantity"]), ("active", self.sent()[0]["orr_qty"]))

    async def test_stop_cancels_the_working_order(self):
        algo = await self.create()
        await self.step(algo)
        with patch.object(stock_orders, "now_kst", lambda: at(10, 1)):
            stopped = await algo_orders.stop("u1", algo["algo_id"])
        self.assertEqual(stopped["state"], "stopped")
        self.assertEqual(self.fake.orders[-1][0], namuh_orders.STOCK_CANCEL)
        with self.assertRaises(algo_orders.AlgoStateError):
            await algo_orders.resume("u1", algo["algo_id"])

    async def test_pause_cancels_and_resume_continues(self):
        algo = await self.create()
        await self.step(algo)
        with patch.object(stock_orders, "now_kst", lambda: at(10, 1)):
            paused = await algo_orders.pause("u1", algo["algo_id"])
            self.assertEqual(paused["state"], "paused")
            self.assertEqual(self.fake.orders[-1][0], namuh_orders.STOCK_CANCEL)
            resumed = await algo_orders.resume("u1", algo["algo_id"])
        self.assertEqual(resumed["state"], "active")

    async def test_completes_when_target_filled_and_expires_after_window(self):
        algo = await self.create(quantity=1)
        await self.step(algo)
        self.fake.fill()
        await self.step(algo, at(10, 1))
        self.assertEqual((await repo.get("u1", algo["algo_id"]))["state"], "completed")
        other = await self.create(quantity=50)
        await self.step(other, at(15, 25))
        self.assertEqual((await repo.get("u1", other["algo_id"]))["state"], "expired")

    async def test_outside_hours_makes_no_nh_calls(self):
        algo = await self.create()
        before = len(self.fake.quotes)
        decision = await self.step(algo, at(8, 0))
        self.assertEqual(decision["action"], "wait")
        self.assertEqual(len(self.fake.quotes), before)

    async def test_go_live_switches_off_dry_run(self):
        algo = await self.create(dry_run=True)
        live = await algo_orders.go_live("u1", algo["algo_id"])
        self.assertFalse(live["dry_run"])
        with self.assertRaises(algo_orders.AlgoStateError):
            await algo_orders.go_live("u1", algo["algo_id"])


class AlgoApiTests(AlgoBase):
    async def _client(self):
        return httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(), raise_app_exceptions=False), base_url="http://test")

    async def test_session_routes_and_api_key_scope(self):
        async with await self._client() as client:
            with patch("core.deps.get_current_user", AsyncMock(return_value={"google_sub": "u1"})):
                headers = {"X-Requested-With": "fetch"}
                body = {**self.algo_request(), "account_id": self.aid}
                missing = await client.post("/api/orders/algo", json={**body, "environment": None}, headers=headers)
                self.assertEqual(missing.status_code, 422)
                made = await client.post("/api/orders/algo", json=body, headers=headers)
                self.assertEqual(made.status_code, 200, made.text)
                algo_id = made.json()["algo_id"]
                listed = await client.get("/api/orders/algo", params={"account_id": self.aid})
                self.assertEqual([row["algo_id"] for row in listed.json()["algos"]], [algo_id])
                paused = await client.post(f"/api/orders/algo/{algo_id}/pause", json={}, headers=headers)
                self.assertEqual(paused.json()["state"], "paused")
                bad = await client.post(f"/api/orders/algo/{algo_id}/explode", json={}, headers=headers)
                self.assertEqual(bad.status_code, 422)
            key = await order_api_keys.create("u1", self.aid, name="bot", max_order_amount=1_000_000, daily_order_limit=5)
            auth = {"Authorization": "Bearer " + key["key"]}
            hidden = await client.get(f"/api/orders/algo/{algo_id}", headers=auth)
            self.assertEqual(hidden.status_code, 404)  # 키는 세션으로 만든 분할 주문을 못 본다
            order_routes._key_calls.clear()
            too_big = await client.post("/api/orders/algo", json={k: v for k, v in body.items() if k != "account_id"}, headers=auth)
            self.assertEqual(too_big.status_code, 403)
            order_routes._key_calls.clear()
            ok = await client.post("/api/orders/algo", json={**{k: v for k, v in body.items() if k != "account_id"}, "quantity": 10},
                                   headers=auth)
            self.assertEqual(ok.status_code, 200, ok.text)
            self.assertEqual(ok.json()["max_amount"], 1_000_000)
            mine = await client.get("/api/orders/algo", headers=auth)
            self.assertEqual([row["algo_id"] for row in mine.json()["algos"]], [ok.json()["algo_id"]])
