"""Unit tests for pair-switch refs in services/brokers/algo_references.py."""

from __future__ import annotations

import asyncio
import json
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

import core.cache as core_cache
from repositories.broker_secrets import BrokerError
from services.brokers import algo_references as refs
from services.brokers import stock_orders
from services.ecosystem import external_tools, live_cards, siblings

FIXTURES = Path(__file__).parent / "fixtures" / "algo"


def _load_fixture(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


class AlgoSwitchRefsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        refs.reset()
        self.cfg = _load_fixture("switch_configs.json")

    def tearDown(self):
        refs.reset()

    def _patch_configs(self, *, spread=None, holding=None):
        spread_val = self.cfg["spread_config"] if spread is None else spread
        holding_val = self.cfg["holding_config"] if holding is None else holding
        spread_mock = (
            AsyncMock(side_effect=spread_val)
            if isinstance(spread_val, BaseException)
            else AsyncMock(return_value=({}, spread_val))
        )
        holding_mock = (
            AsyncMock(side_effect=holding_val)
            if isinstance(holding_val, BaseException)
            else AsyncMock(return_value=holding_val)
        )
        return (
            patch.object(external_tools, "load_spread_pairs", spread_mock),
            patch.object(live_cards, "holding_config", holding_mock),
        )

    # ------------------------------------------------------------------
    # switch_pairs
    # ------------------------------------------------------------------

    async def test_switch_pairs_pref_spread_both_roles_and_multi_preferred(self):
        p1, p2 = self._patch_configs()
        with p1, p2:
            from_common = await refs.switch_pairs("u1", "acc1", "005930")
            from_pref = await refs.switch_pairs("u1", "acc1", "005935.KS")
            multi = await refs.switch_pairs("u1", "acc1", "005380")

        expected_samsung = [
            {
                "pair_kind": "pref_spread",
                "pair_id": "samsung_elec",
                "common": {"code": "005930", "name": "삼성전자"},
                "preferred": {"code": "005935", "name": "삼성전자우"},
            }
        ]
        self.assertEqual(from_common, expected_samsung)
        self.assertEqual(from_pref, expected_samsung)

        # One common with two preferreds -> one pair per preferred, stable config order.
        self.assertEqual(len(multi), 2)
        self.assertEqual([p["pair_id"] for p in multi], ["hyundai_motor_2pref", "hyundai_motor_pref"])
        self.assertEqual([p["preferred"]["code"] for p in multi], ["005387", "005385"])
        self.assertTrue(all(p["common"]["code"] == "005380" for p in multi))

    async def test_switch_pairs_holding_to_subsidiaries_skips_invalid_shares_and_orders_pref_first(self):
        p1, p2 = self._patch_configs()
        with p1, p2:
            # 034730 (SK) is both a common stock with preferred 03473K AND a holding company.
            sk_pairs = await refs.switch_pairs("u1", "acc1", "034730")
            # Merged multi-row holding company 003550 deduplicates subsidiaries.
            merged_pairs = await refs.switch_pairs("u1", "acc1", "003550")

        # Preferred pair comes first, then holding pairs for valid subsidiaries only.
        self.assertEqual(len(sk_pairs), 3)
        self.assertEqual(sk_pairs[0]["pair_kind"], "pref_spread")
        self.assertEqual(sk_pairs[0]["pair_id"], "sk_pref")
        self.assertEqual(sk_pairs[0]["preferred"]["code"], "03473K")

        holding_pairs = sk_pairs[1:]
        self.assertTrue(all(p["pair_kind"] == "holding_nav" for p in holding_pairs))
        self.assertEqual([p["subsidiary"]["code"] for p in holding_pairs], ["000660", "096770"])
        self.assertEqual(holding_pairs[0]["holding"], {"code": "034730", "name": "SK"})
        self.assertEqual(
            holding_pairs[0]["subsidiary"],
            {"code": "000660", "name": "SK하이닉스", "shares": 50.0},
        )
        # Missing/zero/negative shares subsidiaries are skipped as pair candidates,
        # but kept in meta['subsidiaries'] with shares=None so pair_inputs refuses
        # instead of silently computing a too-low NAV.
        self.assertEqual(
            holding_pairs[0]["meta"],
            {
                "pair_id": "sk",
                "total_shares": 1000.0,
                "treasury_shares": 200.0,
                "subsidiaries": [
                    {"code": "000660", "name": "SK하이닉스", "shares": 50.0},
                    {"code": "096770", "name": "SK이노베이션", "shares": 100.0},
                    {"code": "111111", "name": "지분없음자회사", "shares": None},
                    {"code": "222222", "name": "음수지분자회사", "shares": None},
                    {"code": "333333", "name": "누락지분자회사", "shares": None},
                ],
            },
        )

        # pair_inputs for any other subsidiary of that holding company must refuse (live: False).
        book_mock = AsyncMock(return_value={"price": 100_000.0})
        with patch.object(stock_orders, "book", book_mock):
            for pair in holding_pairs:
                res = await refs.pair_inputs("u1", "acc1", pair)
                self.assertFalse(res["live"])
                self.assertIn("자회사 보유주식수 정보가 올바르지 않습니다", res["error"])
                self.assertIn("111111", res["error"])
                self.assertIn("222222", res["error"])
                self.assertIn("333333", res["error"])
                for num_field in (
                    "holding_price", "sub_price", "sub_shares", "others_value",
                    "float_shares", "nav", "weight_pct", "metric",
                ):
                    self.assertIsNone(res[num_field])
        self.assertEqual(book_mock.await_count, 0)

        # Skipped subsidiaries queried directly return [].
        with p1, p2:
            self.assertEqual(await refs.switch_pairs("u1", "acc1", "111111"), [])
            self.assertEqual(await refs.switch_pairs("u1", "acc1", "222222"), [])
            self.assertEqual(await refs.switch_pairs("u1", "acc1", "333333"), [])

        self.assertEqual([p["subsidiary"]["code"] for p in merged_pairs], ["051910", "066570", "032640"])
        self.assertEqual(
            [s["code"] for s in merged_pairs[0]["meta"]["subsidiaries"]],
            ["051910", "066570", "032640"],
        )

    async def test_switch_pairs_subsidiary_to_multiple_holding_companies(self):
        p1, p2 = self._patch_configs()
        with p1, p2:
            # 000660 (SK하이닉스) is held by both SK (034730) and SK스퀘어 (402340).
            hynix_pairs = await refs.switch_pairs("u1", "acc1", "000660")
            # 066570 appears in both rows of 003550 -> emitted once with merged meta.
            sub_b_pairs = await refs.switch_pairs("u1", "acc1", "066570")

        self.assertEqual(len(hynix_pairs), 2)
        self.assertEqual([p["pair_id"] for p in hynix_pairs], ["sk", "sk_square"])
        self.assertEqual([p["holding"]["code"] for p in hynix_pairs], ["034730", "402340"])
        self.assertEqual([p["subsidiary"]["shares"] for p in hynix_pairs], [50.0, 80.0])
        self.assertEqual(hynix_pairs[0]["meta"]["total_shares"], 1000.0)
        self.assertEqual(hynix_pairs[1]["meta"]["total_shares"], 500.0)

        self.assertEqual(len(sub_b_pairs), 1)
        self.assertEqual(sub_b_pairs[0]["holding"]["code"], "003550")
        self.assertEqual(len(sub_b_pairs[0]["meta"]["subsidiaries"]), 3)

    async def test_switch_pairs_sibling_failures_return_empty_without_raising(self):
        p1, p2 = self._patch_configs(
            spread=httpx.ConnectError("spread offline"),
            holding=httpx.ReadTimeout("holding timeout"),
        )
        with p1, p2, self.assertLogs("services.brokers.algo_references", level="INFO"):
            self.assertEqual(await refs.switch_pairs("u1", "acc1", "034730"), [])

        # Partial sibling failure: preferred fails, holding still succeeds.
        p1, p2 = self._patch_configs(spread=TimeoutError("spread timeout"))
        with p1, p2, self.assertLogs("services.brokers.algo_references", level="INFO"):
            partial = await refs.switch_pairs("u1", "acc1", "034730")
        self.assertEqual(len(partial), 2)
        self.assertTrue(all(p["pair_kind"] == "holding_nav" for p in partial))

        # Blank code returns [].
        self.assertEqual(await refs.switch_pairs("u1", "acc1", ""), [])

    # ------------------------------------------------------------------
    # pair_inputs
    # ------------------------------------------------------------------

    async def test_pair_inputs_pref_spread_math_and_single_call_per_code(self):
        pair = {
            "pair_kind": "pref_spread",
            "pair_id": "samsung_elec",
            "common": {"code": "005930", "name": "삼성전자"},
            "preferred": {"code": "005935", "name": "삼성전자우"},
        }
        calls: list[str] = []
        in_flight = 0
        max_in_flight = 0

        async def fake_book(_user, _acc, code):
            nonlocal in_flight, max_in_flight
            calls.append(code)
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
            await asyncio.sleep(0.01)
            in_flight -= 1
            prices = {"005930": 90_000.0, "005935": 70_000.0}
            return {"code": code, "price": prices[code]}

        with patch.object(stock_orders, "book", AsyncMock(side_effect=fake_book)):
            res = await refs.pair_inputs("u1", "acc1", pair)

        # (90000 - 70000) / 90000 * 100 = 22.2222... -> 22.22
        self.assertEqual(
            res,
            {
                "live": True,
                "error": None,
                "common_price": 90_000.0,
                "preferred_price": 70_000.0,
                "metric": 22.22,
            },
        )
        self.assertEqual(sorted(calls), ["005930", "005935"])
        self.assertEqual(max_in_flight, 2)  # fetched concurrently via asyncio.gather

    async def test_pair_inputs_holding_nav_hand_computed_math_and_cache_reuse(self):
        # Holding 000670 (영풍): total=1000, treasury=200 -> float_shares=800
        # Sub1 010130 (고려아연): price=1,000,000 * 50 = 50,000,000
        # Sub2 036560 (영풍정밀): price=20,000 * 100 = 2,000,000
        # Total sub value = 52,000,000 -> NAV = 52,000,000 / 800 = 65,000
        # Holding price = 50,000 -> metric = 50,000 / 65,000 * 100 = 76.92307... -> 76.92
        # Sub1: others_value = 2,000,000, weight_pct = 50/52 * 100 = 96.1538... -> 96.15
        # Sub2: others_value = 50,000,000, weight_pct = 2/52 * 100 = 3.8461... -> 3.85
        meta = {
            "pair_id": "youngpoong_kz",
            "total_shares": 1000.0,
            "treasury_shares": 200.0,
            "subsidiaries": [
                {"code": "010130", "name": "고려아연", "shares": 50.0},
                {"code": "036560", "name": "영풍정밀", "shares": 100.0},
            ],
        }
        pair_kz = {
            "pair_kind": "holding_nav",
            "pair_id": "youngpoong_kz",
            "holding": {"code": "000670", "name": "영풍"},
            "subsidiary": {"code": "010130", "name": "고려아연", "shares": 50.0},
            "meta": meta,
        }
        pair_ypj = {
            "pair_kind": "holding_nav",
            "pair_id": "youngpoong_kz",
            "holding": {"code": "000670", "name": "영풍"},
            "subsidiary": {"code": "036560", "name": "영풍정밀", "shares": 100.0},
            "meta": meta,
        }
        books = {
            "000670": {"price": 50_000.0},
            "010130": {"price": 1_000_000.0},
            "036560": {"price": 20_000.0},
        }
        calls: list[str] = []
        now = [1000.0]

        async def fake_book(_user, _acc, code):
            calls.append(code)
            return books[code]

        with patch.object(core_cache, "_monotonic", side_effect=lambda: now[0]), \
             patch.object(stock_orders, "book", AsyncMock(side_effect=fake_book)):
            res_kz = await refs.pair_inputs("u1", "acc1", pair_kz)
            # 1 call per unique code (holding + 2 subsidiaries).
            self.assertEqual(sorted(calls), ["000670", "010130", "036560"])

            # Calling the OTHER subsidiary of the same holding within 20s reuses holding inputs (0 NH calls).
            now[0] += 15.0
            res_ypj = await refs.pair_inputs("u1", "acc1", pair_ypj)
            self.assertEqual(len(calls), 3)

            # Still within original 20s TTL -> both hit cache (0 NH calls).
            now[0] += 4.0
            res_ypj_cached = await refs.pair_inputs("u1", "acc1", pair_ypj)
            self.assertEqual(len(calls), 3)
            self.assertEqual(res_ypj_cached, res_ypj)

            # At t=21s (21s after original NH fetch, even though ypj was computed at t=15s),
            # cache has expired so fresh NH calls happen!
            now[0] += 2.0
            await refs.pair_inputs("u1", "acc1", pair_ypj)
            self.assertEqual(len(calls), 6)

            # Different account_id uses a separate cache key.
            await refs.pair_inputs("u1", "acc2", pair_kz)
            self.assertEqual(len(calls), 9)

        self.assertTrue(res_kz["live"])
        self.assertIsNone(res_kz["error"])
        self.assertEqual(res_kz["holding_price"], 50_000.0)
        self.assertEqual(res_kz["sub_price"], 1_000_000.0)
        self.assertEqual(res_kz["sub_shares"], 50.0)
        self.assertEqual(res_kz["others_value"], 2_000_000.0)
        self.assertEqual(res_kz["float_shares"], 800.0)
        self.assertEqual(res_kz["nav"], 65_000.0)
        self.assertEqual(res_kz["weight_pct"], 96.15)
        self.assertEqual(res_kz["metric"], 76.92)
        self.assertEqual(
            res_kz["inputs"],
            [
                {"code": "010130", "name": "고려아연", "price": 1_000_000.0, "shares": 50.0, "value": 50_000_000.0},
                {"code": "036560", "name": "영풍정밀", "price": 20_000.0, "shares": 100.0, "value": 2_000_000.0},
            ],
        )

        self.assertTrue(res_ypj["live"])
        self.assertEqual(res_ypj["holding_price"], 50_000.0)
        self.assertEqual(res_ypj["sub_price"], 20_000.0)
        self.assertEqual(res_ypj["sub_shares"], 100.0)
        self.assertEqual(res_ypj["others_value"], 50_000_000.0)
        self.assertEqual(res_ypj["float_shares"], 800.0)
        self.assertEqual(res_ypj["nav"], 65_000.0)
        self.assertEqual(res_ypj["weight_pct"], 3.85)
        self.assertEqual(res_ypj["metric"], 76.92)

    async def test_pair_inputs_single_subsidiary_holding_others_zero(self):
        pair = {
            "pair_kind": "holding_nav",
            "pair_id": "sk_square",
            "holding": {"code": "402340", "name": "SK스퀘어"},
            "subsidiary": {"code": "000660", "name": "SK하이닉스", "shares": 80.0},
            "meta": {
                "pair_id": "sk_square",
                "total_shares": 500.0,
                "treasury_shares": 100.0,
                "subsidiaries": [{"code": "000660", "name": "SK하이닉스", "shares": 80.0}],
            },
        }
        books = {"402340": {"price": 100_000.0}, "000660": {"price": 250_000.0}}
        with patch.object(stock_orders, "book", AsyncMock(side_effect=lambda _u, _a, c: books[c])):
            res = await refs.pair_inputs("u1", "acc1", pair)

        # float=400, sub_value=20,000,000, others=0, nav=50,000, metric=200.0, weight=100.0
        self.assertTrue(res["live"])
        self.assertEqual(res["others_value"], 0.0)
        self.assertEqual(res["float_shares"], 400.0)
        self.assertEqual(res["nav"], 50_000.0)
        self.assertEqual(res["weight_pct"], 100.0)
        self.assertEqual(res["metric"], 200.0)

    async def test_pair_inputs_missing_price_returns_nulls_and_is_not_cached(self):
        pref_pair = {
            "pair_kind": "pref_spread",
            "pair_id": "samsung_elec",
            "common": {"code": "005930", "name": "삼성전자"},
            "preferred": {"code": "005935", "name": "삼성전자우"},
        }
        attempt = [0]

        async def flaky_pref_book(_u, _a, code):
            if code == "005935" and attempt[0] == 0:
                raise BrokerError("시세 조회 실패")
            return {"price": 90_000.0 if code == "005930" else 70_000.0}

        with patch.object(stock_orders, "book", AsyncMock(side_effect=flaky_pref_book)):
            failed = await refs.pair_inputs("u1", "acc1", pref_pair)
            attempt[0] = 1
            recovered = await refs.pair_inputs("u1", "acc1", pref_pair)

        self.assertFalse(failed["live"])
        self.assertIsNone(failed["common_price"])
        self.assertIsNone(failed["preferred_price"])
        self.assertIsNone(failed["metric"])
        self.assertIn("삼성전자우", failed["error"])
        self.assertIn("005935", failed["error"])

        # Because invalid result was not cached, the immediate retry succeeds.
        self.assertTrue(recovered["live"])
        self.assertEqual(recovered["metric"], 22.22)

        # Holding missing subsidiary price -> live: False, all numeric fields None, error names missing, not cached.
        refs.reset()
        holding_pair = {
            "pair_kind": "holding_nav",
            "pair_id": "youngpoong_kz",
            "holding": {"code": "000670", "name": "영풍"},
            "subsidiary": {"code": "010130", "name": "고려아연", "shares": 50.0},
            "meta": {
                "pair_id": "youngpoong_kz",
                "total_shares": 1000.0,
                "treasury_shares": 200.0,
                "subsidiaries": [
                    {"code": "010130", "name": "고려아연", "shares": 50.0},
                    {"code": "036560", "name": "영풍정밀", "shares": 100.0},
                ],
            },
        }
        holding_attempt = [0]

        async def flaky_holding_book(_u, _a, code):
            if code == "036560" and holding_attempt[0] == 0:
                return {"price": 0.0}
            return {"price": {"000670": 50_000.0, "010130": 1_000_000.0, "036560": 20_000.0}[code]}

        with patch.object(stock_orders, "book", AsyncMock(side_effect=flaky_holding_book)):
            h_failed = await refs.pair_inputs("u1", "acc1", holding_pair)
            holding_attempt[0] = 1
            h_recovered = await refs.pair_inputs("u1", "acc1", holding_pair)

        self.assertFalse(h_failed["live"])
        for num_field in (
            "holding_price", "sub_price", "sub_shares", "others_value",
            "float_shares", "nav", "weight_pct", "metric",
        ):
            self.assertIsNone(h_failed[num_field], f"{num_field} should be None on failure")
        self.assertIn("영풍정밀", h_failed["error"])
        self.assertIn("036560", h_failed["error"])

        self.assertTrue(h_recovered["live"])
        self.assertEqual(h_recovered["nav"], 65_000.0)

    async def test_pair_inputs_pref_cache_respects_ttl_and_account(self):
        pair = {
            "pair_kind": "pref_spread",
            "pair_id": "samsung_elec",
            "common": {"code": "005930", "name": "삼성전자"},
            "preferred": {"code": "005935", "name": "삼성전자우"},
        }
        now = [2000.0]
        book_mock = AsyncMock(
            side_effect=lambda _u, _a, c: {"price": 90_000.0 if c == "005930" else 70_000.0}
        )
        with patch.object(core_cache, "_monotonic", side_effect=lambda: now[0]), \
             patch.object(stock_orders, "book", book_mock):
            await refs.pair_inputs("u1", "acc1", pair)
            self.assertEqual(book_mock.await_count, 2)

            now[0] += 19.0
            await refs.pair_inputs("u1", "acc1", pair)
            self.assertEqual(book_mock.await_count, 2)

            # Different account -> separate entry.
            await refs.pair_inputs("u1", "acc2", pair)
            self.assertEqual(book_mock.await_count, 4)

            # After 20s TTL -> refreshes acc1.
            now[0] += 2.0
            await refs.pair_inputs("u1", "acc1", pair)
            self.assertEqual(book_mock.await_count, 6)

    async def test_pair_inputs_concurrent_subsidiaries_share_single_holding_fetch(self):
        meta = {
            "pair_id": "youngpoong_kz",
            "total_shares": 1000.0,
            "treasury_shares": 200.0,
            "subsidiaries": [
                {"code": "010130", "name": "고려아연", "shares": 50.0},
                {"code": "036560", "name": "영풍정밀", "shares": 100.0},
            ],
        }
        pair_kz = {
            "pair_kind": "holding_nav",
            "pair_id": "youngpoong_kz",
            "holding": {"code": "000670", "name": "영풍"},
            "subsidiary": {"code": "010130", "name": "고려아연", "shares": 50.0},
            "meta": meta,
        }
        pair_ypj = {
            "pair_kind": "holding_nav",
            "pair_id": "youngpoong_kz",
            "holding": {"code": "000670", "name": "영풍"},
            "subsidiary": {"code": "036560", "name": "영풍정밀", "shares": 100.0},
            "meta": meta,
        }
        calls: list[str] = []

        async def slow_book(_u, _a, code):
            calls.append(code)
            await asyncio.sleep(0.01)
            return {"price": {"000670": 50_000.0, "010130": 1_000_000.0, "036560": 20_000.0}[code]}

        with patch.object(stock_orders, "book", AsyncMock(side_effect=slow_book)):
            res_kz, res_ypj = await asyncio.gather(
                refs.pair_inputs("u1", "acc1", pair_kz),
                refs.pair_inputs("u1", "acc1", pair_ypj),
            )

        self.assertEqual(sorted(calls), ["000670", "010130", "036560"])
        self.assertEqual(res_kz["weight_pct"], 96.15)
        self.assertEqual(res_ypj["weight_pct"], 3.85)

    # ------------------------------------------------------------------
    # pair_band
    # ------------------------------------------------------------------

    async def test_pair_band_default_param_all_four_sell_roles(self):
        spread_history = _load_fixture("spread_history_samsung_elec.json")
        holding_history = _load_fixture("holding_history_youngpoong.json")

        pref_pair = {
            "pair_kind": "pref_spread",
            "pair_id": "samsung_elec",
            "common": {"code": "005930", "name": "삼성전자"},
            "preferred": {"code": "005935", "name": "삼성전자우"},
        }
        holding_pair = {
            "pair_kind": "holding_nav",
            "pair_id": "youngpoong_kz",
            "holding": {"code": "000670", "name": "영풍"},
            "subsidiary": {"code": "010130", "name": "고려아연", "shares": 50.0},
            "meta": {"pair_id": "youngpoong_kz"},
        }

        async def fake_get_json(url: str):
            if "samsung_elec" in url:
                return spread_history
            if "youngpoong_kz" in url:
                return holding_history
            raise httpx.ConnectError("unknown url")

        get_mock = AsyncMock(side_effect=fake_get_json)
        with patch.object(external_tools, "_get_json", get_mock), \
             patch.object(siblings, "base_url", side_effect=lambda tid: f"https://example.test/{tid}"):
            sell_common = await refs.pair_band(pref_pair, "common", 22.5)
            sell_pref = await refs.pair_band(pref_pair, "preferred", None)
            sell_holding = await refs.pair_band(holding_pair, "holding", 50.0)
            sell_sub = await refs.pair_band(holding_pair, "subsidiary", None)

        # History cached across both directions of each pair (2 total fetches).
        self.assertEqual(get_mock.await_count, 2)

        # Spread fixture: low=18.0, p20=19.8, p50=22.5, p80=25.2, high=27.0, last=27.0
        self.assertEqual(sell_common["metric"], "괴리율")
        self.assertEqual(sell_common["unit"], "%")
        self.assertEqual(sell_common["days"], 10)
        self.assertEqual(sell_common["current"], 22.5)
        self.assertEqual(sell_common["current_pct"], 50)
        self.assertEqual(sell_common["default_param"], 25.2)  # sell common -> p80

        self.assertEqual(sell_pref["default_param"], 19.8)  # sell preferred -> p20
        self.assertEqual(sell_pref["current"], 27.0)  # current=None -> last history value
        self.assertEqual(sell_pref["current_pct"], 100)

        # Holding fixture: low=10.0, p20=18.5, p50=45.0, p80=66.0, high=100.0, last=50.0
        self.assertEqual(sell_holding["metric"], "지분가치 대비 가격")
        self.assertEqual(sell_holding["unit"], "%")
        self.assertEqual(sell_holding["days"], 10)
        self.assertEqual(sell_holding["current"], 50.0)
        self.assertEqual(sell_holding["current_pct"], 70)
        self.assertEqual(sell_holding["default_param"], 66.0)  # sell holding -> p80

        self.assertEqual(sell_sub["default_param"], 18.5)  # sell subsidiary -> p20
        self.assertEqual(sell_sub["current"], 50.0)  # current=None -> last history value (10000/200)

    async def test_pair_band_returns_none_without_history(self):
        pref_pair = {"pair_kind": "pref_spread", "pair_id": "samsung_elec"}
        with patch.object(external_tools, "_get_json", AsyncMock(side_effect=httpx.ConnectError("down"))):
            self.assertIsNone(await refs.pair_band(pref_pair, "common", 22.0))

        with patch.object(external_tools, "_get_json", AsyncMock(return_value={"spread": []})):
            self.assertIsNone(await refs.pair_band(pref_pair, "common", 22.0))

        self.assertIsNone(await refs.pair_band({"pair_kind": "pref_spread", "pair_id": ""}, "common", 22.0))
        self.assertIsNone(await refs.pair_band({"pair_kind": "unknown", "pair_id": "x"}, "common", 22.0))


if __name__ == "__main__":
    unittest.main()
