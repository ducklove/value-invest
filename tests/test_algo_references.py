"""Unit tests for services/brokers/algo_references.py (fakes and monkeypatches only)."""

from __future__ import annotations

import json
import unittest
from datetime import date, datetime
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

import core.cache as core_cache
from domain.timeutil import KST
from repositories.broker_secrets import BrokerError
from services.brokers import algo_references as refs
from services.brokers import namuh, stock_orders
from services.ecosystem import external_tools, live_cards, siblings

FIXTURES = Path(__file__).parent / "fixtures" / "algo"

SPREAD_CONFIG = [
    {
        "id": "samsung_elec",
        "commonTicker": "005930.KS",
        "preferredTicker": "005935.KS",
        "commonName": "삼성전자",
        "preferredName": "삼성전자우",
    },
    {
        "id": "hyundai_motor_2pref",
        "commonTicker": "005380.KS",
        "preferredTicker": "005387.KS",
        "commonName": "현대차",
        "preferredName": "현대차2우B",
    },
    {
        "id": "hyundai_motor_pref",
        "commonTicker": "005380.KS",
        "preferredTicker": "005385.KS",
        "commonName": "현대차",
        "preferredName": "현대차우",
    },
]

HOLDING_CONFIG = [
    {
        "id": "youngpoong_kz",
        "holdingName": "영풍",
        "holdingTicker": "000670.KS",
        "holdingTotalShares": 1000,
        "holdingTreasuryShares": 200,
        "subsidiaries": [
            {"name": "고려아연", "ticker": "010130.KS", "sharesHeld": 50},
            {"name": "영풍정밀", "ticker": "036560.KS", "sharesHeld": 100},
        ],
    },
    {
        "id": "multi_hold_a",
        "holdingName": "복합지주",
        "holdingTicker": "003550.KS",
        "holdingTotalShares": 1000,
        "holdingTreasuryShares": 100,
        "subsidiaries": [
            {"name": "자회사A", "ticker": "051910.KS", "sharesHeld": 10},
            {"name": "자회사B", "ticker": "066570.KS", "sharesHeld": 20},
        ],
    },
    {
        "id": "multi_hold_b",
        "holdingName": "복합지주",
        "holdingTicker": "003550.KS",
        "holdingTotalShares": 1000,
        "holdingTreasuryShares": 100,
        "subsidiaries": [
            {"name": "자회사B", "ticker": "066570.KS", "sharesHeld": 20},
            {"name": "자회사C", "ticker": "032640.KS", "sharesHeld": 30},
        ],
    },
]

SPAC_DATA = {
    "lastUpdated": "2026-12-08 23:21:19 KST",
    "spacs": [
        {
            "code": "0209J0",
            "name": "KB제34호스팩",
            "liquidationValuePerShare": 2119.01,
            "currentLiquidationValue": 2040.5,
            "currentLiquidationValueAsOf": "2026-12-08",
        },
        {
            "code": "0200G0",
            "name": "한국제17호스팩",
            "liquidationValuePerShare": 2150.77,
        },
    ],
}


def _load_fixture(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


class AlgoReferencesTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        refs.reset()

    def tearDown(self):
        refs.reset()

    def _patch_siblings(self, *, spread=None, holding=None, spac=None, books=None):
        books = books or {}

        async def fake_book(_user, _account_id, code, **_kwargs):
            if code in books:
                value = books[code]
                if isinstance(value, BaseException):
                    raise value
                return value
            return {"code": code, "name": code, "price": 10000.0, "etf": False}

        spread_mock = AsyncMock(side_effect=spread) if isinstance(spread, BaseException) else AsyncMock(
            return_value=({}, SPREAD_CONFIG if spread is None else spread)
        )
        holding_mock = AsyncMock(side_effect=holding) if isinstance(holding, BaseException) else AsyncMock(
            return_value=HOLDING_CONFIG if holding is None else holding
        )
        spac_mock = AsyncMock(side_effect=spac) if isinstance(spac, BaseException) else AsyncMock(
            return_value=SPAC_DATA if spac is None else spac
        )
        return (
            patch.object(external_tools, "load_spread_pairs", spread_mock),
            patch.object(live_cards, "holding_config", holding_mock),
            patch.object(external_tools, "fetch_spac_data", spac_mock),
            patch.object(stock_orders, "book", AsyncMock(side_effect=fake_book)),
        )

    async def test_applicable_preferred_common_and_alternatives(self):
        p1, p2, p3, p4 = self._patch_siblings()
        with p1, p2, p3, p4:
            pref = await refs.applicable("u1", "acc1", "005935")
            common = await refs.applicable("u1", "acc1", "005930")
            multi = await refs.applicable("u1", "acc1", "005380")

        self.assertEqual(set(pref), {"fixed", "pref_spread"})
        self.assertEqual(
            pref["pref_spread"],
            {
                "pair_id": "samsung_elec",
                "pair_role": "common",
                "pair_code": "005930",
                "pair_name": "삼성전자",
                "traded_role": "preferred",
            },
        )
        self.assertEqual(
            common["pref_spread"],
            {
                "pair_id": "samsung_elec",
                "pair_role": "preferred",
                "pair_code": "005935",
                "pair_name": "삼성전자우",
                "traded_role": "common",
            },
        )
        self.assertEqual(multi["pref_spread"]["pair_id"], "hyundai_motor_2pref")
        self.assertEqual(multi["pref_spread"]["pair_code"], "005387")
        self.assertEqual(multi["pref_spread"]["pair_role"], "preferred")
        self.assertEqual(multi["pref_spread"]["traded_role"], "common")
        self.assertEqual(
            multi["pref_spread"]["alternatives"],
            [
                {
                    "pair_id": "hyundai_motor_pref",
                    "pair_role": "preferred",
                    "pair_code": "005385",
                    "pair_name": "현대차우",
                    "traded_role": "common",
                }
            ],
        )

        # Summary-adapted spread config lacks commonName and uses "본주/우선주" in name.
        summary_style_spread = [
            {
                "id": "hyundai_motor",
                "name": "현대차/2우B",
                "commonTicker": "005380",
                "preferredTicker": "005387",
                "preferredName": "현대차2우B",
            }
        ]
        p1, p2, p3, p4 = self._patch_siblings(spread=summary_style_spread)
        with p1, p2, p3, p4:
            adapted = await refs.applicable("u1", "acc1", "005387")
        self.assertEqual(adapted["pref_spread"]["pair_name"], "현대차")
        self.assertEqual(adapted["pref_spread"]["pair_code"], "005380")
        self.assertEqual(adapted["pref_spread"]["pair_role"], "common")

    async def test_applicable_holding_spac_etf_and_plain(self):
        p1, p2, p3, p4 = self._patch_siblings(
            books={"069500": {"code": "069500", "name": "KODEX 200", "price": 35000.0, "etf": True}}
        )
        with p1, p2, p3, p4:
            holding = await refs.applicable("u1", "acc1", "000670")
            merged = await refs.applicable("u1", "acc1", "003550")
            spac_cur = await refs.applicable("u1", "acc1", "0209J0")
            spac_lvs = await refs.applicable("u1", "acc1", "0200G0")
            etf = await refs.applicable("u1", "acc1", "069500")
            plain = await refs.applicable("u1", "acc1", "000660")

        self.assertEqual(set(holding), {"fixed", "holding_nav"})
        self.assertEqual(holding["holding_nav"]["pair_id"], "youngpoong_kz")
        self.assertEqual(holding["holding_nav"]["total_shares"], 1000.0)
        self.assertEqual(holding["holding_nav"]["treasury_shares"], 200.0)
        self.assertEqual(
            holding["holding_nav"]["subsidiaries"],
            [
                {"code": "010130", "name": "고려아연", "shares": 50.0},
                {"code": "036560", "name": "영풍정밀", "shares": 100.0},
            ],
        )

        # Multiple holding rows merge subsidiaries without duplicates and record a note.
        self.assertEqual(
            [s["code"] for s in merged["holding_nav"]["subsidiaries"]],
            ["051910", "066570", "032640"],
        )
        self.assertEqual(merged["holding_nav"]["merged_pair_ids"], ["multi_hold_a", "multi_hold_b"])
        self.assertIn("중복 없이", merged["holding_nav"]["note"])

        self.assertEqual(set(spac_cur), {"fixed", "spac_liquidation"})
        self.assertEqual(spac_cur["spac_liquidation"], {"value": 2040.5, "as_of": "2026-12-08"})
        self.assertEqual(spac_lvs["spac_liquidation"], {"value": 2150.77, "as_of": "2026-12-08"})

        self.assertEqual(etf, {"fixed": {}, "etf_nav": {}})
        self.assertEqual(plain, {"fixed": {}})

    async def test_applicable_sibling_failures_leave_fixed_working(self):
        p1, p2, p3, p4 = self._patch_siblings(
            spread=httpx.ConnectError("spread offline"),
            holding=httpx.ReadTimeout("holding timeout"),
            spac=ValueError("bad spac payload"),
            books={"005935": BrokerError("book failed")},
        )
        with p1, p2, p3, p4, self.assertLogs("services.brokers.algo_references", level="INFO") as logs:
            result = await refs.applicable("u1", "acc1", "005935")
        self.assertEqual(result, {"fixed": {}})
        self.assertGreaterEqual(len(logs.output), 4)

    async def test_reference_fixed_and_pref_spread_roles(self):
        books = {
            "005930": {"code": "005930", "name": "삼성전자", "price": 225000.0, "etf": False},
            "005935": {"code": "005935", "name": "삼성전자우", "price": 174100.0, "etf": False},
        }
        with patch.object(stock_orders, "book", AsyncMock(side_effect=lambda u, a, c: books[c])):
            fixed = await refs.reference("u1", "acc1", "005935", "fixed", {})
            pref_ref = await refs.reference(
                "u1",
                "acc1",
                "005935",
                "pref_spread",
                {"pair_id": "samsung_elec", "pair_role": "common", "pair_code": "005930",
                 "pair_name": "삼성전자", "traded_role": "preferred"},
            )
            common_ref = await refs.reference(
                "u1",
                "acc1",
                "005930",
                "pref_spread",
                {"pair_id": "samsung_elec", "pair_role": "preferred", "pair_code": "005935",
                 "pair_name": "삼성전자우", "traded_role": "common"},
            )

        self.assertIsNone(fixed["value"])
        self.assertTrue(fixed["live"])
        self.assertIsNone(fixed["error"])

        self.assertEqual(pref_ref["value"], 225000.0)
        self.assertEqual(pref_ref["label"], "삼성전자 현재가")
        self.assertTrue(pref_ref["live"])
        self.assertEqual(pref_ref["pair_role"], "common")
        self.assertIsNone(pref_ref["error"])

        self.assertEqual(common_ref["value"], 174100.0)
        self.assertEqual(common_ref["label"], "삼성전자우 현재가")
        self.assertEqual(common_ref["pair_role"], "preferred")
        self.assertTrue(common_ref["live"])

    async def test_reference_holding_nav_math_and_missing_subsidiary_none(self):
        meta = {
            "pair_id": "youngpoong_kz",
            "total_shares": 1000,
            "treasury_shares": 200,
            "subsidiaries": [
                {"code": "010130", "name": "고려아연", "shares": 50},
                {"code": "036560", "name": "영풍정밀", "shares": 100},
            ],
        }
        books = {
            "010130": {"price": 1_000_000.0},
            "036560": {"price": 20_000.0},
        }
        with patch.object(stock_orders, "book", AsyncMock(side_effect=lambda u, a, c: books[c])):
            ok = await refs.reference("u1", "acc1", "000670", "holding_nav", meta)

        # (1_000_000 * 50 + 20_000 * 100) / (1000 - 200) = 52_000_000 / 800 = 65_000
        self.assertTrue(ok["live"])
        self.assertIsNone(ok["error"])
        self.assertEqual(ok["value"], 65_000.0)
        self.assertEqual(
            ok["inputs"],
            [
                {"code": "010130", "name": "고려아연", "price": 1_000_000.0, "shares": 50.0, "value": 50_000_000.0},
                {"code": "036560", "name": "영풍정밀", "price": 20_000.0, "shares": 100.0, "value": 2_000_000.0},
            ],
        )

        # Missing/zero price or BrokerError on any subsidiary -> None with error naming it.
        refs.reset()
        partial_books = {
            "010130": {"price": 1_000_000.0},
            "036560": {"price": 0.0},
        }
        with patch.object(stock_orders, "book", AsyncMock(side_effect=lambda u, a, c: partial_books[c])):
            missing = await refs.reference("u1", "acc1", "000670", "holding_nav", meta)
        self.assertIsNone(missing["value"])
        self.assertFalse(missing["live"])
        self.assertIn("영풍정밀", missing["error"])
        self.assertIn("036560", missing["error"])

        # BrokerError on one subsidiary also yields None naming it (never snapshot fallback).
        async def failing_book(_u, _a, code):
            if code == "010130":
                raise BrokerError("시세 조회 실패")
            return {"price": 20_000.0}

        with patch.object(stock_orders, "book", AsyncMock(side_effect=failing_book)):
            failed = await refs.reference("u1", "acc1", "000670", "holding_nav", meta)
        self.assertIsNone(failed["value"])
        self.assertFalse(failed["live"])
        self.assertIn("고려아연", failed["error"])

    async def test_reference_spac_fresh_and_stale(self):
        with patch.object(refs, "today_kst", return_value=date(2026, 12, 9)):
            fresh = await refs.reference(
                "u1", "acc1", "0209J0", "spac_liquidation", {"value": 2040.5, "as_of": "2026-12-08"}
            )
            refs.reset()
            boundary = await refs.reference(
                "u1", "acc1", "0209J0", "spac_liquidation", {"value": 2040.5, "as_of": "2026-12-02"}
            )
            refs.reset()
            stale = await refs.reference(
                "u1", "acc1", "0209J0", "spac_liquidation", {"value": 2040.5, "as_of": "2026-12-01"}
            )
            refs.reset()
            no_date = await refs.reference(
                "u1", "acc1", "0209J0", "spac_liquidation", {"value": 2040.5, "as_of": None}
            )

        self.assertEqual(fresh["value"], 2040.5)
        self.assertTrue(fresh["live"])
        self.assertIsNone(fresh["error"])
        self.assertEqual(fresh["as_of"], "2026-12-08")

        self.assertEqual(boundary["value"], 2040.5)
        self.assertTrue(boundary["live"])

        self.assertIsNone(stale["value"])
        self.assertFalse(stale["live"])
        self.assertIn("7일", stale["error"])

        self.assertIsNone(no_date["value"])
        self.assertFalse(no_date["live"])
        self.assertIsNotNone(no_date["error"])

        # Empty meta refreshes from SPAC Hunter loader.
        refs.reset()
        with patch.object(refs, "today_kst", return_value=date(2026, 12, 9)), \
             patch.object(external_tools, "fetch_spac_data", AsyncMock(return_value=SPAC_DATA)):
            loaded = await refs.reference("u1", "acc1", "0209J0", "spac_liquidation", {})
        self.assertEqual(loaded["value"], 2040.5)
        self.assertTrue(loaded["live"])
        self.assertEqual(loaded["as_of"], "2026-12-08")

    async def test_reference_etf_nav_parses_etf_current_and_checks_read_paths(self):
        self.assertIn("/krstock/quote/v1/etfCurrent", namuh.READ_PATHS)
        link_mock = AsyncMock(return_value={"credential_id": "cred-1", "environment": "live"})
        pages_mock = AsyncMock(
            return_value=[{"Output_0": {"itmt_last_nav": "34,520.50", "dprt": "-0.12", "stck_prpr": "34,480"}}]
        )
        with patch.object(stock_orders, "link", link_mock), patch.object(namuh, "pages", pages_mock):
            ok = await refs.reference("u1", "acc1", "069500", "etf_nav", {})

        pages_mock.assert_awaited_once_with(
            "u1", "cred-1", "/krstock/quote/v1/etfCurrent", {"iem_cd": "069500"}, "live"
        )
        self.assertEqual(ok["value"], 34520.5)
        self.assertTrue(ok["live"])
        self.assertIsNone(ok["error"])
        self.assertEqual(ok["inputs"][0]["dprt"], -0.12)
        self.assertEqual(ok["inputs"][0]["stck_prpr"], 34480.0)

        # Invalid/zero NAV must return None with an error.
        refs.reset()
        zero_mock = AsyncMock(return_value=[{"Output_0": [{"itmt_last_nav": "0", "dprt": "0.00", "stck_prpr": "34480"}]}])
        with patch.object(stock_orders, "link", link_mock), patch.object(namuh, "pages", zero_mock):
            bad = await refs.reference("u1", "acc1", "069500", "etf_nav", {})
        self.assertIsNone(bad["value"])
        self.assertFalse(bad["live"])
        self.assertIsNotNone(bad["error"])

    async def test_reference_cache_reuses_for_20s_and_does_not_cache_errors(self):
        now = [1000.0]
        book_mock = AsyncMock(return_value={"price": 225000.0})
        meta = {
            "pair_id": "samsung_elec",
            "pair_role": "common",
            "pair_code": "005930",
            "pair_name": "삼성전자",
            "traded_role": "preferred",
        }
        with patch.object(core_cache, "_monotonic", side_effect=lambda: now[0]), \
             patch.object(stock_orders, "book", book_mock):
            first = await refs.reference("u1", "acc1", "005935", "pref_spread", meta)
            now[0] += 19.0
            second = await refs.reference("u1", "acc1", "005935", "pref_spread", meta)
            self.assertEqual(book_mock.await_count, 1)
            self.assertEqual(first["value"], second["value"])

            # After 20s TTL expires, fetches again.
            now[0] += 2.0
            await refs.reference("u1", "acc1", "005935", "pref_spread", meta)
            self.assertEqual(book_mock.await_count, 2)

        # Errors are not cached so the next tick retries immediately.
        refs.reset()
        flaky = AsyncMock(side_effect=[BrokerError("temporary"), {"price": 226000.0}, {"price": 227000.0}])
        with patch.object(core_cache, "_monotonic", side_effect=lambda: now[0]), \
             patch.object(stock_orders, "book", flaky):
            err_res = await refs.reference("u1", "acc1", "005935", "pref_spread", meta)
            ok_res = await refs.reference("u1", "acc1", "005935", "pref_spread", meta)
            # Different account_id uses a separate cache entry.
            acc2_res = await refs.reference("u1", "acc2", "005935", "pref_spread", meta)
        self.assertIsNone(err_res["value"])
        self.assertEqual(ok_res["value"], 226000.0)
        self.assertEqual(acc2_res["value"], 227000.0)
        self.assertEqual(flaky.await_count, 3)

    async def test_band_history_cache_expires_after_6h(self):
        now = [5000.0]
        history = _load_fixture("spread_history_samsung_elec.json")
        get_mock = AsyncMock(return_value=history)
        meta = {"pair_id": "samsung_elec", "traded_role": "preferred", "pair_role": "common"}
        with patch.object(core_cache, "_monotonic", side_effect=lambda: now[0]), \
             patch.object(external_tools, "_get_json", get_mock):
            await refs.band("pref_spread", meta, "buy")
            now[0] += 6 * 3600 - 1
            await refs.band("pref_spread", meta, "sell")
            self.assertEqual(get_mock.await_count, 1)
            now[0] += 2
            await refs.band("pref_spread", meta, "buy")
            self.assertEqual(get_mock.await_count, 2)

    async def test_band_pref_spread_percentiles_roles_and_sides(self):
        history = _load_fixture("spread_history_samsung_elec.json")
        # Valid spread values: [18, 19, 20, 21, 22, 23, 24, 25, 26, 27] (n=10, n-1=9)
        # p20: pos=1.8 -> 19 + 0.8 = 19.8; p50: pos=4.5 -> 22.5; p80: pos=7.2 -> 25.2
        get_mock = AsyncMock(return_value=history)
        pref_meta = {"pair_id": "samsung_elec", "traded_role": "preferred", "pair_role": "common"}
        common_meta = {"pair_id": "samsung_elec", "traded_role": "common", "pair_role": "preferred"}

        with patch.object(external_tools, "_get_json", get_mock), \
             patch.object(siblings, "base_url", return_value="https://example.test/cps"):
            pref_buy = await refs.band("pref_spread", pref_meta, "buy", current=22.5)
            pref_sell = await refs.band("pref_spread", pref_meta, "sell", current=22.5)
            common_buy = await refs.band("pref_spread", common_meta, "buy")
            common_sell = await refs.band("pref_spread", common_meta, "sell", current=17.0)

        # Cached 6h across calls for the same pair_id.
        get_mock.assert_awaited_once_with("https://example.test/cps/data/history/samsung_elec.json")

        self.assertEqual(pref_buy["metric"], "괴리율")
        self.assertEqual(pref_buy["unit"], "%")
        self.assertEqual(pref_buy["low"], 18.0)
        self.assertEqual(pref_buy["p20"], 19.8)
        self.assertEqual(pref_buy["p50"], 22.5)
        self.assertEqual(pref_buy["p80"], 25.2)
        self.assertEqual(pref_buy["high"], 27.0)
        self.assertEqual(pref_buy["days"], 10)
        self.assertEqual(pref_buy["current"], 22.5)
        self.assertEqual(pref_buy["current_pct"], 50)
        self.assertEqual(pref_buy["default_param"], 25.2)  # preferred buy -> p80

        self.assertEqual(pref_sell["default_param"], 19.8)  # preferred sell -> p20
        self.assertEqual(common_buy["default_param"], 19.8)  # common buy -> p20
        self.assertEqual(common_buy["current"], 27.0)  # fallback to last history value
        self.assertEqual(common_buy["current_pct"], 100)
        self.assertEqual(common_sell["default_param"], 25.2)  # common sell -> p80
        self.assertEqual(common_sell["current_pct"], 0)

    async def test_band_holding_nav_conversion_and_250_window(self):
        history = _load_fixture("holding_history_youngpoong.json")
        # Valid positive ratios: [100, 125, 160, 200, 250, 400, 500, 800, 1000, 200]
        # Converted (10000 / ratio): [100.0, 80.0, 62.5, 50.0, 40.0, 25.0, 20.0, 12.5, 10.0, 50.0]
        # Sorted: [10.0, 12.5, 20.0, 25.0, 40.0, 50.0, 50.0, 62.5, 80.0, 100.0]
        # p20 (pos=1.8): 12.5 + 0.8*(20-12.5) = 18.5
        # p50 (pos=4.5): 40 + 0.5*(50-40) = 45.0
        # p80 (pos=7.2): 62.5 + 0.2*(80-62.5) = 66.0
        with patch.object(external_tools, "_get_json", AsyncMock(return_value=history)), \
             patch.object(siblings, "base_url", return_value="https://example.test/hv"):
            buy_band = await refs.band("holding_nav", {"pair_id": "youngpoong_kz"}, "buy", current=50.0)
            sell_band = await refs.band("holding_nav", {"pair_id": "youngpoong_kz"}, "sell", current=50.0)

        self.assertEqual(buy_band["metric"], "지분가치 대비 가격")
        self.assertEqual(buy_band["unit"], "%")
        self.assertEqual(buy_band["low"], 10.0)
        self.assertEqual(buy_band["p20"], 18.5)
        self.assertEqual(buy_band["p50"], 45.0)
        self.assertEqual(buy_band["p80"], 66.0)
        self.assertEqual(buy_band["high"], 100.0)
        self.assertEqual(buy_band["days"], 10)
        self.assertEqual(buy_band["current_pct"], 70)
        self.assertEqual(buy_band["default_param"], 18.5)
        self.assertEqual(sell_band["default_param"], 66.0)

        # Last 250 finite values truncation test.
        refs.reset()
        long_history = {"spread": [999.0] * 30 + [float(i) for i in range(1, 251)]}
        with patch.object(external_tools, "_get_json", AsyncMock(return_value=long_history)):
            trimmed = await refs.band("pref_spread", {"pair_id": "long_pair", "traded_role": "preferred"}, "buy")
        self.assertEqual(trimmed["days"], 250)
        self.assertEqual(trimmed["low"], 1.0)
        self.assertEqual(trimmed["high"], 250.0)

    async def test_band_none_for_other_kinds_and_http_errors(self):
        self.assertIsNone(await refs.band("fixed", {}, "buy"))
        self.assertIsNone(await refs.band("spac_liquidation", {"value": 2000}, "buy"))
        self.assertIsNone(await refs.band("etf_nav", {}, "buy"))
        self.assertIsNone(await refs.band("pref_spread", {}, "buy"))
        with patch.object(external_tools, "_get_json", AsyncMock(side_effect=httpx.ConnectError("down"))):
            self.assertIsNone(await refs.band("pref_spread", {"pair_id": "samsung_elec"}, "buy"))

    def test_live_metric_and_default_param(self):
        # pref_spread trading preferred: price=175000 (pref), ref=250000 (common) -> 30%
        self.assertAlmostEqual(
            refs.live_metric("pref_spread", {"traded_role": "preferred", "pair_role": "common"}, 175000, 250000),
            30.0,
        )
        # pref_spread trading common: price=250000 (common), ref=175000 (pref) -> 30%
        self.assertAlmostEqual(
            refs.live_metric("pref_spread", {"traded_role": "common", "pair_role": "preferred"}, 250000, 175000),
            30.0,
        )
        # holding_nav: price=65000, ref=100000 -> 65%
        self.assertAlmostEqual(refs.live_metric("holding_nav", {}, 65000, 100000), 65.0)
        self.assertIsNone(refs.live_metric("fixed", {}, 1000, 1000))
        self.assertIsNone(refs.live_metric("pref_spread", {"traded_role": "preferred"}, None, 250000))
        self.assertIsNone(refs.live_metric("holding_nav", {}, 65000, 0))

        sample_band = {"default_param": 24.1}
        self.assertEqual(refs.default_param("fixed", "buy", price=174100, band=None), 174100.0)
        self.assertEqual(refs.default_param("pref_spread", "buy", price=174100, band=sample_band), 24.1)
        self.assertEqual(refs.default_param("holding_nav", "sell", price=65000, band={"default_param": 66.0}), 66.0)
        self.assertIsNone(refs.default_param("pref_spread", "buy", price=174100, band=None))
        self.assertEqual(refs.default_param("spac_liquidation", "buy", price=2000, band=None), 100.0)
        self.assertEqual(refs.default_param("etf_nav", "buy", price=34500, band=None), 0.3)
        self.assertEqual(refs.default_param("etf_nav", "sell", price=34500, band=None), -0.3)

    async def test_as_of_uses_kst(self):
        fixed_now = datetime(2026, 12, 9, 10, 15, 30, tzinfo=KST)
        with patch.object(refs, "now_kst", return_value=fixed_now):
            res = await refs.reference("u1", "acc1", "005935", "fixed", {})
        self.assertEqual(res["as_of"], "2026-12-09T10:15:30+09:00")


if __name__ == "__main__":
    unittest.main()
