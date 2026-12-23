import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from routes import stocks as stocks_route
from services.market import movers as market_movers
from services.market import news as market_news

FIXTURES = Path(__file__).resolve().parent / "fixtures"


class MarketMoversParserTests(unittest.TestCase):
    PAYLOAD = {"stocks": [
        {"itemCode": "005930", "stockName": "삼성전자", "closePrice": "183,900", "fluctuationsRatio": "2.79",
         "marketValue": "10,751,306"},
        {"itemCode": "000660", "stockName": "값 없음", "closePrice": "1", "fluctuationsRatio": None},
        {"itemCode": "035420", "stockName": "NAVER", "closePrice": "200,000", "fluctuationsRatio": "-1.50",
         "marketValue": "300,000"},
        {"itemCode": "00088K", "stockName": "한화3우B", "closePrice": "40,000", "fluctuationsRatio": "0.00"},
    ]}

    def test_parse_ranking(self):
        rows = market_movers._parse_ranking(self.PAYLOAD, "marketValue")
        self.assertEqual(rows[0], {"rank": "1", "code": "005930", "name": "삼성전자", "price": "183,900",
                                   "change_pct": "+2.79%", "direction": "up", "metric": "10,751,306"})
        self.assertEqual([(r["rank"], r["change_pct"], r["direction"]) for r in rows[1:]],
                         [("2", "-1.50%", "down"), ("3", "0.00%", "flat")])

    def test_parse_without_metric_and_empty(self):
        self.assertNotIn("metric", market_movers._parse_ranking(self.PAYLOAD)[0])
        self.assertEqual(market_movers._parse_ranking({}), [])


class MarketMoversFetchTests(unittest.IsolatedAsyncioTestCase):
    async def test_kind_and_market_pick_upstream_url(self):
        market_movers._movers_cache.clear()
        fetch = AsyncMock(return_value=MarketMoversParserTests.PAYLOAD)
        with patch.object(market_movers, "_get_json", new=fetch):
            await market_movers.fetch_market_movers("falling", "kosdaq")
            rows = await market_movers.fetch_market_movers("market_cap", "kospi", 1)
        self.assertEqual(len(rows), 1)
        self.assertIn("/stocks/down/KOSDAQ?", fetch.await_args_list[0].args[0])
        self.assertIn("/stocks/marketValue/KOSPI?", fetch.await_args_list[1].args[0])
        market_movers._movers_cache.clear()


class SectorParserTests(unittest.TestCase):
    def test_parse_sectors_signs_sorts_and_skips_incomplete(self):
        rows = market_movers._parse_sectors({"groups": [
            {"no": 318, "name": "종이와목재", "changeRate": "-1.10"},
            {"no": 278, "name": "반도체와반도체장비", "changeRate": "3.53"},
            {"no": 1, "name": "보합", "changeRate": "0.00"},
            {"no": 2, "name": "값 없음", "changeRate": None},
        ]})
        self.assertEqual(rows, [
            {"name": "반도체와반도체장비", "code": "278", "change_pct": "+3.53%", "direction": "up"},
            {"name": "보합", "code": "1", "change_pct": "0.00%", "direction": "flat"},
            {"name": "종이와목재", "code": "318", "change_pct": "-1.10%", "direction": "down"},
        ])

    def test_parse_empty_payload(self):
        self.assertEqual(market_movers._parse_sectors({}), [])


class InvestorFlowsParserTests(unittest.TestCase):
    def _trend_html(self) -> str:
        return (FIXTURES / "naver_investor_trend.html").read_text(encoding="utf-8")

    def test_parse_investor_trend_first_row(self):
        row = market_movers._parse_investor_trend(self._trend_html())
        self.assertIsNotNone(row)
        self.assertEqual(row["date"], "26.05.29")
        # 개인/외국인/기관계 순서 + 부호로 방향 판정
        self.assertEqual(row["individual"]["value"], "-14,054")
        self.assertEqual(row["individual"]["direction"], "down")
        self.assertEqual(row["foreign"]["direction"], "down")
        self.assertEqual(row["institution"]["value"], "23,688")
        self.assertEqual(row["institution"]["direction"], "up")

    def test_flow_direction_helper(self):
        self.assertEqual(market_movers._flow_dir("23,688"), "up")
        self.assertEqual(market_movers._flow_dir("-1,000"), "down")
        self.assertEqual(market_movers._flow_dir("0"), "flat")
        self.assertEqual(market_movers._flow_dir(""), "flat")

    def test_parse_investor_trend_missing(self):
        self.assertIsNone(market_movers._parse_investor_trend(""))
        self.assertIsNone(market_movers._parse_investor_trend("<table class='type_1'></table>"))


class MarketSummaryRouteTests(unittest.IsolatedAsyncioTestCase):
    async def test_market_summary_keeps_full_dashboard_catalog_request(self):
        captured = []

        async def fake_fetch_indicators(codes):
            captured.extend(codes)
            return {code: {"value": "1.00"} for code in codes}

        codes = [f"C{i:03d}" for i in range(70)] + ["JP_BASE", "ES10Y", "ID10Y", "BR10Y"]
        with patch("services.market.indicators.fetch_indicators", new=AsyncMock(side_effect=fake_fetch_indicators)):
            result = await stocks_route.market_summary(",".join(codes))

        self.assertIn("JP_BASE", captured)
        self.assertIn("ES10Y", captured)
        self.assertIn("ID10Y", captured)
        self.assertIn("BR10Y", captured)
        self.assertEqual(result["BR10Y"]["value"], "1.00")


class MarketNewsParserTests(unittest.TestCase):
    def test_parse_news(self):
        rows = market_news._parse_news([
            {"oid": "009", "aid": "0005781588", "ohnm": "매일경제", "tit": "&quot;성장주&quot; <b>강세</b>",
             "dt": "20261223090408", "subcontent": "요약\n 본문"},
            {"oid": "javascript:", "aid": "1", "tit": "잘못된 기사 번호"},
            {"oid": "009", "aid": "1", "tit": ""},
        ])
        self.assertEqual(rows, [{
            "title": '"성장주" 강세', "url": "https://n.news.naver.com/mnews/article/009/0005781588",
            "source": "매일경제", "date": "2026-12-23 09:04:08", "summary": "요약 본문",
        }])

    def test_parse_empty_news(self):
        self.assertEqual(market_news._parse_news([]), [])
        self.assertEqual(market_news._parse_news({"error": "x"}), [])


class MarketMoversEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def test_endpoint_returns_items_and_clamps_limit(self):
        fake = AsyncMock(return_value=[{"rank": "1", "code": "005930", "name": "삼성전자",
                                        "price": "317,000", "change_pct": "+5.84%", "direction": "up"}])
        # The endpoint imports services.market.movers lazily, so patching the
        # module's fetch is what intercepts it.
        with patch.object(market_movers, "fetch_market_movers", new=fake):
            result = await stocks_route.get_market_movers(kind="market_cap", market="kospi", limit=999)
        self.assertEqual(result["kind"], "market_cap")
        self.assertEqual(result["market"], "kospi")
        self.assertEqual(result["items"][0]["code"], "005930")
        # limit clamped to <= 30
        self.assertLessEqual(fake.await_args.args[2], 30)

    async def test_sectors_endpoint_returns_items_and_clamps_limit(self):
        fake = AsyncMock(return_value=[{"name": "전자제품", "change_pct": "+29.19%", "direction": "up"}])
        with patch.object(market_movers, "fetch_sectors", new=fake):
            result = await stocks_route.get_market_sectors(limit=999)
        self.assertEqual(result["sectors"][0]["name"], "전자제품")
        self.assertLessEqual(fake.await_args.args[0], 40)

    async def test_news_endpoint_returns_items_and_clamps_limit(self):
        fake = AsyncMock(return_value=[{"title": "헤드라인", "url": "https://finance.naver.com/x",
                                        "source": "언론사", "date": "2026-05-30", "summary": "요약"}])
        with patch.object(market_news, "fetch_market_news", new=fake):
            result = await stocks_route.get_market_news(limit=999)
        self.assertEqual(result["news"][0]["title"], "헤드라인")
        self.assertLessEqual(fake.await_args.args[0], 20)

    async def test_investor_flows_endpoint(self):
        payload = {"kospi": {"date": "26.05.29",
                             "individual": {"value": "-14,054", "direction": "down"},
                             "foreign": {"value": "-10,421", "direction": "down"},
                             "institution": {"value": "23,688", "direction": "up"}}}
        fake = AsyncMock(return_value=payload)
        with patch.object(market_movers, "fetch_investor_flows", new=fake):
            result = await stocks_route.get_investor_flows()
        self.assertEqual(result["flows"]["kospi"]["institution"]["direction"], "up")


if __name__ == "__main__":
    unittest.main()
