"""조건 알림 AI 분석 — 옵션 저장, 엔진 연결, 근거 수집·생성·폴백."""

from __future__ import annotations

import asyncio
import json
import unittest
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, patch

from _harness import TempDbMixin
from test_notifications import NotificationHarness, _seed_user_and_holding

from domain.timeutil import KST
from repositories import ai_usage as ai_usage_repo
from repositories import notifications as notifications_repo
from services.market.sources import google_news, naver_stock
from services.notifications import alert_analysis, alert_delivery, channels, engine

ALERTS = "/api/notifications/alerts"
OPEN_ALWAYS = {"enabled": False, "start": "21:00", "end": "08:00", "mode": "skip"}
SECTIONS = [("알림", ["trigger"]), ("시장", ["KOSPI 3,000 (+1.00%)"]), ("최근 뉴스", ["12/22 A사: 대형 수주"])]


class AlertOptionApiTests(NotificationHarness):
    async def test_option_roundtrip_and_default_off(self):
        resp = await self.client.post(ALERTS, json={"alert_type": "daily_change_abs", "threshold": 5})
        self.assertEqual(resp.json()["ai_analysis"], 0)
        # 같은 singleton 을 켜면 저장되고, 이 옵션을 모르는 호출은 선택을 지우지 않는다.
        resp = await self.client.post(ALERTS, json={"alert_type": "daily_change_abs", "threshold": 5, "ai_analysis": True})
        self.assertEqual(resp.json()["ai_analysis"], 1)
        resp = await self.client.post(ALERTS, json={"alert_type": "daily_change_abs", "threshold": 7})
        self.assertEqual((resp.json()["ai_analysis"], resp.json()["threshold"]), (1, 7))
        resp = await self.client.post(ALERTS, json={"alert_type": "daily_change_abs", "threshold": 7, "ai_analysis": False})
        self.assertEqual(resp.json()["ai_analysis"], 0)

    async def test_toggle_keeps_fired_state(self):
        rule = (await self.client.post(ALERTS, json={"alert_type": "daily_change_abs", "threshold": 5})).json()
        state = json.dumps({"005930": {"armed": False, "fired": "2026-12-22"}})
        await notifications_repo.set_portfolio_alert_state_json(rule["id"], state)
        resp = await self.client.put(f"{ALERTS}/{rule['id']}", json={"ai_analysis": True})
        self.assertEqual(resp.json()["ai_analysis"], 1)
        self.assertEqual(resp.json()["state_json"], state)

    async def test_unsupported_type_rejected(self):
        resp = await self.client.post(ALERTS, json={"alert_type": "disclosure_new_all", "ai_analysis": True})
        self.assertEqual(resp.status_code, 400)
        rule = (await self.client.post(ALERTS, json={"alert_type": "disclosure_new_all"})).json()
        resp = await self.client.put(f"{ALERTS}/{rule['id']}", json={"ai_analysis": True})
        self.assertEqual(resp.status_code, 400)


class EngineScheduleTests(TempDbMixin):
    async def seed(self) -> None:
        await _seed_user_and_holding()
        await notifications_repo.upsert_notification_channel("u1", "telegram", config={"chat_id": "1", "bot_token": "t"})
        await alert_delivery.save_settings("u1", OPEN_ALWAYS)

    async def _evaluate(self, quote: dict) -> tuple[list, list, AsyncMock]:
        with patch.object(engine, "_safe_quote", AsyncMock(return_value=quote)), \
             patch.object(engine, "_portfolio_nav", AsyncMock(return_value=2_000.0)), \
             patch.object(channels, "dispatch", AsyncMock(return_value=1)) as sent, \
             patch.object(alert_analysis, "_spawn") as spawn:
            await engine.evaluate_user("u1")
        return spawn.call_args_list, sent.call_args_list, sent

    async def _rule(self, **extra) -> int:
        fields = {"scope": "all_stocks", "alert_type": "daily_change_abs", "threshold": 5.0, "ai_analysis": True, **extra}
        return await notifications_repo.create_portfolio_alert("u1", **fields)

    async def test_blanket_daily_alert_schedules_once(self):
        await self._rule(note="비밀 메모")
        quote = {"price": 1070, "change_pct": 7.0}
        spawned, sent, _ = await self._evaluate(quote)
        self.assertEqual(len(sent), 1)
        self.assertEqual(len(spawned), 1)
        self.assertEqual(spawned[0].kwargs["header"], "🤖 [삼성전자] AI 분석 (+7.00%)")
        self.assertEqual(spawned[0].kwargs["dedupe_key"], "alert-ai:daily:005930:5")
        spawned, sent, _ = await self._evaluate(quote)
        self.assertEqual((spawned, sent), ([], []))

    async def test_option_off_schedules_nothing(self):
        await self._rule(ai_analysis=False)
        spawned, sent, _ = await self._evaluate({"price": 1070, "change_pct": 7.0})
        self.assertEqual((len(sent), spawned), (1, []))

    async def test_price_rule_keeps_note_out_of_evidence(self):
        await self._rule(scope="stock", stock_code="005930", alert_type="price_above", threshold=1000.0, note="비밀 메모")
        with patch.object(alert_analysis, "collect_stock_evidence", new=lambda *args: args):
            spawned, sent, _ = await self._evaluate({"price": 1070, "change_pct": 7.0})
            code, name, quote, trigger = spawned[0].kwargs["collect"]()
        self.assertIn("비밀 메모", sent[0].args[1])
        self.assertNotIn("비밀 메모", trigger)
        self.assertIn("지정가 알림", trigger)
        self.assertEqual((code, name, quote["change_pct"]), ("005930", "삼성전자", 7.0))

    async def test_portfolio_rule_schedules_portfolio_analysis(self):
        await self._rule(scope="portfolio", alert_type="nav_above", threshold=1000.0)
        spawned, _, _ = await self._evaluate({"price": 1070, "change_pct": 7.0})
        self.assertEqual(spawned[0].kwargs["guard_key"], "portfolio")


class RunTests(TempDbMixin):
    async def seed(self) -> None:
        await _seed_user_and_holding()
        await alert_delivery.save_settings("u1", OPEN_ALWAYS)
        self.rule = {"id": await notifications_repo.create_portfolio_alert(
            "u1", scope="all_stocks", alert_type="daily_change_abs", threshold=5.0, ai_analysis=True), "ai_analysis": 1}
        await notifications_repo.upsert_notification_channel("u1", "telegram", config={"chat_id": "1", "bot_token": "t"})
        alert_analysis._recent.clear()

    async def _schedule(self, llm: AsyncMock, code="005930", times=1) -> AsyncMock:
        with patch.object(alert_analysis, "collect_stock_evidence", AsyncMock(return_value=SECTIONS)), \
             patch.object(alert_analysis.ai_client, "post_chat_completion", llm), \
             patch.object(channels, "dispatch", AsyncMock(return_value=1)) as sent:
            for _ in range(times):
                alert_analysis.schedule_stock(
                    "u1", self.rule, code=code, name="삼성전자", quote={"change_pct": -6.1}, trigger="t", dedupe_key="k")
            await asyncio.gather(*alert_analysis._tasks)
        return sent

    async def test_sends_analysis_once_per_stock(self):
        llm = AsyncMock(return_value={"content": "📌 결론\n- **원인** https://x.test/a", "finish_reason": "stop"})
        sent = await self._schedule(llm, times=2)
        self.assertEqual((llm.await_count, sent.await_count), (1, 1))
        self.assertEqual(sent.call_args.args[1], "🤖 [삼성전자] AI 분석 (-6.10%)\n\n📌 결론\n• 원인")
        prompt = llm.call_args.kwargs["payload"]["messages"][1]["content"]
        self.assertIn("대형 수주", prompt)
        self.assertEqual(llm.call_args.kwargs["feature"], "alert_analysis")

    async def test_llm_failure_and_truncation_send_evidence(self):
        for index, llm in enumerate((
            AsyncMock(side_effect=alert_analysis.ai_client.OpenRouterError("HTTP 403")),
            AsyncMock(return_value={"content": "반쪽", "finish_reason": "length"}),
            AsyncMock(return_value={"content": "", "finish_reason": "stop"}),
        )):
            sent = await self._schedule(llm, code=f"00000{index}")
            text = sent.call_args.args[1]
            self.assertIn("AI 분석을 만들지 못했습니다", text)
            self.assertIn("대형 수주", text)
            self.assertNotIn("반쪽", text)

    async def test_daily_limit_skips_llm(self):
        await ai_usage_repo.insert_ai_usage_event(
            google_sub="u1", feature="alert_analysis", model="m", model_profile=None, input_tokens=1, output_tokens=1,
            cost_usd=0.01, latency_ms=1, ok=True, error=None)
        llm = AsyncMock()
        with patch.dict("os.environ", {"ALERT_AI_DAILY_MAX": "1"}):
            sent = await self._schedule(llm)
        llm.assert_not_awaited()
        self.assertIn("한도", sent.call_args.args[1])

    async def test_quiet_hours_skip_costs_nothing_and_defer_queues(self):
        llm = AsyncMock(return_value={"content": "📌 결론", "finish_reason": "stop"})
        quiet = {"enabled": True, "start": "00:00", "end": "23:59", "mode": "skip"}
        with patch.object(alert_delivery, "is_quiet", return_value=True):
            await alert_delivery.save_settings("u1", quiet)
            sent = await self._schedule(llm)
            self.assertEqual((llm.await_count, sent.await_count), (0, 0))
            await alert_delivery.save_settings("u1", {**quiet, "mode": "defer"})
            sent = await self._schedule(llm)
        self.assertEqual((llm.await_count, sent.await_count), (1, 0))
        pending = await notifications_repo.list_pending_portfolio_alerts("u1")
        self.assertIn("AI 분석", pending[0]["message"])

    async def test_shutdown_cancels_running_analysis(self):
        with patch.object(alert_analysis, "collect_stock_evidence", AsyncMock(side_effect=lambda *a: asyncio.sleep(60))):
            alert_analysis.schedule_stock(
                "u1", self.rule, code="005930", name="삼성전자", quote={}, trigger="t", dedupe_key="k")
            await asyncio.sleep(0)
            await asyncio.wait_for(alert_analysis.shutdown(), timeout=2)
            await asyncio.sleep(0)
        self.assertFalse(alert_analysis._tasks)


class EvidenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_stock_evidence_survives_source_failures(self):
        now = datetime(2026, 12, 22, 10, 30, tzinfo=KST)
        profile = {"industry_code": "278", "peers": [{"code": "000660", "name": "SK하이닉스", "change_pct": "-4.10"}],
                   "flows": [{"date": "20261221", "foreign": "+10", "institution": "-5", "individual": "-5"}]}
        fetch_quote = AsyncMock(return_value={"change_pct": 3.0})
        with patch.object(alert_analysis, "now_kst", return_value=now), \
             patch.object(alert_analysis.corp_codes, "get_corp_name", AsyncMock(return_value="한화")) as corp_name, \
             patch.object(alert_analysis.naver_stock, "fetch_profile", AsyncMock(return_value=profile)), \
             patch.object(alert_analysis.market_movers, "fetch_sectors",
                          AsyncMock(return_value=[{"name": "반도체", "code": "278", "change_pct": "-3.00%"}])), \
             patch.object(alert_analysis.market_indicators, "fetch_indicators", AsyncMock(side_effect=RuntimeError("down"))), \
             patch.object(alert_analysis.google_news, "search", AsyncMock(return_value=[
                 {"title": "[특징주] 한화 급등", "outlet": "A", "published_at": now - timedelta(hours=1)}])), \
             patch.object(alert_analysis.stock_timeline, "get_stock_timeline", AsyncMock(return_value={"items": [
                 {"type": "disclosure", "date": "2026-12-21", "time": "", "title": "단일판매ㆍ공급계약체결", "source": "한화"},
                 {"type": "disclosure", "date": "2026-10-01", "time": "", "title": "오래된 공시", "source": "한화"}]})), \
             patch.object(alert_analysis.runtime_quotes, "fetch_quote", fetch_quote):
            text = alert_analysis.evidence_text(
                await alert_analysis.collect_stock_evidence("00088K", "한화3우B", {"change_pct": 7.1}, "알림 원문"))
        corp_name.assert_awaited_with("000880")  # 우선주는 본주로 뉴스·공시·시세를 찾는다
        fetch_quote.assert_awaited_with("000880")
        for expected in ("보통주 전일 대비 +3.00%", "반도체 업종 -3.00%", "SK하이닉스 -4.10%", "한화 급등",
                         "12/21: 단일판매ㆍ공급계약체결", "12/21 외국인 +10주", "국내 정규장 진행 중"):
            self.assertIn(expected, text)
        self.assertNotIn("오래된 공시", text)
        self.assertNotIn("[시장]", text)

    async def test_market_change_hidden_before_session(self):
        rows = {"KOSPI": {"value": "5,000", "change_pct": "0.00%", "direction": "flat"},
                "SPX": {"value": "7,000", "change_pct": "-0.42%", "direction": "down"}}
        with patch.object(alert_analysis.market_indicators, "fetch_indicators", AsyncMock(return_value=rows)):
            before = await alert_analysis._market_lines(False)
            after = await alert_analysis._market_lines(True)
        self.assertEqual(before[0], "KOSPI 5,000")
        self.assertIn("(0.00%)", after[0])
        self.assertIn("(-0.42%)", before[1])

    def test_session_basis(self):
        day = datetime(2026, 12, 22, 8, 30, tzinfo=KST)
        self.assertFalse(alert_analysis.session_basis(day)[0])
        self.assertTrue(alert_analysis.session_basis(day.replace(hour=9))[0])
        self.assertIn("마감 후", alert_analysis.session_basis(day.replace(hour=16))[1])
        self.assertIn("휴장일", alert_analysis.session_basis(day.replace(day=20))[1])

    def test_contributors_rank_by_impact(self):
        items = [{"stock_code": "A", "quantity": 1}, {"stock_code": "B", "quantity": 100},
                 {"stock_code": "CASH_KRW", "quantity": 1000}, {"stock_code": "X", "quantity": 1}]
        quotes = {"A": {"price": 120, "change_pct": 20}, "B": {"price": 95, "change_pct": -5}, "CASH_KRW": {"price": 1}}
        rows, base = alert_analysis.contributors(items, quotes)
        self.assertEqual([row["code"] for row in rows], ["B", "A"])
        self.assertAlmostEqual(base, 100 + 10_000 + 1000)
        self.assertAlmostEqual(rows[0]["contribution"], -500 / 11_100 * 100)

    def test_news_lines_drop_old_undated_and_duplicate(self):
        now = datetime(2026, 12, 22, 10, 0, tzinfo=KST)
        rows = [{"title": "같은 제목", "outlet": "A", "published_at": now - timedelta(hours=2)},
                {"title": "같은  제목!", "outlet": "B", "published_at": now},
                {"title": "옛 기사", "outlet": "C", "published_at": now - timedelta(days=9)},
                {"title": "시각 모름", "outlet": "D", "published_at": None},
                {"title": "새 기사", "outlet": "E", "published_at": now - timedelta(hours=1)}]
        self.assertEqual(alert_analysis.news_lines(rows, now=now), ["12/22 09:00 E: 새 기사", "12/22 08:00 A: 같은 제목"])

    def test_clean_output_caps_length_at_line(self):
        text = alert_analysis.clean_output("\n".join(["가" * 400] * 6))
        self.assertLessEqual(len(text), alert_analysis.MAX_TEXT_CHARS)
        self.assertTrue(all(len(line) == 400 for line in text.splitlines()))


class ProviderParserTests(unittest.TestCase):
    def test_google_rss(self):
        rows = google_news.parse_rss(
            "<rss><channel><item><title>[특징주] A 급등 - 신문</title><pubDate>Tue, 22 Dec 2026 01:23:00 GMT</pubDate>"
            "<source url='https://x'>신문</source></item><item><title>날짜 없음</title></item></channel></rss>")
        self.assertEqual((rows[0]["title"], rows[0]["outlet"]), ("[특징주] A 급등", "신문"))
        self.assertEqual(rows[0]["published_at"], datetime(2026, 12, 22, 10, 23, tzinfo=KST))
        self.assertIsNone(rows[1]["published_at"])

    def test_naver_profile_domestic_world_and_empty(self):
        peer = {"reutersCode": "MSFT.O", "stockName": "마이크로소프트", "fluctuationsRatio": "0.03"}
        own = {"reutersCode": "GOOGL.O", "stockName": "알파벳", "fluctuationsRatio": "1.00"}
        world = naver_stock.parse_profile({"industryCompareInfo": {"globalStocks": [peer, own]}}, "GOOGL.O")
        self.assertEqual([row["name"] for row in world["peers"]], ["마이크로소프트"])
        self.assertEqual(
            naver_stock.parse_profile({"industryCode": None, "industryCompareInfo": None, "dealTrendInfos": None}, "1"),
            {"industry_code": "", "peers": [], "flows": []})

    def test_world_news(self):
        rows = naver_stock.parse_world_news([{"tit": "제목", "ohnm": "로이터", "dt": "20261223074950", "subcontent": "본문"}, {}])
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["published_at"].hour, 7)


if __name__ == "__main__":
    unittest.main()
