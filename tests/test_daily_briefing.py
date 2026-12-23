"""AI 데일리 브리핑 테스트.

* 컨텍스트 조립 — 시드된 임시 DB의 스냅샷/공시 리뷰/위키 항목에서 어제 NAV
  변화·기여 종목·신규 피드가 올바로 모이는지 (LLM 없음, 순수 데이터).
* 템플릿 폴백 — LLM(HTTP) 실패 시에도 발송 가능한 본문이 나오고, usage
  ledger 에 feature='daily_briefing' 실패 행이 남는지 (실제 ai_client 경로,
  httpx 만 모킹).
* 옵트인 필터링 / 사용자별 오류 격리 — send_briefings 배치 시멘틱.
* 내부 엔드포인트 인증 — loopback 전용 가드.
"""

from __future__ import annotations

import unittest
from datetime import date, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from _harness import TempDbMixin
from fastapi import HTTPException
from starlette.requests import Request

from repositories import app_settings as app_settings_repo
from repositories import dart_review as dart_review_repo
from repositories import db as db_repo
from repositories import snapshots as snapshots_repo
from repositories import system_events as system_events_repo
from repositories import user_settings as user_settings_repo
from repositories import wiki as wiki_repo
from routes import internal
from services import daily_briefing


def _section_headers(text: str) -> list[str]:
    """제목 줄만 추린다 — 첫 줄(브리핑 타이틀)과 '• ' 항목 줄, 빈 줄은 제외."""
    return [
        line
        for line in text.splitlines()[1:]
        if line.strip() and not line.startswith(daily_briefing.BULLET)
    ]


def _request(path: str = "/", headers: dict[str, str] | None = None, client_host: str = "127.0.0.1") -> Request:
    encoded = [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in (headers or {}).items()
    ]
    scope = {
        "type": "http",
        "method": "POST",
        "path": path,
        "headers": encoded,
        "query_string": b"",
        "client": (client_host, 12345),
        "server": ("testserver", 80),
        "scheme": "http",
    }
    return Request(scope)


class DailyBriefingHarness(TempDbMixin):
    async def _seed_user(self, sub: str = "u1") -> None:
        db = await db_repo.get_db()
        await db.execute(
            "INSERT OR IGNORE INTO users (google_sub, email, name, picture, email_verified, created_at, last_login_at)"
            " VALUES (?, 'e@x', 'U', '', 1, 't', 't')",
            (sub,),
        )
        for code, name in (("005930", "삼성전자"), ("000660", "SK하이닉스")):
            await db.execute(
                "INSERT OR IGNORE INTO user_portfolio (google_sub, stock_code, stock_name, quantity, avg_price, created_at, updated_at)"
                " VALUES (?, ?, ?, 10, 1000, 't', 't')",
                (sub, code, name),
            )
        await db.commit()

    async def _seed_snapshots(self, sub: str = "u1") -> tuple[str, str]:
        d_prev = (date.today() - timedelta(days=2)).isoformat()
        d_last = (date.today() - timedelta(days=1)).isoformat()
        await snapshots_repo.save_snapshot(sub, d_prev, 1_000_000, 900_000, 1000.0, 1000.0)
        await snapshots_repo.save_snapshot(sub, d_last, 1_050_000, 900_000, 1050.0, 1000.0)
        await snapshots_repo.save_stock_snapshots(sub, d_prev, [
            {"stock_code": "005930", "market_value": 500_000, "quantity": 500},
            {"stock_code": "000660", "market_value": 300_000, "quantity": 300},
            {"stock_code": "CASH_KRW", "market_value": 200_000},
        ])
        await snapshots_repo.save_stock_snapshots(sub, d_last, [
            {"stock_code": "005930", "market_value": 570_000, "quantity": 500},
            {"stock_code": "000660", "market_value": 280_000, "quantity": 300},
            {"stock_code": "CASH_KRW", "market_value": 200_000},
        ])
        return d_prev, d_last


class BriefingContextTests(DailyBriefingHarness):
    async def _build_settlement_context(self):
        db = await db_repo.get_db()
        await db.execute("UPDATE portfolio_snapshots SET price_basis='regular_close_v1'")
        await db.commit()
        with patch.object(daily_briefing.time_windows, "today_kst_date", return_value=date.today() - timedelta(days=1)), \
              patch.object(daily_briefing, "_fetch_today_portfolio_block", new=AsyncMock(return_value=None)), \
             patch.object(daily_briefing, "_fetch_domestic_market_block", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing, "_fetch_market_flow_block", new=AsyncMock(return_value=[])):
            return await daily_briefing.build_briefing_context("u1", "market_close")

    async def test_context_assembly_from_seeded_db(self):
        await self._seed_user()
        d_prev, d_last = await self._seed_snapshots()
        now = datetime.now().replace(hour=23).isoformat()
        await dart_review_repo.save_dart_report_review({
            "stock_code": "005930",
            "corp_code": "c1",
            "corp_name": "삼성전자",
            "rcept_no": "20260609000001",
            "report_name": "분기보고서 (2026.03)",
            "report_date": d_last,
            "created_at": now,
        })
        await wiki_repo.save_wiki_entry({
            "stock_code": "000660",
            "source_type": "report_pdf",
            "source_ref": "sha-1",
            "report_date": d_last,
            "firm": "한국증권",
            "title": "HBM 사이클 점검",
            "recommendation": "매수",
            "target_price": 300000,
            "summary_md": "s",
            "key_points_md": "k",
            "model": "m",
            "tokens_in": 1,
            "tokens_out": 1,
            "created_at": now,
        })

        calendar_payload = {"events": [{
            "time": "21:30", "country_name": "미국", "flag": "🇺🇸",
            "event": "소비자물가지수(CPI)", "importance": "high",
        }]}
        price_rows = {
            "005930": [{"date": d_prev, "close": 1000}, {"date": d_last, "close": 1020}],
            "000660": [{"date": d_prev, "close": 1000}, {"date": d_last, "close": 970}],
        }
        with patch("services.market.economic_calendar.fetch_economic_calendar", new=AsyncMock(return_value=calendar_payload)), \
             patch.object(daily_briefing.ai_analysis, "market_summary_lines", new=AsyncMock(return_value=["- KOSPI: 2900 (+0.5%)"])), \
             patch.object(daily_briefing.market_indicators, "fetch_indicators", new=AsyncMock(return_value={})), \
             patch.object(daily_briefing.close_price_client, "get_daily_prices_batch", new=AsyncMock(return_value=price_rows)) as prices:
            ctx = await self._build_settlement_context()

        # 어제 NAV 변화 (금액·%)
        self.assertEqual(ctx["nav"]["date"], d_last)
        self.assertEqual(ctx["nav"]["prev_date"], d_prev)
        self.assertAlmostEqual(ctx["nav"]["change_krw"], 50_000)
        self.assertAlmostEqual(ctx["nav"]["change_pct"], 5.0)
        # 기여 상위/하위 — 현금성 코드 제외, 기여액 = 보유 수량(mv/price) × 주당 일 변동
        top_codes = [m["stock_code"] for m in ctx["movers"]["top"]]
        bottom_codes = [m["stock_code"] for m in ctx["movers"]["bottom"]]
        self.assertEqual(top_codes, ["005930"])
        self.assertEqual(bottom_codes, ["000660"])
        self.assertEqual(ctx["movers"]["top"][0]["stock_name"], "삼성전자")
        self.assertAlmostEqual(ctx["movers"]["top"][0]["change_krw"], 70_000)
        self.assertAlmostEqual(ctx["movers"]["top"][0]["change_pct"], 14.0)
        self.assertAlmostEqual(ctx["movers"]["bottom"][0]["change_krw"], -20_000)
        self.assertAlmostEqual(ctx["movers"]["bottom"][0]["change_pct"], -20_000 / 300_000 * 100)
        self.assertNotIn("CASH_KRW", top_codes + bottom_codes)
        prices.assert_not_awaited()
        # 신규 공시 리뷰 / 리포트
        self.assertEqual(ctx["filings"][0]["report_name"], "분기보고서 (2026.03)")
        self.assertEqual(ctx["reports"][0]["title"], "HBM 사이클 점검")
        self.assertEqual(ctx["reports"][0]["stock_name"], "SK하이닉스")
        # 오늘 경제 일정 + 시장 지표
        self.assertEqual(ctx["calendar"][0]["event"], "소비자물가지수(CPI)")
        self.assertIn("- KOSPI: 2900 (+0.5%)", ctx["market"])

        # 템플릿 렌더도 핵심 수치를 담는다 (LLM 폴백 본문)
        text = daily_briefing.render_template_briefing(ctx)
        self.assertTrue(text.startswith("🔔 클로징 브리핑"))
        self.assertIn("삼성전자", text)
        self.assertIn("SK하이닉스", text)
        self.assertNotIn("[000660]", text)
        self.assertIn("총평가 1,050,000", text)
        self.assertNotIn("총평가 1,050,000원", text)
        self.assertIn("+5.00%", text)
        self.assertIn("원화 단가 +14.0%", text)

    async def test_movers_use_common_quantity_and_exclude_new_purchases(self):
        """기여액은 양일 공통 수량 기준 — 매도분과 신규 매수분은 제외한다."""
        await self._seed_user()
        d_prev = (date.today() - timedelta(days=2)).isoformat()
        d_last = (date.today() - timedelta(days=1)).isoformat()
        await snapshots_repo.save_snapshot("u1", d_prev, 1_000_000, 900_000, 1000.0, 1000.0)
        await snapshots_repo.save_snapshot("u1", d_last, 1_050_000, 900_000, 1050.0, 1000.0)
        # 005930 은 대부분 매도(500주 → 50주), 000660 은 어제 신규 매수(1,000주).
        await snapshots_repo.save_stock_snapshots("u1", d_prev, [
            {"stock_code": "005930", "market_value": 500_000, "quantity": 500},
        ])
        await snapshots_repo.save_stock_snapshots("u1", d_last, [
            {"stock_code": "005930", "market_value": 51_000, "quantity": 50},
            {"stock_code": "000660", "market_value": 970_000, "quantity": 1000},
        ])
        price_rows = {
            "005930": [{"date": d_prev, "close": 1000}, {"date": d_last, "close": 1020}],
            "000660": [{"date": d_prev, "close": 1000}, {"date": d_last, "close": 970}],
        }
        with patch("services.market.economic_calendar.fetch_economic_calendar", new=AsyncMock(return_value={"events": []})), \
             patch.object(daily_briefing.ai_analysis, "market_summary_lines", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing.market_indicators, "fetch_indicators", new=AsyncMock(return_value={})), \
             patch.object(daily_briefing.close_price_client, "get_daily_prices_batch", new=AsyncMock(return_value=price_rows)) as prices:
            ctx = await self._build_settlement_context()

        # 신규 매수 종목은 기여도 및 종가 조회 대상에서 제외한다.
        prices.assert_not_awaited()
        top = ctx["movers"]["top"]
        bottom = ctx["movers"]["bottom"]
        # 매도 후 남은 50주(51,000/1,020) × +20원 = +1,000 — 전일 평가액(500주) 기준 +10,000 이 아니다.
        self.assertEqual([m["stock_code"] for m in top], ["005930"])
        self.assertAlmostEqual(top[0]["change_krw"], 1_000)
        # 전일 보유가 없는 신규 매수의 하루 전체 가격변동을 손익으로 잡지 않는다.
        self.assertEqual(bottom, [])
        self.assertIn("공통 보유 수량", daily_briefing.render_template_briefing(ctx))

    async def test_movers_fall_back_to_quantity_adjusted_unit_prices(self):
        await self._seed_user()
        await self._seed_snapshots()
        with patch("services.market.economic_calendar.fetch_economic_calendar", new=AsyncMock(return_value={"events": []})), \
             patch.object(daily_briefing.ai_analysis, "market_summary_lines", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing.market_indicators, "fetch_indicators", new=AsyncMock(return_value={})), \
             patch.object(daily_briefing.close_price_client, "get_daily_prices_batch", new=AsyncMock(return_value={})):
            ctx = await self._build_settlement_context()

        top = ctx["movers"]["top"]
        bottom = ctx["movers"]["bottom"]
        self.assertEqual([m["stock_code"] for m in top], ["005930"])
        self.assertEqual([m["stock_code"] for m in bottom], ["000660"])
        self.assertEqual(top[0]["basis"], "snapshot_price")
        self.assertEqual(bottom[0]["basis"], "snapshot_price")
        self.assertEqual(ctx["diagnostics"]["price_change_codes"], 0)
        self.assertEqual(ctx["diagnostics"]["mover_value_fallbacks"], 0)
        self.assertEqual(ctx["diagnostics"]["mover_snapshot_price_fallbacks"], 2)
        text = daily_briefing.render_template_briefing(ctx)
        self.assertIn("원화 단가 +14.0%", text)

    async def test_missing_quotes_do_not_rank_purchase_principal_as_a_gain(self):
        await self._seed_user()
        d_prev, d_last = await self._seed_snapshots()
        await snapshots_repo.save_stock_snapshots("u1", d_prev, [
            {"stock_code": "005930", "market_value": 100000, "quantity": 100},
        ])
        await snapshots_repo.save_stock_snapshots("u1", d_last, [
            {"stock_code": "005930", "market_value": 153000, "quantity": 150},
        ])
        with patch("services.market.economic_calendar.fetch_economic_calendar", new=AsyncMock(return_value={"events": []})), \
             patch.object(daily_briefing.ai_analysis, "market_summary_lines", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing.market_indicators, "fetch_indicators", new=AsyncMock(return_value={})), \
             patch.object(daily_briefing.close_price_client, "get_daily_prices_batch", new=AsyncMock(return_value={})):
            ctx = await self._build_settlement_context()
        # 현재 잔고(10주)가 아닌 각 날짜에 저장된 100주/150주를 사용한다.
        mover = ctx["movers"]["top"][0]
        self.assertEqual(mover["quantity"], 100)
        self.assertEqual(mover["change_krw"], 2000)  # 기존 오류: +53,000
        self.assertIn("공통 보유 수량", daily_briefing.build_prompt(ctx))
        self.assertIn("당일 매매손익은 포함하지 않습니다", daily_briefing.render_template_briefing(ctx))

    async def test_context_with_empty_db_is_safe(self):
        await self._seed_user("u-empty")
        with patch("services.market.economic_calendar.fetch_economic_calendar", new=AsyncMock(return_value={"events": []})), \
             patch.object(daily_briefing.market_indicators, "fetch_indicators", new=AsyncMock(return_value={})), \
             patch.object(daily_briefing.ai_analysis, "market_summary_lines", new=AsyncMock(return_value=[])):
            ctx = await daily_briefing.build_briefing_context("u-empty")
        self.assertIsNone(ctx["nav"])
        self.assertEqual(ctx["movers"], {"top": [], "bottom": []})
        text = daily_briefing.render_template_briefing(ctx)
        self.assertIn("모닝 브리핑", text)

    async def test_template_reflects_requested_custom_sections_with_data(self):
        ctx = {
            "date": "2026-06-23",
            "nav": None,
            "movers": {"top": [], "bottom": []},
            "overseas_groups": [
                {
                    "group_name": "해외주식",
                    "market_value": 1_100_000,
                    "change_krw": 100_000,
                    "change_pct": 10.0,
                    "weight_pct": 22.0,
                }
            ],
            "calendar_alerts": [
                {
                    "time": "21:30",
                    "country_name": "미국",
                    "event": "소비자물가지수(CPI)",
                    "forecast": "3.1%",
                    "previous": "3.0%",
                }
            ],
            "night_futures": {"value": "431.20", "change": "+1.20", "change_pct": "+0.28%"},
            "filings": [],
            "reports": [],
            "calendar": [],
            "market": [],
        }
        instructions = "해외 그룹의 성과를 요약해줘. 야간선물 일간 상승률을 알려줘. 오늘 알람이 켜져있는 캘린더 이벤트 알려줘."

        text = daily_briefing.render_template_briefing(ctx, instructions)

        self.assertIn("해외 그룹 성과", text)
        self.assertIn("해외주식", text)
        self.assertIn("+10.00%", text)
        self.assertIn("야간선물", text)
        self.assertIn("+0.28%", text)
        self.assertIn("오늘의 일정", text)
        self.assertIn("소비자물가지수(CPI)", text)

    async def test_template_marks_requested_custom_sections_when_data_missing(self):
        ctx = {
            "date": "2026-06-23",
            "nav": None,
            "movers": {"top": [], "bottom": []},
            "overseas_groups": [],
            "calendar_alerts": [],
            "night_futures": None,
            "filings": [],
            "reports": [],
            "calendar": [],
            "market": [],
        }
        instructions = "해외 그룹의 성과를 요약해줘. 야간선물 일간 상승률을 알려줘. 오늘 알람이 켜져있는 캘린더 이벤트 알려줘."

        text = daily_briefing.render_template_briefing(ctx, instructions)

        self.assertIn("해외 그룹 데이터를 찾지 못했습니다", text)
        self.assertIn("야간선물: 현재 조회 가능한 값이 없습니다", text)
        self.assertIn("오늘 예정된 알림 설정 이벤트가 없습니다", text)

    async def test_template_uses_briefing_profile_title(self):
        ctx = {
            "date": "2026-06-23",
            "briefing_type": "market_close",
            "briefing_name": "클로징 브리핑",
            "briefing_title": "🔔 클로징 브리핑",
            "nav": None,
            "movers": {"top": [], "bottom": []},
            "filings": [],
            "reports": [],
            "calendar": [],
            "market": [],
        }
        text = daily_briefing.render_template_briefing(ctx)
        self.assertTrue(text.startswith("🔔 클로징 브리핑"))

    async def test_today_portfolio_block_uses_live_value_and_excludes_cashflow(self):
        await self._seed_user()
        _, d_last = await self._seed_snapshots()
        db = await db_repo.get_db()
        await db.execute(
            "INSERT INTO portfolio_cashflows (google_sub, date, type, amount, created_at)"
            " VALUES ('u1', ?, 'deposit', 10000, ?)",
            (date.today().isoformat(), f"{d_last}T23:00:00"),
        )
        await db.commit()

        with patch("services.portfolio.intraday_snapshot._fetch_total_value", new=AsyncMock(return_value=1_110_000)):
            block = await daily_briefing._fetch_today_portfolio_block("u1", date.today().isoformat())

        self.assertIsNone(block)  # 확정 정산 전에는 실시간 가격으로 대체하지 않는다.

    async def test_closing_template_prioritizes_domestic_market_flows_and_today_performance(self):
        ctx = {
            "date": "2026-06-23",
            "briefing_type": "market_close",
            "briefing_title": "🔔 클로징 브리핑",
            "portfolio_today": {
                "date": "2026-06-23",
                "total_value": 1_110_000,
                "prev_value": 1_050_000,
                "change_krw": 50_000,
                "change_pct": 4.76,
                "net_cashflow": 10_000,
                "source": "live",
            },
            "nav": {"date": "2026-06-22", "total_value": 1_050_000, "change_krw": 50_000, "change_pct": 5.0},
            "domestic_market": ["코스피 2,900 (▲0.50%)", "코스닥 850 (▼0.20%)"],
            "market_flows": ["코스피(26.06.23) 개인 +100억 / 외국인 -50억 / 기관 +20억"],
            "movers": {
                "top": [{"stock_name": "삼성전자", "change_krw": 10_000, "change_pct": 1.2, "basis": "price"}],
                "bottom": [{"stock_name": "SK하이닉스", "change_krw": -5_000, "change_pct": -0.5, "basis": "price"}],
            },
            "overseas_groups": [
                {"group_name": "해외", "market_value": 300_000, "change_krw": -10_000, "change_pct": -3.2}
            ],
            "filings": [],
            "reports": [],
            "calendar": [],
            "calendar_alerts": [],
            "night_futures": {"value": "431.20", "change": "+1.20", "change_pct": "+0.28%"},
            "market": [],
        }

        instructions = "해외 그룹의 성과와 야간선물 일간 상승률을 추가해줘."
        text = daily_briefing.render_template_briefing(ctx, instructions)

        self.assertEqual(
            _section_headers(text)[:3],
            ["📊 오늘 (2026-06-23)", "📈 상승 기여", "📉 하락 기여"],
        )
        self.assertIn("입출금 제외", text)
        self.assertNotIn("📊 어제", text)
        self.assertNotIn("최근 결산", text)
        self.assertIn("상승 기여", text)
        self.assertIn("하락 기여", text)
        self.assertNotIn("기여 종목", text)
        self.assertNotIn("해외 그룹 성과", text)
        self.assertNotIn("야간선물", text)

    async def test_closing_context_skips_stale_snapshot_overseas_and_night_inputs(self):
        await self._seed_user()
        latest_snapshot = AsyncMock(return_value={"date": "2026-06-22"})
        overseas = AsyncMock(return_value=[{"group_name": "해외"}])
        night_futures = AsyncMock(return_value={"value": "431.20"})
        with patch.object(daily_briefing.snapshots_repo, "get_latest_snapshot", new=latest_snapshot), \
             patch.object(daily_briefing, "_fetch_today_portfolio_block", new=AsyncMock(return_value=None)), \
             patch.object(daily_briefing.morning_valuation, "load", new=overseas), \
             patch.object(daily_briefing, "_fetch_night_futures_block", new=night_futures), \
             patch.object(daily_briefing, "_fetch_domestic_market_block", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing, "_fetch_market_flow_block", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing.ai_analysis, "market_summary_lines", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing.dart_review_repo, "list_recent_reviews", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing.wiki_repo, "list_recent_entries", new=AsyncMock(return_value=[])), \
             patch("services.market.economic_calendar.fetch_economic_calendar", new=AsyncMock(return_value={"events": []})):
            ctx = await daily_briefing.build_briefing_context("u1", "market_close")

        latest_snapshot.assert_awaited_once()
        overseas.assert_not_awaited()
        night_futures.assert_not_awaited()
        self.assertIsNone(ctx["nav"])
        self.assertEqual(ctx["movers"], {"top": [], "bottom": []})
        self.assertEqual(ctx["overseas_groups"], [])
        self.assertIsNone(ctx["night_futures"])

    async def test_night_template_prioritizes_after_close_today_and_tomorrow_outlook(self):
        ctx = {
            "date": "2026-06-23",
            "briefing_type": "night",
            "briefing_title": "🌙 나이트 브리핑",
            "portfolio_today": {
                "date": "2026-06-23",
                "total_value": 1_110_000,
                "prev_value": 1_050_000,
                "change_krw": 60_000,
                "change_pct": 5.71,
                "net_cashflow": 0,
                "source": "settlement",
            },
            "nav": None,
            "domestic_market": ["코스피 2,900 (▲0.50%)"],
            "market_flows": ["코스피(26.06.23) 개인 +100억 / 외국인 -50억 / 기관 +20억"],
            "movers": {"top": [], "bottom": []},
            "overseas_groups": [
                {"group_name": "해외", "market_value": 300_000, "change_krw": -10_000, "change_pct": -3.2}
            ],
            "filings": [],
            "reports": [{"stock_code": "000660", "stock_name": "SK하이닉스", "firm": "한국증권", "title": "HBM 점검"}],
            "calendar": [],
            "tomorrow_calendar": [{"time": "21:30", "flag": "🇺🇸", "event": "고용지표"}],
            "calendar_alerts": [],
            "night_futures": {"value": "431.20", "change": "+1.20", "change_pct": "+0.28%"},
            "market": [],
        }

        text = daily_briefing.render_template_briefing(ctx)

        self.assertEqual(
            _section_headers(text)[:2],
            ["장후 평가 미수집 — 정규장 일간 성과로 대체하지 않습니다.", "🕘 장 마감 이후 변경"],
        )
        self.assertIn("• 리포트 [SK하이닉스] 한국증권 · HBM 점검", text)
        self.assertIn("내일 주요 일정", text)
        self.assertIn("내일 시장 전망", text)
        self.assertNotIn("📊 어제", text)
        # 나이트 브리핑은 해외 그룹 성과를 싣지 않는다 (컨텍스트에 있어도 제외).
        self.assertNotIn("해외 그룹 성과", text)

    async def test_night_context_uses_after_close_feed_window(self):
        await self._seed_user()
        reviews = AsyncMock(return_value=[])
        entries = AsyncMock(return_value=[])
        overseas = AsyncMock(return_value=[{"group_name": "해외"}])
        with patch.object(daily_briefing, "_fetch_today_portfolio_block", new=AsyncMock(return_value=None)), \
             patch.object(daily_briefing.morning_valuation, "load", new=overseas), \
             patch.object(daily_briefing, "_fetch_night_futures_block", new=AsyncMock(return_value=None)), \
             patch.object(daily_briefing, "_fetch_domestic_market_block", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing, "_fetch_market_flow_block", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing.ai_analysis, "market_summary_lines", new=AsyncMock(return_value=[])), \
             patch.object(daily_briefing.dart_review_repo, "list_recent_reviews", new=reviews), \
             patch.object(daily_briefing.wiki_repo, "list_recent_entries", new=entries), \
             patch("services.market.economic_calendar.fetch_economic_calendar", new=AsyncMock(return_value={"events": []})):
            ctx = await daily_briefing.build_briefing_context("u1", "night")

        expected_since = f"{date.today().isoformat()}T15:30:00"
        self.assertEqual(reviews.await_args.args[1], expected_since)
        self.assertEqual(entries.await_args.args[1], expected_since)
        # 나이트 브리핑은 해외 그룹 성과를 수집하지 않는다 (모닝 전용).
        overseas.assert_not_awaited()
        self.assertEqual(ctx["overseas_groups"], [])


class BriefingFormattingTests(unittest.TestCase):
    """메신저 가독성 계약 — 섹션 줄나눔 + 큰 숫자 천 단위 콤마."""

    def _context(self) -> dict:
        return {
            "date": "2026-07-29",
            "briefing_type": "morning",
            "briefing_title": "🌅 모닝 브리핑",
            "morning_valuation": {"date": "2026-07-29", "as_of": "2026-07-29T07:00:00+09:00", "total_value": 12_345_678,
                    "change_krw": -234_567, "change_pct": -1.86},
            "movers": {
                "top": [
                    {"stock_name": "삼성전자", "change_krw": 1_234_567, "change_pct": 2.1, "basis": "price"},
                    {"stock_name": "SK하이닉스", "change_krw": 812_345, "change_pct": 1.2, "basis": "price"},
                ],
                "bottom": [{"stock_name": "현대차", "change_krw": -987_654, "change_pct": -1.4, "basis": "price"}],
            },
            "overseas_groups": [],
            "filings": [],
            "reports": [],
            "calendar": [
                {"time": "21:30", "flag": "🇺🇸", "event": "소비자물가지수(CPI)"},
                {"time": "23:00", "flag": "🇺🇸", "event": "ISM 제조업"},
            ],
            "calendar_alerts": [],
            "night_futures": None,
            "market": ["- KOSPI: 2,900.12 (+0.5%)"],
        }

    def test_items_get_one_line_each_under_a_section_header(self):
        text = daily_briefing.render_template_briefing(self._context())

        self.assertIn("📈 상승 기여\n• 삼성전자 +1,234,567 (가격 +2.1%)\n• SK하이닉스 +812,345 (가격 +1.2%)", text)
        self.assertIn("📊 총평가 (2026-07-29 07:00 KST)\n• 총평가 12,345,678\n• 직전 결산 대비 -234,567 (-1.86%)", text)
        self.assertIn("📅 오늘 주요 일정\n• 21:30 🇺🇸 소비자물가지수(CPI)\n• 23:00 🇺🇸 ISM 제조업", text)
        # 시장 지표는 원본의 "- " 목록 기호 대신 같은 불릿으로 통일
        self.assertIn("🌐 시장 지표\n• KOSPI: 2,900.12 (+0.5%)", text)
        # 한 줄에 여러 종목/일정을 쉼표로 이어 붙이지 않는다
        self.assertFalse([line for line in text.splitlines() if line.count("•") > 1])

    def test_sections_are_separated_by_one_blank_line(self):
        lines = daily_briefing.render_template_briefing(self._context()).splitlines()

        self.assertEqual(lines[1], "")  # 타이틀 다음 줄
        self.assertNotIn("", [lines[0], lines[-1]])
        for index, line in enumerate(lines[:-1]):
            if not line:  # 빈 줄 다음은 항상 섹션 제목 (연속 빈 줄 없음)
                self.assertTrue(lines[index + 1])
                self.assertFalse(lines[index + 1].startswith(daily_briefing.BULLET))

    def test_format_thousands_only_touches_bare_large_integers(self):
        cases = {
            "총평가 123456789": "총평가 123,456,789",
            "변동 -2345678": "변동 -2,345,678",
            "매수 +1234567원": "매수 +1,234,567원",
            "어제(2026-06-23) 21:30": "어제(2026-06-23) 21:30",
            "종목 005930": "종목 005930",
            "비율 0.12345": "비율 0.12345",
            "이미 1,234,567": "이미 1,234,567",
            "지수 2900": "지수 2900",
        }
        for source, expected in cases.items():
            self.assertEqual(daily_briefing.format_thousands(source), expected, source)

    def test_normalize_message_text_unifies_markdown_bullets_and_blank_runs(self):
        raw = "🌅 모닝 브리핑\n- 총평가 123456789   \n\n\n* 전일 대비 -2345678\n"

        self.assertEqual(
            daily_briefing.normalize_message_text(raw),
            "🌅 모닝 브리핑\n• 총평가 123,456,789\n\n• 전일 대비 -2,345,678",
        )


class GenerateBriefingTests(DailyBriefingHarness):
    def _minimal_context(self) -> dict:
        return {
            "google_sub": "u1",
            "date": date.today().isoformat(),
            "morning_valuation": {"date": "2026-06-09", "as_of": "2026-06-09T07:00:00+09:00", "prev_date": "2026-06-08", "total_value": 1_050_000,
                    "prev_value": 1_000_000, "change_krw": 50_000, "change_pct": 5.0},
            "movers": {"top": [], "bottom": []},
            "overseas_groups": [],
            "calendar_alerts": [],
            "night_futures": None,
            "filings": [], "reports": [], "calendar": [], "market": [],
        }

    async def _usage_rows(self) -> list[dict]:
        db = await db_repo.get_db()
        cursor = await db.execute(
            "SELECT feature, model_profile, input_tokens, output_tokens, ok, error FROM ai_usage_events"
        )
        return [dict(r) for r in await cursor.fetchall()]

    async def test_template_fallback_without_api_key(self):
        # 키 미설정 → LLM 호출 전에 실패 → 템플릿 폴백 (발송은 가능해야 한다)
        with patch.object(daily_briefing, "build_briefing_context", new=AsyncMock(return_value=self._minimal_context())), \
             patch.dict("os.environ", {}, clear=True):
            briefing = await daily_briefing.generate_briefing("u1")
        self.assertEqual(briefing["source"], "template")
        self.assertTrue(briefing["text"].startswith("🌅 모닝 브리핑"))
        self.assertIn("+5.00%", briefing["text"])

    async def test_template_fallback_uses_saved_custom_instructions(self):
        await self._seed_user("u1")
        await daily_briefing.set_custom_instructions(
            "u1",
            "해외 그룹의 성과를 요약해줘. 야간선물 일간 상승률을 알려줘. 오늘 알람이 켜져있는 캘린더 이벤트 알려줘.",
        )
        with patch.object(daily_briefing, "build_briefing_context", new=AsyncMock(return_value=self._minimal_context())), \
             patch.dict("os.environ", {}, clear=True):
            briefing = await daily_briefing.generate_briefing("u1")

        self.assertEqual(briefing["source"], "template")
        self.assertTrue(briefing["custom_instructions"])
        self.assertIn("해외 그룹 데이터를 찾지 못했습니다", briefing["text"])
        self.assertIn("야간선물: 현재 조회 가능한 값이 없습니다", briefing["text"])
        self.assertIn("오늘 예정된 알림 설정 이벤트가 없습니다", briefing["text"])

    async def test_llm_failure_falls_back_and_records_usage(self):
        await app_settings_repo.set_app_setting("OPENROUTER_API_KEY", "sk-or-test", is_secret=True)
        with patch.object(daily_briefing, "build_briefing_context", new=AsyncMock(return_value=self._minimal_context())), \
             patch.object(httpx.AsyncClient, "post", new=AsyncMock(side_effect=httpx.ConnectError("boom"))):
            briefing = await daily_briefing.generate_briefing("u1")
        self.assertEqual(briefing["source"], "template")
        self.assertIn("+5.00%", briefing["text"])
        rows = await self._usage_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["feature"], "daily_briefing")
        self.assertEqual(rows[0]["ok"], 0)

    async def test_llm_success_records_usage_ledger(self):
        await app_settings_repo.set_app_setting("OPENROUTER_API_KEY", "sk-or-test", is_secret=True)
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = {
            "model": "test/model",
            "choices": [{"message": {"content": "🌅 데일리 브리핑\n어제 +5.0% 상승했습니다.\n오늘은 기여 종목을 확인하세요."}}],
            "usage": {"prompt_tokens": 120, "completion_tokens": 45, "cost": 0.0011},
        }
        with patch.object(daily_briefing, "build_briefing_context", new=AsyncMock(return_value=self._minimal_context())), \
             patch.object(httpx.AsyncClient, "post", new=AsyncMock(return_value=resp)):
            briefing = await daily_briefing.generate_briefing("u1")
        self.assertEqual(briefing["source"], "ai")
        self.assertEqual(briefing["model"], "test/model")
        self.assertIn("모닝 브리핑", briefing["text"])
        rows = await self._usage_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["feature"], "daily_briefing")
        self.assertEqual(rows[0]["model_profile"], "daily_briefing")
        self.assertEqual(rows[0]["ok"], 1)
        self.assertEqual(rows[0]["input_tokens"], 120)
        self.assertEqual(rows[0]["output_tokens"], 45)

    async def test_llm_cannot_replace_saved_morning_valuation(self):
        """모델이 마크다운 목록·콤마 없는 숫자를 뱉어도 발송본은 규칙을 지킨다."""
        await app_settings_repo.set_app_setting("OPENROUTER_API_KEY", "sk-or-test", is_secret=True)
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = {
            "model": "test/model",
            "choices": [{"message": {"content": (
                "🌅 모닝 브리핑 (2026-06-09)\n"
                "📊 어제 (2026-06-08)\n"
                "- 총평가 1050000\n"
                "- 전일 대비 +50000 (+5.00%)\n\n\n"
                "🔎 오늘 확인: 환율 흐름 점검   "
            )}}],
            "usage": {"prompt_tokens": 120, "completion_tokens": 45, "cost": 0.001},
        }
        with patch.object(daily_briefing, "build_briefing_context", new=AsyncMock(return_value=self._minimal_context())), \
             patch.object(httpx.AsyncClient, "post", new=AsyncMock(return_value=resp)):
            briefing = await daily_briefing.generate_briefing("u1")

        self.assertEqual(briefing["source"], "template")
        self.assertEqual(briefing["fallback_reason"], "ai_repeated_valuation")
        self.assertIn("• 총평가 1,050,000", briefing["text"])
        self.assertIn("• 직전 결산 대비 +50,000 (+5.00%)", briefing["text"])
        self.assertNotIn("- 총평가", briefing["text"])
        self.assertNotIn("\n\n\n", briefing["text"])
        self.assertFalse(briefing["text"].endswith(" "))

    async def test_custom_instructions_are_added_to_llm_prompt(self):
        await self._seed_user("u1")
        await app_settings_repo.set_app_setting("OPENROUTER_API_KEY", "sk-or-test", is_secret=True)
        await daily_briefing.set_custom_instructions("u1", "환율 영향과 반도체 업황을 우선해서 짚어줘.")
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = {
            "model": "test/model",
            "choices": [{"message": {"content": "🌅 데일리 브리핑\n환율 영향을 먼저 봅니다.\n반도체 업황을 점검하세요."}}],
            "usage": {"prompt_tokens": 140, "completion_tokens": 40, "cost": 0.001},
        }
        post = AsyncMock(return_value=resp)
        with patch.object(daily_briefing, "build_briefing_context", new=AsyncMock(return_value=self._minimal_context())), \
             patch.object(httpx.AsyncClient, "post", new=post):
            briefing = await daily_briefing.generate_briefing("u1")

        payload = post.await_args.kwargs["json"]
        user_prompt = payload["messages"][1]["content"]
        self.assertIn("사용자 추가 지시", user_prompt)
        self.assertIn("환율 영향과 반도체 업황", user_prompt)
        self.assertIn("금액은 숫자만 표시하고 통화 단위 '원'은 붙이지 마세요.", user_prompt)
        self.assertEqual(briefing["source"], "ai")
        self.assertTrue(briefing["custom_instructions"])

    async def test_llm_prompt_uses_briefing_type_specific_outline(self):
        ctx = self._minimal_context()
        profile = daily_briefing.briefing_profile("market_close")
        ctx.update(
            briefing_type=profile["kind"],
            briefing_name=profile["name"],
            briefing_title=profile["title"],
            briefing_focus=profile["focus"],
            briefing_outline=profile["outline"],
        )

        prompt = daily_briefing.build_prompt(ctx)

        self.assertIn("코스피·코스닥 지수와 수급 동향", prompt)
        self.assertIn("오늘 포트폴리오 성과", prompt)
        self.assertNotIn("어제 포트폴리오 변동 요약", prompt)
        self.assertNotIn("기여 상위/하위", prompt)
        self.assertNotIn("해외 그룹 성과", prompt)
        self.assertNotIn("야간선물", prompt)

    async def test_every_briefing_type_disables_hidden_reasoning(self):
        """숨은 추론이 출력 한도를 다 쓰면 본문이 비어 템플릿으로 폴백한다."""
        await app_settings_repo.set_app_setting("OPENROUTER_API_KEY", "sk-or-test", is_secret=True)
        await app_settings_repo.set_app_setting("AI_TIER_MODEL::LIGHT", "qwen/qwen3.8-flash")

        async def fake_post(*_args, **kwargs):
            # 추론을 끄지 않으면 한도까지 추론만 하고 본문이 비는 모델을 흉내 낸다.
            payload = kwargs["json"]
            thinks = (payload.get("reasoning") or {}).get("effort") != "none"
            resp = MagicMock()
            resp.status_code = 200
            resp.json.return_value = {
                "model": payload["model"],
                "choices": [{
                    "finish_reason": "length" if thinks else "stop",
                    "message": {"content": "" if thinks else "브리핑\n• 환율 점검\n• 수급 점검"},
                }],
                "usage": {"prompt_tokens": 120, "completion_tokens": payload["max_tokens"] if thinks else 45},
            }
            return resp

        for kind in daily_briefing.BRIEFING_ORDER:
            profile = daily_briefing.briefing_profile(kind)
            ctx = self._minimal_context()
            ctx.update(briefing_type=kind, briefing_title=profile["title"], briefing_name=profile["name"])
            with self.subTest(kind=kind), \
                 patch.object(daily_briefing, "build_briefing_context", new=AsyncMock(return_value=ctx)), \
                 patch.object(httpx.AsyncClient, "post", new=AsyncMock(side_effect=fake_post)):
                briefing = await daily_briefing.generate_briefing("u1", kind)
                self.assertEqual(briefing["source"], "ai")
        self.assertEqual([row["ok"] for row in await self._usage_rows()], [1, 1, 1])

    async def test_too_short_llm_response_falls_back_to_template(self):
        await app_settings_repo.set_app_setting("OPENROUTER_API_KEY", "sk-or-test", is_secret=True)
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = {
            "model": "test/model",
            "choices": [{"message": {"content": "어제 +5.0% 상승했습니다."}}],
            "usage": {"prompt_tokens": 120, "completion_tokens": 4, "cost": 0.0001},
        }
        with patch.object(daily_briefing, "build_briefing_context", new=AsyncMock(return_value=self._minimal_context())), \
             patch.object(httpx.AsyncClient, "post", new=AsyncMock(return_value=resp)):
            briefing = await daily_briefing.generate_briefing("u1")
        self.assertEqual(briefing["source"], "template")
        self.assertEqual(briefing["fallback_reason"], "ai_too_short")
        self.assertTrue(briefing["text"].startswith("🌅 모닝 브리핑"))
        self.assertGreaterEqual(briefing["stats"]["text_lines"], 3)
        rows = await self._usage_rows()
        self.assertEqual(rows[0]["ok"], 1)

    async def test_incomplete_llm_response_falls_back_to_template(self):
        await app_settings_repo.set_app_setting("OPENROUTER_API_KEY", "sk-or-test", is_secret=True)
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = {
            "model": "test/model",
            "choices": [{
                "message": {
                    "content": "🌙 나이트 브리핑 (2026-06-29)\n🔔 장 마감 후 새 공시·리포트 없음\n🌏 해외 포트 10.34억 (+"
                }
            }],
            "usage": {"prompt_tokens": 120, "completion_tokens": 45, "cost": 0.0001},
        }
        ctx = self._minimal_context()
        ctx.update(briefing_type="night", briefing_title="🌙 나이트 브리핑", briefing_name="나이트 브리핑")
        with patch.object(daily_briefing, "build_briefing_context", new=AsyncMock(return_value=ctx)), \
             patch.object(httpx.AsyncClient, "post", new=AsyncMock(return_value=resp)):
            briefing = await daily_briefing.generate_briefing("u1", "night")
        self.assertEqual(briefing["source"], "template")
        self.assertEqual(briefing["fallback_reason"], "ai_incomplete_tail")
        self.assertNotIn("해외 포트 10.34억 (+", briefing["text"])

    async def test_length_finish_reason_falls_back_to_template(self):
        await app_settings_repo.set_app_setting("OPENROUTER_API_KEY", "sk-or-test", is_secret=True)
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = {
            "model": "test/model",
            "choices": [{
                "finish_reason": "length",
                "message": {
                    "content": "🌙 나이트 브리핑 (2026-06-29)\n1\n2\n3\n4"
                },
            }],
            "usage": {"prompt_tokens": 120, "completion_tokens": 1200, "cost": 0.0001},
        }
        ctx = self._minimal_context()
        ctx.update(briefing_type="night", briefing_title="🌙 나이트 브리핑", briefing_name="나이트 브리핑")
        with patch.object(daily_briefing, "build_briefing_context", new=AsyncMock(return_value=ctx)), \
             patch.object(httpx.AsyncClient, "post", new=AsyncMock(return_value=resp)):
            briefing = await daily_briefing.generate_briefing("u1", "night")
        self.assertEqual(briefing["source"], "template")
        self.assertEqual(briefing["fallback_reason"], "ai_finish_reason_length")


class SendBriefingsTests(DailyBriefingHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.now = datetime(2026, 10, 3, 7, 30, tzinfo=daily_briefing.time_windows.KST)
        clock = patch.object(daily_briefing.time_windows, "now_kst", return_value=self.now)
        clock.start()
        self.addCleanup(clock.stop)
        self.valuation = AsyncMock(return_value={"date": "2026-10-03", "total_value": 1000})
        saved = patch.object(daily_briefing.morning_valuation, "load", new=self.valuation)
        saved.start()
        self.addCleanup(saved.stop)

    async def test_morning_skips_late_deploy_early_calls_and_sunday(self):
        await self._seed_user("u1")
        await daily_briefing.set_enabled("u1", True)
        for now in (
            self.now.replace(minute=29, second=59),
            self.now.replace(minute=40),
            self.now.replace(hour=9, minute=7, second=42),
            self.now.replace(day=4),
        ):
            with self.subTest(now=now), \
                 patch.object(daily_briefing.time_windows, "now_kst", return_value=now), \
                 patch.object(daily_briefing, "generate_briefing", new=AsyncMock()) as generate, \
                 patch.object(daily_briefing.morning_valuation, "capture", new=AsyncMock()) as capture, \
                 patch.object(daily_briefing.channels, "dispatch", new=AsyncMock()) as dispatch:
                result = await daily_briefing.send_briefings()
            self.assertEqual(result["reason"], "outside_morning_session")
            self.assertEqual(result["sent"], 0)
            self.assertEqual(result["skipped"], 1)
            generate.assert_not_awaited()
            capture.assert_not_awaited()
            dispatch.assert_not_awaited()

    async def test_missing_morning_capture_failure_blocks_send(self):
        await self._seed_user("u1")
        await daily_briefing.set_enabled("u1", True)
        self.valuation.return_value = None
        with patch.object(daily_briefing.morning_valuation, "capture", new=AsyncMock(side_effect=RuntimeError("수집 실패"))), \
             patch.object(daily_briefing.channels, "has_active_channel", new=AsyncMock(return_value=True)), \
             patch.object(daily_briefing, "generate_briefing", new=AsyncMock()) as generate, \
             patch.object(daily_briefing.channels, "dispatch", new=AsyncMock()) as dispatch:
            result = await daily_briefing.send_briefings()
        self.assertEqual(result["failed"], 1)
        self.assertEqual(result["sent"], 0)
        generate.assert_not_awaited()
        dispatch.assert_not_awaited()

    async def test_opt_in_filtering_default_off(self):
        for sub in ("u1", "u2", "u3"):
            await self._seed_user(sub)
        # u1 만 옵트인. u2 는 명시적 false, u3 는 설정 없음(기본 OFF).
        await daily_briefing.set_enabled("u1", True)
        await daily_briefing.set_enabled("u2", False)

        generate = AsyncMock(return_value={"text": "본문", "source": "template", "model": None})
        dispatch = AsyncMock(return_value=1)
        with patch.object(daily_briefing, "generate_briefing", new=generate), \
             patch.object(daily_briefing.channels, "has_active_channel", new=AsyncMock(return_value=True)), \
             patch.object(daily_briefing.channels, "dispatch", new=dispatch):
            result = await daily_briefing.send_briefings()

        self.assertEqual(
            result,
            {
                "briefing_type": "morning",
                "briefing_name": "모닝 브리핑",
                "users": 1,
                "sent": 1,
                "failed": 0,
                "skipped": 0,
            },
        )
        generate.assert_awaited_once_with("u1", "morning")
        dispatch.assert_awaited_once_with("u1", "본문")
        events = await system_events_repo.get_system_events(source="daily_briefing")
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["kind"], "send_ok")

    async def test_no_active_channel_is_skipped_without_generation(self):
        await self._seed_user("u1")
        await daily_briefing.set_enabled("u1", True)
        generate = AsyncMock()
        with patch.object(daily_briefing, "generate_briefing", new=generate), \
             patch.object(daily_briefing.channels, "has_active_channel", new=AsyncMock(return_value=False)):
            result = await daily_briefing.send_briefings()
        self.assertEqual(result["skipped"], 1)
        self.assertEqual(result["sent"], 0)
        generate.assert_not_awaited()  # LLM 비용 없이 건너뛴다

    async def test_per_user_error_isolation(self):
        for sub in ("u1", "u2"):
            await self._seed_user(sub)
            await daily_briefing.set_enabled(sub, True)

        async def _generate(google_sub, briefing_type="morning"):
            if google_sub == "u1":
                raise RuntimeError("LLM/DB exploded")
            return {"text": "본문", "source": "ai", "model": "m"}

        dispatch = AsyncMock(return_value=1)
        with patch.object(daily_briefing, "generate_briefing", new=AsyncMock(side_effect=_generate)), \
             patch.object(daily_briefing.channels, "has_active_channel", new=AsyncMock(return_value=True)), \
             patch.object(daily_briefing.channels, "dispatch", new=dispatch):
            result = await daily_briefing.send_briefings()

        # u1 실패가 u2 발송을 막지 않는다
        self.assertEqual(result["sent"], 1)
        self.assertEqual(result["failed"], 1)
        dispatch.assert_awaited_once_with("u2", "본문")
        kinds = {e["kind"] for e in await system_events_repo.get_system_events(source="daily_briefing")}
        self.assertEqual(kinds, {"send_ok", "send_fail"})

    async def test_dispatch_zero_channels_counts_as_failure(self):
        await self._seed_user("u1")
        await daily_briefing.set_enabled("u1", True)
        with patch.object(daily_briefing, "generate_briefing", new=AsyncMock(return_value={"text": "x", "source": "template", "model": None})), \
             patch.object(daily_briefing.channels, "has_active_channel", new=AsyncMock(return_value=True)), \
             patch.object(daily_briefing.channels, "dispatch", new=AsyncMock(return_value=0)):
            result = await daily_briefing.send_briefings()
        self.assertEqual(result["failed"], 1)
        events = await system_events_repo.get_system_events(source="daily_briefing")
        self.assertEqual(events[0]["kind"], "send_fail")


class OptInSettingTests(DailyBriefingHarness):
    async def test_default_off_and_roundtrip(self):
        await self._seed_user("u1")
        self.assertFalse(await daily_briefing.is_enabled("u1"))
        await daily_briefing.set_enabled("u1", True)
        self.assertTrue(await daily_briefing.is_enabled("u1"))
        self.assertEqual(await daily_briefing.opted_in_users(), ["u1"])
        await daily_briefing.set_enabled("u1", False)
        self.assertFalse(await daily_briefing.is_enabled("u1"))
        self.assertEqual(await daily_briefing.opted_in_users(), [])
        # K/V 저장 확인 — 별도 테이블 없이 user_settings 를 쓴다
        raw = await user_settings_repo.get_user_setting("u1", daily_briefing.OPT_IN_KEY)
        self.assertEqual(raw, "false")

    async def test_additional_briefing_slots_are_independent(self):
        await self._seed_user("u1")
        await daily_briefing.set_enabled("u1", True, "market_close")
        await daily_briefing.set_custom_instructions("u1", "마감 수급 중심", "market_close")

        self.assertFalse(await daily_briefing.is_enabled("u1"))
        self.assertTrue(await daily_briefing.is_enabled("u1", "market_close"))
        self.assertEqual(await daily_briefing.opted_in_users(), [])
        self.assertEqual(await daily_briefing.opted_in_users("market_close"), ["u1"])
        self.assertEqual(
            await daily_briefing.get_custom_instructions("u1", "market_close"),
            "마감 수급 중심",
        )

    async def test_custom_instructions_roundtrip(self):
        await self._seed_user("u1")
        text = await daily_briefing.set_custom_instructions("u1", "배당 일정 중심\n숫자는 짧게")
        self.assertEqual(text, "배당 일정 중심\n숫자는 짧게")
        self.assertEqual(await daily_briefing.get_custom_instructions("u1"), text)


class BriefingRouteTests(DailyBriefingHarness):
    """옵트인 GET/PUT 라우트 — 채널 미연결 시 409, 켜고 끄기 왕복."""

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        await self._seed_user("u1")
        from core.app_factory import create_app
        from core.config import PROJECT_ROOT, AppSettings
        from routes import notifications as notif_route

        self.user = {"google_sub": "u1", "email": "e@x", "name": "U"}
        self.auth_patch = patch.object(
            notif_route, "get_current_user", new=AsyncMock(return_value=self.user)
        )
        self.auth_patch.start()
        settings = AppSettings(
            environment="development",
            project_root=PROJECT_ROOT,
            app_title="Test Compass",
            public_api_base_url="https://api.example.test",
            cors_allowed_origins=("https://app.example.test",),
            enable_docs=False,
        )
        self.app = create_app(settings)
        self.transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=self.transport, base_url="http://testserver")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.auth_patch.stop()
        await super().asyncTearDown()

    async def _connect_telegram(self) -> None:
        from repositories import notifications as notifications_repo
        await notifications_repo.upsert_notification_channel(
            "u1", "telegram",
            config={"bot_token": "t", "chat_id": "1"},
            enabled=True, verified=True,
        )

    async def test_get_briefing_defaults_off(self):
        resp = await self.client.get("/api/notifications/briefing")
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertFalse(body["enabled"])
        self.assertEqual(body["custom_instructions"], "")
        self.assertEqual([item["kind"] for item in body["briefings"]], ["morning", "market_close", "night"])
        self.assertEqual(body["briefings"][1]["name"], "클로징 브리핑")

    async def test_put_requires_active_channel(self):
        resp = await self.client.put("/api/notifications/briefing", json={"enabled": True})
        self.assertEqual(resp.status_code, 409)
        self.assertFalse(await daily_briefing.is_enabled("u1"))

    async def test_put_custom_instructions_without_channel(self):
        resp = await self.client.put(
            "/api/notifications/briefing",
            json={"custom_instructions": "배당과 환율 중심으로 짧게"},
        )
        self.assertEqual(resp.status_code, 200, resp.text)
        body = resp.json()
        self.assertFalse(body["enabled"])
        self.assertEqual(body["custom_instructions"], "배당과 환율 중심으로 짧게")
        self.assertEqual(await daily_briefing.get_custom_instructions("u1"), "배당과 환율 중심으로 짧게")

    async def test_put_roundtrip_with_channel(self):
        await self._connect_telegram()
        resp = await self.client.put(
            "/api/notifications/briefing",
            json={"enabled": True, "custom_instructions": "리스크 요인을 먼저"},
        )
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertTrue(await daily_briefing.is_enabled("u1"))
        self.assertEqual(await daily_briefing.get_custom_instructions("u1"), "리스크 요인을 먼저")
        # /channels 응답에도 실려 알림 설정 모달이 한 번에 그린다
        channels_resp = await self.client.get("/api/notifications/channels")
        self.assertTrue(channels_resp.json()["daily_briefing"]["enabled"])
        self.assertEqual(channels_resp.json()["daily_briefing"]["custom_instructions"], "리스크 요인을 먼저")
        self.assertEqual(len(channels_resp.json()["daily_briefing"]["briefings"]), 3)
        # 끄기는 채널 유무와 무관하게 항상 가능
        resp = await self.client.put("/api/notifications/briefing", json={"enabled": False})
        self.assertEqual(resp.status_code, 200)
        self.assertFalse(await daily_briefing.is_enabled("u1"))

    async def test_put_additional_slot_roundtrip_with_channel(self):
        await self._connect_telegram()
        resp = await self.client.put(
            "/api/notifications/briefing",
            json={
                "kind": "night",
                "enabled": True,
                "custom_instructions": "해외장과 야간선물 먼저",
            },
        )
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertFalse(await daily_briefing.is_enabled("u1"))
        self.assertTrue(await daily_briefing.is_enabled("u1", "night"))
        self.assertEqual(
            await daily_briefing.get_custom_instructions("u1", "night"),
            "해외장과 야간선물 먼저",
        )
        night = next(item for item in resp.json()["briefings"] if item["kind"] == "night")
        self.assertTrue(night["enabled"])
        self.assertEqual(night["custom_instructions"], "해외장과 야간선물 먼저")

    async def test_test_send_requires_active_channel(self):
        resp = await self.client.post("/api/notifications/briefing/test")
        self.assertEqual(resp.status_code, 409)

    async def test_test_send_generates_and_dispatches(self):
        await self._connect_telegram()
        generated = {
            "text": "🧪 나이트 브리핑 테스트 발송\n🌙 나이트 브리핑\n본문",
            "briefing_type": "night",
            "briefing_name": "나이트 브리핑",
            "source": "ai",
            "model": "test/model",
            "stats": {"text_lines": 3},
        }
        from routes import notifications as notif_route
        with patch.object(daily_briefing, "generate_test_message", new=AsyncMock(return_value=generated)) as gen, \
             patch.object(notif_route.channels, "dispatch", new=AsyncMock(return_value=1)) as dispatch:
            resp = await self.client.post("/api/notifications/briefing/test", json={"kind": "night"})

        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertEqual(resp.json()["source"], "ai")
        self.assertEqual(resp.json()["briefing_type"], "night")
        gen.assert_awaited_once_with("u1", "night")
        dispatch.assert_awaited_once_with("u1", generated["text"])


class InternalEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def test_morning_capture_requires_loopback(self):
        request = _request("/api/internal/daily-briefing/morning-valuation", client_host="203.0.113.10")
        with patch.dict("os.environ", {}, clear=True):
            with self.assertRaises(HTTPException):
                await internal.run_morning_valuation(request)

    async def test_morning_capture_runs_without_sending(self):
        capture = AsyncMock(return_value={"users": 1, "captured": 1})
        with patch.dict("os.environ", {}, clear=True), \
             patch.object(daily_briefing.morning_valuation, "capture_enabled", new=capture):
            result = await internal.run_morning_valuation(_request())
        self.assertEqual(result, {"ok": True, "users": 1, "captured": 1})

    async def test_rejects_forwarded_request_without_token(self):
        request = _request(
            "/api/internal/daily-briefing/send",
            headers={"X-Forwarded-For": "203.0.113.10"},
        )
        with patch.dict("os.environ", {}, clear=True):
            with self.assertRaises(HTTPException) as exc_info:
                await internal.run_daily_briefing_send(request)
        self.assertEqual(exc_info.exception.status_code, 403)

    async def test_rejects_non_loopback_host(self):
        request = _request("/api/internal/daily-briefing/send", client_host="203.0.113.10")
        with patch.dict("os.environ", {}, clear=True):
            with self.assertRaises(HTTPException) as exc_info:
                await internal.run_daily_briefing_send(request)
        self.assertEqual(exc_info.exception.status_code, 403)

    async def test_loopback_runs_batch(self):
        request = _request("/api/internal/daily-briefing/send")
        payload = {"users": 2, "sent": 1, "failed": 0, "skipped": 1}
        with patch.dict("os.environ", {}, clear=True), \
             patch.object(daily_briefing, "send_briefings", new=AsyncMock(return_value=payload)):
            result = await internal.run_daily_briefing_send(request)
        self.assertEqual(result, {"ok": True, **payload})

    async def test_partial_failure_reaches_systemd_failure_hook(self):
        from core.errors import AppError
        request = _request("/api/internal/daily-briefing/send")
        request.scope["query_string"] = b"kind=market_close"
        payload = {"users": 2, "sent": 1, "failed": 1, "skipped": 0}
        with patch.dict("os.environ", {}, clear=True), \
             patch.object(daily_briefing, "send_briefings", new=AsyncMock(return_value=payload)):
            with self.assertRaises(AppError) as exc:
                await internal.run_daily_briefing_send(request)
        self.assertEqual(exc.exception.status_code, 500)

    async def test_loopback_passes_briefing_kind(self):
        request = _request("/api/internal/daily-briefing/send")
        request.scope["query_string"] = b"kind=market_close"
        payload = {
            "briefing_type": "market_close",
            "briefing_name": "클로징 브리핑",
            "users": 1,
            "sent": 1,
            "failed": 0,
            "skipped": 0,
        }
        send = AsyncMock(return_value=payload)
        with patch.dict("os.environ", {}, clear=True), \
             patch.object(daily_briefing, "send_briefings", new=send):
            result = await internal.run_daily_briefing_send(request)
        self.assertEqual(result, {"ok": True, **payload})
        send.assert_awaited_once_with("market_close")

    async def test_internal_token_accepted_behind_proxy(self):
        request = _request(
            "/api/internal/daily-briefing/send",
            headers={"X-Forwarded-For": "203.0.113.10", "X-Internal-Token": "secret"},
        )
        payload = {"users": 0, "sent": 0, "failed": 0, "skipped": 0}
        with patch.dict("os.environ", {"INTERNAL_API_TOKEN": "secret"}, clear=True), \
             patch.object(daily_briefing, "send_briefings", new=AsyncMock(return_value=payload)):
            result = await internal.run_daily_briefing_send(request)
        self.assertTrue(result["ok"])


if __name__ == "__main__":
    unittest.main()


class CommonHoldingMoverTests(unittest.TestCase):
    def movers(self, old_qty, new_qty, old_price=1000, new_price=1000, *, prices=False):
        old = [{"stock_code": "005930", "quantity": old_qty, "market_value": old_qty * old_price}] if old_qty is not None else []
        new = [{"stock_code": "005930", "quantity": new_qty, "market_value": new_qty * new_price}] if new_qty is not None else []
        changes = {"005930": {"price": new_price, "prev_price": old_price,
                               "change_pct": (new_price / old_price - 1) * 100}} if prices else {}
        return daily_briefing._movers(new, old, {}, changes, allow_snapshot_fallback=True)

    def test_flat_price_trades_never_create_profit_or_loss(self):
        for old_qty, new_qty in ((100, 150), (100, 40), (None, 100), (100, None),
                                 (100, 0), (0, 100), (100, -100), (-100, 100)):
            for prices in (False, True):
                with self.subTest(old_qty=old_qty, new_qty=new_qty, prices=prices):
                    self.assertEqual(self.movers(old_qty, new_qty, prices=prices), {"top": [], "bottom": []})

    def test_partial_buys_and_sales_only_count_common_shares(self):
        for old_qty, new_qty, expected in ((100, 150, 2000), (100, 40, 800),
                                          (-100, -150, -2000), (-100, -40, -800)):
            for prices in (False, True):
                with self.subTest(old_qty=old_qty, new_qty=new_qty, prices=prices):
                    result = self.movers(old_qty, new_qty, new_price=1020, prices=prices)
                    mover = (result["top"] + result["bottom"])[0]
                    self.assertAlmostEqual(mover["change_krw"], expected)
                    self.assertAlmostEqual(mover["change_pct"], 2)
                    self.assertEqual(abs(mover["quantity"]), min(abs(old_qty), abs(new_qty)))

    def test_missing_or_unreliable_quantity_is_not_replaced_by_value_delta(self):
        for field, value in (("quantity", None), ("quantity", float("nan")), ("quantity", float("inf")),
                             ("market_value", float("inf")), ("priced_from_fallback", 1)):
            for bad_side in ("old", "new"):
                with self.subTest(field=field, value=value, bad_side=bad_side):
                    old = {"stock_code": "005930", "quantity": 100, "market_value": 100000}
                    new = {"stock_code": "005930", "quantity": 150, "market_value": 153000}
                    (old if bad_side == "old" else new)[field] = value
                    for changes in ({}, {"005930": {"price": 1020, "prev_price": 1000, "change_pct": 2}}):
                        self.assertEqual(daily_briefing._movers([new], [old], {}, changes, allow_snapshot_fallback=True),
                                         {"top": [], "bottom": []})

    def test_foreign_snapshot_fallback_keeps_krw_units(self):
        # 원화 단가에는 환율도 포함된다. 수량 증가분의 원금은 제거한다.
        result = self.movers(10, 25, old_price=13000, new_price=13200)
        self.assertEqual(result["top"][0]["change_krw"], 2000)
        self.assertEqual(result["top"][0]["basis"], "snapshot_price")
