"""분할 주문·교체 매매 텔레그램 제안(3단계) — 트리거, 한도·예산, 메시지·버튼, 콜백 보안·수락·중복 탭."""

from __future__ import annotations

import asyncio
from datetime import datetime
from itertools import count
from unittest.mock import AsyncMock, patch

from domain.timeutil import KST
from repositories import account_holdings, accounts, user_settings
from repositories import algo_suggestions as repo
from repositories import notifications as notifications_repo
from repositories import telegram_bot as tg_repo
from repositories.broker_secrets import BrokerError
from repositories.db import transaction
from services.brokers import algo_orders, algo_suggestions, algo_switches, stock_orders
from services.brokers import algo_references as refs
from services.notifications import channels, kakao, telegram, telegram_bot
from tests._harness import TempDbMixin, seed_user

TOKEN = "777000:SUGGEST_TEST_TOKEN"
CHAT = "8880001"
KEY = tg_repo.bot_key(TOKEN)
TODAY_10 = datetime(2026, 12, 9, 10, 0, tzinfo=KST)      # 수요일 거래일 10:00
YESTERDAY_10 = datetime(2026, 12, 8, 10, 0, tzinfo=KST)  # 화요일 거래일 10:00


def _cb_update(
    data: str,
    *,
    chat_id: str = CHAT,
    chat_type: str = "private",
    sender_id: str | None = None,
    is_bot: bool = False,
    message_id: int = 900,
    cb_id: str = "cb-1",
) -> dict:
    return {
        "update_id": 100,
        "callback_query": {
            "id": cb_id,
            "from": {"id": int(sender_id if sender_id is not None else chat_id), "is_bot": is_bot},
            "message": {"message_id": message_id, "chat": {"id": int(chat_id), "type": chat_type}},
            "data": data,
        },
    }


def _pref_pair(common_code="005930", common_name="삼성전자", pref_code="005935", pref_name="삼성전자우", pair_id="samsung"):
    return {
        "pair_kind": "pref_spread",
        "pair_id": pair_id,
        "common": {"code": common_code, "name": common_name},
        "preferred": {"code": pref_code, "name": pref_name},
    }


def _holding_pair(
    hold_code="034730",
    hold_name="SK",
    sub_code="000660",
    sub_name="SK하이닉스",
    pair_id="sk",
):
    return {
        "pair_kind": "holding_nav",
        "pair_id": pair_id,
        "holding": {"code": hold_code, "name": hold_name},
        "subsidiary": {"code": sub_code, "name": sub_name, "shares": 146_100_000.0},
        "meta": {
            "pair_id": pair_id,
            "total_shares": 72_500_000,
            "treasury_shares": 2_500_000,
            "subsidiaries": [{"code": sub_code, "name": sub_name, "shares": 146_100_000.0}],
        },
    }


def _band(metric_name, *, p20, p80, current, current_pct, default_param, low=None, high=None):
    return {
        "metric": metric_name,
        "unit": "%",
        "low": low if low is not None else p20 - 5.0,
        "p20": p20,
        "p50": round((p20 + p80) / 2.0, 2),
        "p80": p80,
        "high": high if high is not None else p80 + 5.0,
        "current": current,
        "current_pct": current_pct,
        "days": 250,
        "default_param": default_param,
    }


class SuggestBase(TempDbMixin):
    async def seed(self):
        algo_suggestions._scan_cursor.clear()
        await seed_user("u1", email="u1@example.com")
        await seed_user("u2", email="u2@example.com")
        acc = await accounts.create_account("u1", name="NH 실계좌")
        self.aid = acc["account_id"]
        acc2 = await accounts.create_account("u2", name="타인 NH")
        self.aid2 = acc2["account_id"]
        await notifications_repo.upsert_notification_channel(
            "u1", "telegram", config={"bot_token": TOKEN, "chat_id": CHAT}, enabled=True, verified=True,
        )
        await notifications_repo.upsert_notification_channel(
            "u1", "kakao", config={"access_token": "kakao-tok"}, enabled=True, verified=True,
        )
        self.mid_gen = count(900)
        self.sent: list[dict] = []
        self.answers: list[dict] = []
        self.cleared: list[dict] = []

        async def fake_send(token, chat_id, text, *, reply_to_message_id=None, reply_markup=None):
            mid = next(self.mid_gen)
            self.sent.append({
                "token": token,
                "chat_id": chat_id,
                "text": text,
                "reply_to": reply_to_message_id,
                "reply_markup": reply_markup,
                "message_id": mid,
            })
            return mid

        async def fake_answer(token, cb_id, *, text=None, show_alert=False):
            self.answers.append({"token": token, "cb_id": cb_id, "text": text, "show_alert": show_alert})
            return True

        async def fake_edit(token, chat_id, message_id, *, reply_markup=None):
            self.cleared.append({"token": token, "chat_id": chat_id, "message_id": message_id, "reply_markup": reply_markup})
            return True

        self.eligible = [{"account_id": self.aid, "name": "NH 실계좌", "environment": "live", "account_mask": "***1234"}]
        self.cap_mock = AsyncMock(return_value={"side": "sell", "quantity": 100, "held": 100})
        self.book_mock = AsyncMock(return_value={"code": "005935", "name": "삼성전자우", "price": 70000.0})
        self.kakao_mock = AsyncMock(return_value=True)
        self.dispatch_mock = AsyncMock(return_value=1)
        self.link_mock = AsyncMock(return_value={"account_id": self.aid, "environment": "live", "provider": "namuh", "product": "stocks"})

        self.patches = [
            patch.object(telegram, "send_message_get_id", new=fake_send),
            patch.object(telegram, "answer_callback_query", new=fake_answer),
            patch.object(telegram, "edit_message_reply_markup", new=fake_edit),
            patch.object(kakao, "send_to_user", new=self.kakao_mock),
            patch.object(channels, "dispatch", new=self.dispatch_mock),
            patch.object(stock_orders, "eligible_accounts", new=AsyncMock(side_effect=lambda u: self.eligible if u == "u1" else [])),
            patch.object(stock_orders, "capacity", new=self.cap_mock),
            patch.object(stock_orders, "book", new=self.book_mock),
            patch.object(stock_orders, "link", new=self.link_mock),
            patch.object(algo_suggestions, "now_kst", new=lambda: TODAY_10),
        ]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)

    async def hold(self, code: str, name: str, qty: float = 100, *, user: str = "u1", account_id: str | None = None):
        aid = account_id or (self.aid if user == "u1" else self.aid2)
        await account_holdings.save(user, code, name, qty, 70000.0, account_id=aid)


class TriggerRuleTests(SuggestBase):
    async def test_switch_all_four_sell_roles_trigger_and_wrong_side_does_not(self):
        cases = [
            # (role, code, name, pair, live_inputs, band_triggered, band_wrong)
            (
                "common",
                "005930",
                "삼성전자",
                _pref_pair(),
                {"live": True, "error": None, "common_price": 90000.0, "preferred_price": 67410.0, "metric": 25.1},
                _band("괴리율", p20=19.8, p80=24.1, current=25.1, current_pct=88, default_param=24.1),
                _band("괴리율", p20=19.8, p80=24.1, current=21.0, current_pct=40, default_param=24.1),
            ),
            (
                "preferred",
                "005935",
                "삼성전자우",
                _pref_pair(),
                {"live": True, "error": None, "common_price": 90000.0, "preferred_price": 73800.0, "metric": 18.0},
                _band("괴리율", p20=19.8, p80=24.1, current=18.0, current_pct=8, default_param=19.8),
                _band("괴리율", p20=19.8, p80=24.1, current=22.5, current_pct=60, default_param=19.8),
            ),
            (
                "holding",
                "034730",
                "SK",
                _holding_pair(),
                {"live": True, "error": None, "holding_price": 120000.0, "sub_price": 200000.0, "metric": 82.0},
                _band("지분가치 대비 가격", p20=55.0, p80=78.0, current=82.0, current_pct=92, default_param=78.0),
                _band("지분가치 대비 가격", p20=55.0, p80=78.0, current=60.0, current_pct=35, default_param=78.0),
            ),
            (
                "subsidiary",
                "000660",
                "SK하이닉스",
                _holding_pair(),
                {"live": True, "error": None, "holding_price": 75000.0, "sub_price": 200000.0, "metric": 51.0},
                _band("지분가치 대비 가격", p20=55.0, p80=78.0, current=51.0, current_pct=7, default_param=55.0),
                _band("지분가치 대비 가격", p20=55.0, p80=78.0, current=70.0, current_pct=65, default_param=55.0),
            ),
        ]
        for role, code, name, pair, inputs_ok, band_ok, band_wrong in cases:
            with self.subTest(role=role):
                # DB 초기화 대신 각 역할에 clean 보유
                async with transaction() as db:
                    await db.execute("DELETE FROM account_holdings")
                    await db.execute("DELETE FROM algo_suggestions")
                self.sent.clear()
                self.cap_mock.reset_mock()
                await self.hold(code, name, 100)

                # 반대 방향(조건 미충족)이면 제안 없음 + capacity 호출도 없음
                wrong_inputs = {**inputs_ok, "metric": band_wrong["current"]}
                with patch.object(refs, "switch_pairs", AsyncMock(return_value=[pair])), \
                     patch.object(refs, "pair_inputs", AsyncMock(return_value=wrong_inputs)), \
                     patch.object(refs, "pair_band", AsyncMock(return_value=band_wrong)), \
                     patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}})):
                    n = await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10)
                self.assertEqual(n, 0)
                self.assertEqual(self.sent, [])
                self.cap_mock.assert_not_awaited()

                # 유리한 쪽(조건 충족)이면 교체 제안 발송
                with patch.object(refs, "switch_pairs", AsyncMock(return_value=[pair])), \
                     patch.object(refs, "pair_inputs", AsyncMock(return_value=inputs_ok)), \
                     patch.object(refs, "pair_band", AsyncMock(return_value=band_ok)), \
                     patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}})):
                    n = await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10)
                self.assertEqual(n, 1)
                self.assertEqual(len(self.sent), 1)
                self.cap_mock.assert_awaited_once_with("u1", self.aid, code, "sell", None)
                cb_data = self.sent[0]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
                self.assertLessEqual(len(cb_data.encode("utf-8")), 64)
                sid = int(cb_data.split(":")[1])
                row = await repo.get(sid)
                self.assertIsNotNone(row)
                self.assertEqual((row["kind"], row["sell_role"], row["pair_kind"]), ("switch", role, pair["pair_kind"]))
                self.assertEqual(row["param"], band_ok["default_param"])
                self.assertEqual(row["choices"], {"q1": 100, "q2": 50})
                self.assertEqual(self.kakao_mock.await_count, 0)
                self.assertEqual(self.dispatch_mock.await_count, 0)
                # 답장=메모 매핑 저장 확인
                self.assertEqual(await tg_repo.get_message_ref(KEY, CHAT, self.sent[0]["message_id"], "u1"), code)

    async def test_buy_preferred_and_holding_trigger_and_wrong_side_blocked(self):
        # 1) 우선주 매수: 괴리율 >= p80
        await self.hold("005935", "삼성전자우", 200)
        pref_meta = {"pair_id": "samsung", "pair_role": "common", "pair_code": "005930", "pair_name": "삼성전자", "traded_role": "preferred"}
        self.book_mock.return_value = {"code": "005935", "name": "삼성전자우", "price": 70000.0}

        # 괴리율 20% < p80(24.1) → 미발송
        with patch.object(refs, "switch_pairs", AsyncMock(return_value=[])), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}, "pref_spread": pref_meta})), \
             patch.object(refs, "reference", AsyncMock(return_value={"value": 87500.0, "live": True, "pair_role": "common"})), \
             patch.object(refs, "band", AsyncMock(return_value=_band("괴리율", p20=19.8, p80=24.1, current=20.0, current_pct=45, default_param=24.1))):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 0)

        # 괴리율 25.1% >= p80(24.1) → 발송 (20주, 50주)
        with patch.object(refs, "switch_pairs", AsyncMock(return_value=[])), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}, "pref_spread": pref_meta})), \
             patch.object(refs, "reference", AsyncMock(return_value={"value": 93458.0, "live": True, "pair_role": "common"})), \
             patch.object(refs, "band", AsyncMock(return_value=_band("괴리율", p20=19.8, p80=24.1, current=25.1, current_pct=88, default_param=24.1))):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 1)
        msg = self.sent[-1]
        self.assertIn("💡 분할 매수 제안 — 삼성전자우", msg["text"])
        self.assertIn("보유 200주 · 현재가 70,000원", msg["text"])
        kb = msg["reply_markup"]["inline_keyboard"]
        self.assertEqual([b["text"] for b in kb[0]], ["20주 연습", "50주 연습"])
        self.assertEqual([b["text"] for b in kb[1]], ["무시", "7일 끄기"])
        for row_btns in kb:
            for btn in row_btns:
                self.assertLessEqual(len(btn["callback_data"].encode("utf-8")), 64)
        self.cap_mock.assert_not_awaited()

        # 2) 지주사 매수: r <= p20
        async with transaction() as db:
            await db.execute("DELETE FROM account_holdings")
            await db.execute("DELETE FROM algo_suggestions")
        self.sent.clear()
        await self.hold("034730", "SK", 100)
        hold_meta = {"pair_id": "sk", "total_shares": 70_000_000, "treasury_shares": 0, "subsidiaries": [{"code": "000660", "name": "SK하이닉스", "shares": 1e7}]}
        self.book_mock.return_value = {"code": "034730", "name": "SK", "price": 50000.0}

        # r=70% > p20(55%) → 미발송
        with patch.object(refs, "switch_pairs", AsyncMock(return_value=[])), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}, "holding_nav": hold_meta})), \
             patch.object(refs, "reference", AsyncMock(return_value={"value": 71428.0, "live": True})), \
             patch.object(refs, "band", AsyncMock(return_value=_band("지분가치 대비 가격", p20=55.0, p80=78.0, current=70.0, current_pct=65, default_param=55.0))):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 0)

        # r=50% <= p20(55%) → 발송 (10주, 25주)
        with patch.object(refs, "switch_pairs", AsyncMock(return_value=[])), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}, "holding_nav": hold_meta})), \
             patch.object(refs, "reference", AsyncMock(return_value={"value": 100000.0, "live": True})), \
             patch.object(refs, "band", AsyncMock(return_value=_band("지분가치 대비 가격", p20=55.0, p80=78.0, current=50.0, current_pct=10, default_param=55.0))):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 1)
        self.assertIn("💡 분할 매수 제안 — SK", self.sent[0]["text"])
        self.assertIn("하위 10%", self.sent[0]["text"])
        self.assertEqual([b["text"] for b in self.sent[0]["reply_markup"]["inline_keyboard"][0]], ["10주 연습", "25주 연습"])

    async def test_common_stock_never_gets_buy_suggestion(self):
        await self.hold("005930", "삼성전자", 100)
        common_meta = {"pair_id": "samsung", "pair_role": "preferred", "pair_code": "005935", "pair_name": "삼성전자우", "traded_role": "common"}
        self.book_mock.return_value = {"code": "005930", "name": "삼성전자", "price": 90000.0}
        with patch.object(refs, "switch_pairs", AsyncMock(return_value=[])), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}, "pref_spread": common_meta})), \
             patch.object(refs, "reference", AsyncMock(return_value={"value": 75000.0, "live": True, "pair_role": "preferred"})), \
             patch.object(refs, "band", AsyncMock(return_value=_band("괴리율", p20=19.8, p80=24.1, current=16.7, current_pct=5, default_param=19.8))):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 0)
        self.assertEqual(self.sent, [])

    async def test_no_suggestion_when_live_missing_or_sellable_zero(self):
        await self.hold("005930", "삼성전자", 100)
        pair = _pref_pair()
        band_ok = _band("괴리율", p20=19.8, p80=24.1, current=25.1, current_pct=88, default_param=24.1)

        # live=False → 미발송
        with patch.object(refs, "switch_pairs", AsyncMock(return_value=[pair])), \
             patch.object(refs, "pair_inputs", AsyncMock(return_value={"live": False, "error": "장중가 없음", "metric": None})), \
             patch.object(refs, "pair_band", AsyncMock(return_value=band_ok)), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}})):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 0)

        # sellable=0 → 미발송
        self.cap_mock.return_value = {"side": "sell", "quantity": 0, "held": 100}
        live_ok = {"live": True, "error": None, "common_price": 90000.0, "preferred_price": 67410.0, "metric": 25.1}
        with patch.object(refs, "switch_pairs", AsyncMock(return_value=[pair])), \
             patch.object(refs, "pair_inputs", AsyncMock(return_value=live_ok)), \
             patch.object(refs, "pair_band", AsyncMock(return_value=band_ok)), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}})):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 0)
        self.assertEqual(self.sent, [])

    async def test_switch_wins_over_buy_and_more_extreme_switch_wins(self):
        await self.hold("034730", "SK", 100)
        p1 = _holding_pair(sub_code="000660", sub_name="SK하이닉스", pair_id="sk-hynix")
        p2 = _holding_pair(sub_code="017670", sub_name="SK텔레콤", pair_id="sk-tel")
        hold_meta = {"pair_id": "sk", "total_shares": 70_000_000, "treasury_shares": 0, "subsidiaries": [{"code": "000660", "name": "SK하이닉스", "shares": 1e7}]}
        self.book_mock.return_value = {"code": "034730", "name": "SK", "price": 50000.0}

        async def fake_inputs(u, a, pair):
            if pair["pair_id"] == "sk-hynix":
                return {"live": True, "error": None, "holding_price": 100000.0, "sub_price": 200000.0, "metric": 80.0}
            return {"live": True, "error": None, "holding_price": 100000.0, "sub_price": 50000.0, "metric": 85.0}

        async def fake_band(pair, role, metric):
            pct = 85 if pair["pair_id"] == "sk-hynix" else 97
            return _band("지분가치 대비 가격", p20=55.0, p80=78.0, current=metric, current_pct=pct, default_param=78.0)

        with patch.object(refs, "switch_pairs", AsyncMock(return_value=[p1, p2])), \
             patch.object(refs, "pair_inputs", AsyncMock(side_effect=fake_inputs)), \
             patch.object(refs, "pair_band", AsyncMock(side_effect=fake_band)), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}, "holding_nav": hold_meta})), \
             patch.object(refs, "reference", AsyncMock(return_value={"value": 100000.0, "live": True})), \
             patch.object(refs, "band", AsyncMock(return_value=_band("지분가치 대비 가격", p20=55.0, p80=78.0, current=50.0, current_pct=5, default_param=55.0))):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 1)
        self.assertEqual(len(self.sent), 1)
        self.assertIn("교체 매매 제안 — SK → SK텔레콤", self.sent[0]["text"])

    async def test_holding_switch_tie_breaks_by_largest_weight_pct(self):
        await self.hold("034730", "SK", 100)
        p_small = _holding_pair(sub_code="017670", sub_name="SK텔레콤", pair_id="sk-tel")
        p_large = _holding_pair(sub_code="000660", sub_name="SK하이닉스", pair_id="sk-hynix")
        shared_band = _band("지분가치 대비 가격", p20=55.0, p80=78.0, current=82.0, current_pct=92, default_param=78.0)

        async def fake_inputs(u, a, pair):
            weight = 15.0 if pair["pair_id"] == "sk-tel" else 61.3
            return {
                "live": True,
                "error": None,
                "holding_price": 120000.0,
                "sub_price": 200000.0,
                "metric": 82.0,
                "weight_pct": weight,
            }

        with patch.object(refs, "switch_pairs", AsyncMock(return_value=[p_small, p_large])), \
             patch.object(refs, "pair_inputs", AsyncMock(side_effect=fake_inputs)), \
             patch.object(refs, "pair_band", AsyncMock(return_value=shared_band)), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}})):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 1)
        self.assertEqual(len(self.sent), 1)
        self.assertIn("교체 매매 제안 — SK → SK하이닉스", self.sent[0]["text"])


class LimitsAndBudgetTests(SuggestBase):
    async def test_daily_cap_3_five_day_dedupe_quiet_until_and_expiry(self):
        for i in range(5):
            await self.hold(f"00001{i}", f"종목{i}", 100)

        async def fake_pairs(u, a, code):
            return [_pref_pair(common_code=code, common_name=f"종목{code[-1]}", pref_code=f"00002{code[-1]}", pref_name=f"종목{code[-1]}우", pair_id=f"p{code[-1]}")]

        live_ok = {"live": True, "error": None, "common_price": 90000.0, "preferred_price": 67410.0, "metric": 25.1}
        band_ok = _band("괴리율", p20=19.8, p80=24.1, current=25.1, current_pct=90, default_param=24.1)

        with patch.object(refs, "switch_pairs", AsyncMock(side_effect=fake_pairs)), \
             patch.object(refs, "pair_inputs", AsyncMock(return_value=live_ok)), \
             patch.object(refs, "pair_band", AsyncMock(return_value=band_ok)), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}})):
            # 하루 최대 3건
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 3)
            self.assertEqual(len(self.sent), 3)
            # 같은 날 다시 검사해도 추가 발송 없음
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 0)

            # 다음 날 첫 검사(scan_all)에서 어제 pending 3건이 모두 expired 로 전환되고,
            # 어제 안 보낸 나머지 2종목만 발송됨 (어제 보낸 3종목은 5일 중복 차단)
            day2 = datetime(2026, 12, 10, 10, 0, tzinfo=KST)
            self.sent.clear()
            self.assertEqual(await algo_suggestions.scan_all(now=day2), 2)
            for sid in (1, 2, 3):
                self.assertEqual((await repo.get(sid))["status"], "expired")

            # 4일 뒤(Dec 13)에는 Dec 9 대상이 아직 차단됨, 5일 뒤(Dec 14)에는 다시 허용
            day_4 = datetime(2026, 12, 13, 10, 0, tzinfo=KST)
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=day_4), 0)

            # 1번 제안 대상에 quiet_until = 20261216 설정 → Dec 14·Dec 16 모두 차단, Dec 17 허용
            first = await repo.get(1)
            async with transaction() as db:
                await db.execute("UPDATE algo_suggestions SET quiet_until = '20261216' WHERE suggestion_id = 1")
            self.assertTrue(await repo.is_blocked("u1", first["target_key"], datetime(2026, 12, 14, 10, 0, tzinfo=KST).date()))
            self.assertTrue(await repo.is_blocked("u1", first["target_key"], datetime(2026, 12, 16, 10, 0, tzinfo=KST).date()))
            self.assertFalse(await repo.is_blocked("u1", first["target_key"], datetime(2026, 12, 17, 10, 0, tzinfo=KST).date()))

    async def test_nh_budget_caps_pairs_at_20_per_scan(self):
        await self.hold("034730", "SK", 100)
        many_pairs = [
            _holding_pair(sub_code=f"0010{i:02d}", sub_name=f"자회사{i}", pair_id=f"sk-{i}")
            for i in range(25)
        ]
        pair_inputs_mock = AsyncMock(return_value={"live": False, "error": "skip", "metric": None})
        with patch.object(refs, "switch_pairs", AsyncMock(return_value=many_pairs)), \
             patch.object(refs, "pair_inputs", pair_inputs_mock), \
             patch.object(refs, "pair_band", AsyncMock(return_value=None)), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}})):
            await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10)
        self.assertEqual(pair_inputs_mock.await_count, 20)

    async def test_budget_rotation_scans_later_holdings_on_next_round(self):
        # 첫 번째 보유 종목(000100)이 20짝 예산을 모두 소진해도, 다음 회차에는
        # 두 번째 보유 종목(005930)부터 이어서 검사한다.
        await self.hold("000100", "지주A", 100)
        await self.hold("005930", "삼성전자", 100)
        heavy_pairs = [
            _holding_pair(hold_code="000100", hold_name="지주A", sub_code=f"0010{i:02d}", sub_name=f"자회사{i}", pair_id=f"a-{i}")
            for i in range(20)
        ]
        samsung_pair = _pref_pair()
        checked_codes: list[str] = []

        async def fake_pairs(u, a, code):
            checked_codes.append(code)
            return heavy_pairs if code == "000100" else [samsung_pair]

        async def fake_inputs(u, a, pair):
            if pair["pair_id"] == "samsung":
                return {"live": True, "error": None, "common_price": 90000.0, "preferred_price": 67410.0, "metric": 25.1}
            return {"live": False, "error": "skip", "metric": None}

        band_ok = _band("괴리율", p20=19.8, p80=24.1, current=25.1, current_pct=88, default_param=24.1)

        with patch.object(refs, "switch_pairs", AsyncMock(side_effect=fake_pairs)), \
             patch.object(refs, "pair_inputs", AsyncMock(side_effect=fake_inputs)), \
             patch.object(refs, "pair_band", AsyncMock(return_value=band_ok)), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}})):
            # 1회차: 000100이 예산 20을 다 써서 005930은 검사되지 않음
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 0)
            self.assertEqual(checked_codes, ["000100"])
            # 2회차: 멈춘 지점(005930)부터 시작해 제안 발송
            checked_codes.clear()
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 1)
            self.assertEqual(checked_codes[0], "005930")
        self.assertIn("삼성전자 → 삼성전자우", self.sent[0]["text"])

    async def test_one_suggestion_per_held_stock_per_five_days(self):
        # 지주사(034730)가 자회사A로 제안된 뒤 5일 안에는 자회사B로도 다시 제안되지 않는다.
        await self.hold("034730", "SK", 100)
        p1 = _holding_pair(sub_code="000660", sub_name="SK하이닉스", pair_id="sk-hynix")
        p2 = _holding_pair(sub_code="017670", sub_name="SK텔레콤", pair_id="sk-tel")
        band_ok = _band("지분가치 대비 가격", p20=55.0, p80=78.0, current=82.0, current_pct=92, default_param=78.0)

        async def fake_inputs(u, a, pair):
            weight = 61.3 if pair["pair_id"] == "sk-hynix" else 15.0
            return {
                "live": True,
                "error": None,
                "holding_price": 120000.0,
                "sub_price": 200000.0,
                "metric": 82.0,
                "weight_pct": weight,
            }

        pair_inputs_mock = AsyncMock(side_effect=fake_inputs)
        with patch.object(refs, "switch_pairs", AsyncMock(return_value=[p1, p2])), \
             patch.object(refs, "pair_inputs", pair_inputs_mock), \
             patch.object(refs, "pair_band", AsyncMock(return_value=band_ok)), \
             patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}})):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 1)
            self.assertIn("SK → SK하이닉스", self.sent[0]["text"])

            # 30분 뒤 재검사: 자회사B(SK텔레콤)도 같은 보유 종목 5일 쿨다운으로 차단
            pair_inputs_mock.reset_mock()
            later_same_day = datetime(2026, 12, 9, 10, 30, tzinfo=KST)
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=later_same_day), 0)
            pair_inputs_mock.assert_not_awaited()

            # 4일 뒤에도 차단, 5일 뒤에는 다시 허용
            day4 = datetime(2026, 12, 13, 10, 0, tzinfo=KST)
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=day4), 0)
            day5 = datetime(2026, 12, 14, 10, 0, tzinfo=KST)
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=day5), 1)

    async def test_setting_off_skips_user_and_scan_all_isolates_errors(self):
        await self.hold("005930", "삼성전자", 100)
        await user_settings.set_user_setting("u1", "algo_suggest", "0")
        pair_mock = AsyncMock(return_value=[_pref_pair()])
        with patch.object(refs, "switch_pairs", pair_mock):
            self.assertEqual(await algo_suggestions.scan_user("u1", TOKEN, CHAT, now=TODAY_10), 0)
        pair_mock.assert_not_awaited()

        # 한 사용자에서 예외가 나도 다른 사용자는 계속 검사
        await user_settings.set_user_setting("u1", "algo_suggest", "1")
        await notifications_repo.upsert_notification_channel(
            "u2", "telegram", config={"bot_token": TOKEN, "chat_id": "8880002"}, enabled=True, verified=True,
        )
        calls: list[str] = []

        async def fake_scan_user(user, token, chat_id, *, now=None):
            calls.append(user)
            if user == "u1":
                raise RuntimeError("boom")
            return 1

        with patch.object(algo_suggestions, "scan_user", side_effect=fake_scan_user):
            total = await algo_suggestions.scan_all(now=TODAY_10)
        self.assertEqual(total, 1)
        self.assertEqual(sorted(calls), ["u1", "u2"])

    async def test_scan_window_trading_days_and_hours(self):
        self.assertTrue(algo_suggestions.is_scan_window(datetime(2026, 12, 9, 9, 30, tzinfo=KST)))
        self.assertTrue(algo_suggestions.is_scan_window(datetime(2026, 12, 9, 14, 50, tzinfo=KST)))
        self.assertFalse(algo_suggestions.is_scan_window(datetime(2026, 12, 9, 9, 29, tzinfo=KST)))
        self.assertFalse(algo_suggestions.is_scan_window(datetime(2026, 12, 9, 14, 51, tzinfo=KST)))
        # 주말(토요일) · 공휴일(성탄절)
        self.assertFalse(algo_suggestions.is_scan_window(datetime(2026, 12, 12, 10, 0, tzinfo=KST)))
        self.assertFalse(algo_suggestions.is_scan_window(datetime(2026, 12, 25, 10, 0, tzinfo=KST)))

    async def test_run_loop_throttles_to_30_minutes_and_stops(self):
        stop = asyncio.Event()
        clocks = iter([
            datetime(2026, 12, 9, 10, 0, tzinfo=KST),
            datetime(2026, 12, 9, 10, 5, tzinfo=KST),
            datetime(2026, 12, 9, 10, 30, tzinfo=KST),
        ])
        scanned: list[datetime] = []

        async def fake_scan_all(*, now=None):
            scanned.append(now)
            if len(scanned) >= 2:
                stop.set()
            return 0

        def next_clock():
            try:
                return next(clocks)
            except StopIteration:
                stop.set()
                return datetime(2026, 12, 9, 10, 35, tzinfo=KST)

        with patch.object(algo_suggestions, "now_kst", side_effect=next_clock), \
             patch.object(algo_suggestions, "scan_all", side_effect=fake_scan_all):
            await asyncio.wait_for(
                algo_suggestions.run_loop(stop, wake_seconds=0.001, scan_interval_seconds=1800, initial_delay_seconds=0),
                timeout=2,
            )
        self.assertEqual(len(scanned), 2)
        self.assertEqual(scanned[0].minute, 0)
        self.assertEqual(scanned[1].minute, 30)


class CallbackHandlingTests(SuggestBase):
    async def _seed_suggestion(self, *, kind="switch", user="u1", account_id=None, now=TODAY_10):
        aid = account_id or (self.aid if user == "u1" else self.aid2)
        if kind == "switch":
            return await repo.create(
                user,
                aid,
                kind="switch",
                target_key="switch:005930:005935",
                stock_code="005930",
                stock_name="삼성전자",
                pair_code="005935",
                pair_name="삼성전자우",
                pair_kind="pref_spread",
                sell_role="common",
                param=24.1,
                metric=25.1,
                band=_band("괴리율", p20=19.8, p80=24.1, current=25.1, current_pct=88, default_param=24.1),
                choices={"q1": 100, "q2": 50},
                message_ref={"bot_key": KEY, "chat_id": CHAT, "message_id": 900},
                now=now,
            )
        return await repo.create(
            user,
            aid,
            kind="buy",
            target_key="buy:005935",
            stock_code="005935",
            stock_name="삼성전자우",
            pair_code="005930",
            pair_name="삼성전자",
            pair_kind="pref_spread",
            sell_role=None,
            param=24.1,
            metric=25.1,
            band=_band("괴리율", p20=19.8, p80=24.1, current=25.1, current_pct=88, default_param=24.1),
            choices={"q1": 20, "q2": 50},
            message_ref={"bot_key": KEY, "chat_id": CHAT, "message_id": 901},
            now=now,
        )

    async def _handle_cb(self, update):
        chats = (await telegram_bot.load_targets())[KEY]["chats"]
        return await telegram_bot.handle_update(TOKEN, chats, update)

    async def test_accept_switch_calls_algo_switches_create_with_exact_payload(self):
        sid = await self._seed_suggestion(kind="switch")
        fake_create = AsyncMock(return_value={"switch_id": 77})

        with patch.object(algo_switches, "create", new=fake_create):
            outcome = await self._handle_cb(_cb_update(f"sg:{sid}:q2", message_id=900, cb_id="cb-sw"))
        self.assertEqual(outcome, "suggest:accepted")
        fake_create.assert_awaited_once_with(
            "u1",
            self.aid,
            {
                "account_id": self.aid,
                "environment": "live",
                "pair_kind": "pref_spread",
                "sell_code": "005930",
                "buy_code": "005935",
                "quantity": 50,
                "days": 5,
                "param": 24.1,
                "speed": "patient",
                "dry_run": True,
                "client_order_id": f"suggest-{sid}",
            },
            source="telegram",
        )
        row = await repo.get(sid)
        self.assertEqual((row["status"], row["result_kind"], row["result_id"]), ("accepted", "switch", 77))
        self.assertEqual(len(self.answers), 1)
        self.assertEqual(len(self.cleared), 1)
        self.assertEqual(self.cleared[0]["message_id"], 900)
        self.assertIn("연습 모드로 시작했습니다", self.sent[0]["text"])
        self.assertIn(f"/portfolio?order=005930&account={self.aid}&mode=switch", self.sent[0]["text"])

    async def test_accept_buy_calls_algo_orders_create_with_exact_payload(self):
        sid = await self._seed_suggestion(kind="buy")
        fake_create = AsyncMock(return_value={"algo_id": 88})

        with patch.object(algo_orders, "create", new=fake_create):
            outcome = await self._handle_cb(_cb_update(f"sg:{sid}:q1", message_id=901, cb_id="cb-buy"))
        self.assertEqual(outcome, "suggest:accepted")
        fake_create.assert_awaited_once_with(
            "u1",
            self.aid,
            {
                "account_id": self.aid,
                "code": "005935",
                "side": "buy",
                "quantity": 20,
                "days": 5,
                "limit_kind": "pref_spread",
                "limit_param": 24.1,
                "speed": "patient",
                "dry_run": True,
                "environment": "live",
                "client_order_id": f"suggest-{sid}",
            },
            source="telegram",
        )
        row = await repo.get(sid)
        self.assertEqual((row["status"], row["result_kind"], row["result_id"]), ("accepted", "algo", 88))
        self.assertEqual(len(self.answers), 1)
        self.assertEqual(len(self.cleared), 1)
        self.assertIn(f"/portfolio?order=005935&account={self.aid}&mode=algo", self.sent[0]["text"])

    async def test_double_tap_creates_only_once(self):
        sid = await self._seed_suggestion(kind="buy")
        started = asyncio.Event()
        release = asyncio.Event()
        calls = 0

        async def slow_create(*args, **kwargs):
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            return {"algo_id": 99}

        with patch.object(algo_orders, "create", new=slow_create):
            t1 = asyncio.create_task(self._handle_cb(_cb_update(f"sg:{sid}:q1", cb_id="cb-1")))
            await started.wait()
            res2 = await self._handle_cb(_cb_update(f"sg:{sid}:q1", cb_id="cb-2"))
            release.set()
            res1 = await t1

        self.assertEqual(calls, 1)
        self.assertEqual(res1, "suggest:accepted")
        self.assertIn(res2, ("suggest:stale", "suggest:duplicate"))
        self.assertEqual(len(self.answers), 2)

    async def test_stale_yesterday_suggestion_refused(self):
        sid = await self._seed_suggestion(kind="buy", now=YESTERDAY_10)
        fake_create = AsyncMock(return_value={"algo_id": 1})
        with patch.object(algo_orders, "create", new=fake_create):
            outcome = await self._handle_cb(_cb_update(f"sg:{sid}:q1", message_id=901, cb_id="cb-old"))
        self.assertEqual(outcome, "suggest:stale")
        fake_create.assert_not_awaited()
        self.assertEqual((await repo.get(sid))["status"], "expired")
        self.assertEqual(len(self.answers), 1)
        self.assertIn("기한이 지났거나", self.answers[0]["text"])
        self.assertEqual(len(self.cleared), 1)

    async def test_foreign_account_unregistered_and_non_owner_refused(self):
        # u2 소유의 제안을 u1이 누름 → 거절 + u2의 행·버튼 무변경
        foreign_sid = await self._seed_suggestion(kind="buy", user="u2", account_id=self.aid2)
        fake_create = AsyncMock(return_value={"algo_id": 1})
        with patch.object(algo_orders, "create", new=fake_create):
            self.assertEqual(await self._handle_cb(_cb_update(f"sg:{foreign_sid}:q1", cb_id="cb-f")), "suggest:not_owner")
            self.assertEqual(await self._handle_cb(_cb_update(f"sg:{foreign_sid}:q1", chat_id="777", cb_id="cb-u")), "ignored:unregistered")
            self.assertEqual(await self._handle_cb(_cb_update(f"sg:{foreign_sid}:q1", sender_id="999", cb_id="cb-m")), "ignored:bot")
        fake_create.assert_not_awaited()
        self.assertEqual((await repo.get(foreign_sid))["status"], "pending")
        self.assertEqual(self.cleared, [])
        self.assertEqual(len(self.answers), 3)

    async def test_skip_and_mute_set_quiet_until(self):
        sid_skip = await self._seed_suggestion(kind="buy")
        self.assertEqual(await self._handle_cb(_cb_update(f"sg:{sid_skip}:skip", cb_id="cb-skip")), "suggest:dismissed")
        row_skip = await repo.get(sid_skip)
        self.assertEqual((row_skip["status"], row_skip["quiet_until"]), ("dismissed", "20261212"))

        sid_mute = await self._seed_suggestion(kind="switch")
        self.assertEqual(await self._handle_cb(_cb_update(f"sg:{sid_mute}:mute", cb_id="cb-mute")), "suggest:muted")
        row_mute = await repo.get(sid_mute)
        self.assertEqual((row_mute["status"], row_mute["quiet_until"]), ("muted", "20261216"))
        self.assertEqual(len(self.answers), 2)
        self.assertEqual(len(self.cleared), 2)

    async def test_create_failure_marks_failed_and_replies_reason(self):
        sid = await self._seed_suggestion(kind="buy")
        with patch.object(algo_orders, "create", new=AsyncMock(side_effect=BrokerError("매도 가능 수량이 부족합니다."))):
            outcome = await self._handle_cb(_cb_update(f"sg:{sid}:q1", cb_id="cb-fail"))
        self.assertEqual(outcome, "suggest:failed")
        self.assertEqual((await repo.get(sid))["status"], "failed")
        self.assertEqual(len(self.answers), 1)
        self.assertEqual(len(self.cleared), 1)
        self.assertIn("매도 가능 수량이 부족합니다.", self.sent[0]["text"])

    async def test_accept_buy_integrates_with_real_algo_orders_create(self):
        sid = await self._seed_suggestion(kind="buy")
        pref_meta = {"pair_id": "samsung", "pair_role": "common", "pair_code": "005930", "pair_name": "삼성전자", "traded_role": "preferred"}
        self.book_mock.return_value = {"code": "005935", "name": "삼성전자우", "price": 70000.0, "etf": False}
        with patch.object(refs, "applicable", AsyncMock(return_value={"fixed": {}, "pref_spread": pref_meta})), \
             patch.object(refs, "reference", AsyncMock(return_value={"value": 93500.0, "live": True, "pair_role": "common"})), \
             patch.object(algo_orders, "now_kst", new=lambda: TODAY_10):
            outcome = await self._handle_cb(_cb_update(f"sg:{sid}:q1", message_id=901, cb_id="cb-real"))
        self.assertEqual(outcome, "suggest:accepted")
        row = await repo.get(sid)
        self.assertEqual((row["status"], row["result_kind"]), ("accepted", "algo"))
        self.assertIsNotNone(row["result_id"])
        created = await algo_orders.detail("u1", row["result_id"])
        self.assertEqual(
            (created["source"], created["dry_run"], created["side"], created["target_quantity"], created["limit_kind"], created["limit_param"], created["client_order_id"]),
            ("telegram", True, "buy", 20, "pref_spread", 24.1, f"suggest-{sid}"),
        )


class TelegramHelperTests(TempDbMixin):
    async def test_telegram_callback_helpers_never_raise_on_error(self):
        with patch.object(telegram, "_api", new=AsyncMock(side_effect=ValueError("network"))):
            self.assertFalse(await telegram.answer_callback_query(TOKEN, "cb-1", text="ok"))
            self.assertFalse(await telegram.edit_message_reply_markup(TOKEN, CHAT, 900))
