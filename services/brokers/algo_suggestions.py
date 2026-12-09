"""분할 주문·교체 매매 텔레그램 제안(3단계). 계약: docs/algo-suggestions.md

보유 종목이 과거 250거래일 분포의 유리한 끝에 들어오면 텔레그램으로 제안하고,
버튼을 누르면 연습 모드(``dry_run=True``) 분할 매수 또는 교체 매매만 시작한다.
실주문 전환은 허브 주문 창에서만 한다.

안전·예산 규칙:
- 판단은 NH 장중가로만 한다(스냅샷 대체 없음).
- 텔레그램 전용(카카오 등 다른 채널 발송 금지).
- 한 번 검사에서 사용자당 짝 최대 20개만 조회한다.
- 매도 가능 수량(``stock_orders.capacity``)은 실제로 보낼 교체 제안에 대해서만 확인한다.
- 하루 최대 3건, 같은 ``target_key`` 는 5일에 한 번, ``quiet_until``(포함) 준수.
- 버튼 수락은 ``pending`` → ``accepting`` 원자 전이로 중복 탭을 막는다.
"""

from __future__ import annotations

import asyncio
import logging
import math
import sqlite3
from datetime import datetime, time, timedelta
from typing import Any
from urllib.parse import urlencode

import httpx

from core import ecosystem
from core.errors import DBError
from domain import stock_orders as order_rules
from domain.market_calendar import is_trading_day
from domain.timeutil import now_kst
from repositories import account_holdings, user_settings
from repositories import algo_suggestions as repo
from repositories import telegram_bot as telegram_bot_repo
from repositories.broker_secrets import BrokerError
from services.brokers import algo_orders, algo_switches, stock_orders
from services.brokers import algo_references as refs
from services.notifications import telegram, telegram_refs

logger = logging.getLogger(__name__)

WAKE_SECONDS = 300
SCAN_INTERVAL_SECONDS = 1800
INITIAL_DELAY_SECONDS = 60
WINDOW_START = time(9, 30)
WINDOW_END = time(14, 50)

MAX_DAILY_PER_USER = 3
COOLDOWN_DAYS = 5
SKIP_QUIET_DAYS = 3
MUTE_QUIET_DAYS = 7
MAX_PAIRS_PER_SCAN = 20

DEFAULT_DAYS = 5
DEFAULT_SPEED = "patient"
SELL_COST_RATE = 0.003

SETTING_KEY = "algo_suggest"
STALE_MESSAGE = "기한이 지났거나 이미 처리한 제안입니다."

_HIGH_SELL_ROLES = frozenset({"common", "holding"})
_LOW_SELL_ROLES = frozenset({"preferred", "subsidiary"})
_CHOICES = frozenset({"q1", "q2", "skip", "mute"})
_NH_ERRORS = (BrokerError, httpx.HTTPError, ValueError, TypeError, KeyError, TimeoutError)
_CREATE_ERRORS = (httpx.HTTPError, ValueError, TypeError, KeyError, ImportError, TimeoutError)
_LOOP_ERRORS = (DBError, sqlite3.Error, httpx.HTTPError, BrokerError, OSError)

# 사용자별 검사 시작 위치 — 20짝 예산이 앞선 보유 종목에서 소진돼도 다음 회차에 이어서 검사한다.
_scan_cursor: dict[str, int] = {}


def _norm_code(code: Any) -> str:
    return str(code or "").strip().upper()


def _finite_num(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _pos_num(value: Any) -> float | None:
    number = _finite_num(value)
    return number if number is not None and number > 0 else None


def is_scan_window(now: datetime) -> bool:
    """거래일 09:30~14:50(KST) 안에 있는지."""
    known = is_trading_day(now.date())
    trading = now.weekday() < 5 if known is None else bool(known)
    if not trading:
        return False
    clock = now.timetz().replace(tzinfo=None)
    return WINDOW_START <= clock <= WINDOW_END


def _is_high_side(kind: str, pair_kind: str, sell_role: str | None) -> bool:
    if kind == "switch":
        return sell_role in _HIGH_SELL_ROLES
    return pair_kind == "pref_spread"


def _is_triggered(kind: str, pair_kind: str, sell_role: str | None, metric: float, default_param: float) -> bool:
    if _is_high_side(kind, pair_kind, sell_role):
        return metric >= default_param
    return metric <= default_param


def _extremity(high_side: bool, metric: float, default_param: float, band: dict[str, Any]) -> tuple[float, float]:
    """밴드 극단성 점수(클수록 극단): (유리 방향 백분위, 밴드 폭 대비 초과 거리)."""
    current_pct = _finite_num(band.get("current_pct"))
    pct_score = (current_pct if high_side else 100.0 - current_pct) if current_pct is not None else 0.0
    low = _finite_num(band.get("low"))
    high = _finite_num(band.get("high"))
    span = max((high - low) if (low is not None and high is not None) else 0.0, 1e-6)
    excess = (metric - default_param) if high_side else (default_param - metric)
    return (pct_score, excess / span)


def _metric_label(pair_kind: str, band: dict[str, Any] | None) -> str:
    if isinstance(band, dict) and band.get("metric"):
        return str(band["metric"])
    return "괴리율" if pair_kind == "pref_spread" else "지분가치 대비 가격"


def _band_detail(high_side: bool, param: float, band: dict[str, Any] | None) -> str:
    current_pct = _finite_num((band or {}).get("current_pct"))
    if current_pct is None:
        return f"기준 {param:.1f}%"
    if high_side:
        rank = max(0, min(100, 100 - round(current_pct)))
        return f"최근 1년 상위 {rank}%, 기준 {param:.1f}%"
    rank = max(0, min(100, round(current_pct)))
    return f"최근 1년 하위 {rank}%, 기준 {param:.1f}%"


def _callback_data(suggestion_id: int, choice: str) -> str:
    data = f"sg:{int(suggestion_id)}:{choice}"
    if len(data.encode("utf-8")) > 64:
        raise ValueError("callback_data exceeds 64 bytes")
    return data


def build_message_and_markup(
    suggestion_id: int,
    *,
    kind: str,
    stock_name: str,
    pair_name: str | None,
    pair_kind: str,
    sell_role: str | None,
    metric: float,
    param: float,
    band: dict[str, Any] | None,
    choices: dict[str, int],
    held_qty: int,
    price: float | None = None,
    est_buy_qty: int | None = None,
) -> tuple[str, dict[str, Any]]:
    """텔레그램 제안 메시지 본문과 인라인 키보드."""
    high_side = _is_high_side(kind, pair_kind, sell_role)
    metric_label = _metric_label(pair_kind, band)
    detail = _band_detail(high_side, param, band)
    q1 = int(choices["q1"])
    q2 = int(choices.get("q2") or q1)

    if kind == "switch":
        target_name = pair_name or ""
        est_text = f" · 예상 매수 {target_name} 약 {est_buy_qty:,}주" if est_buy_qty else ""
        text = (
            f"💡 교체 매매 제안 — {stock_name} → {target_name}\n"
            f"{metric_label} {metric:.1f}% ({detail})\n"
            f"보유 {stock_name} {held_qty:,}주{est_text}\n"
            f"누르면 연습 모드로 {DEFAULT_DAYS}거래일 교체를 시작합니다. 실제 주문은 나가지 않습니다."
        )
        qty_row = [{"text": f"전량 {q1:,}주 연습", "callback_data": _callback_data(suggestion_id, "q1")}]
        if q2 != q1:
            qty_row.append({"text": f"절반 {q2:,}주 연습", "callback_data": _callback_data(suggestion_id, "q2")})
    else:
        price_text = f" · 현재가 {price:,.0f}원" if price is not None else ""
        text = (
            f"💡 분할 매수 제안 — {stock_name}\n"
            f"{metric_label} {metric:.1f}% ({detail})\n"
            f"보유 {held_qty:,}주{price_text}\n"
            f"누르면 연습 모드로 {DEFAULT_DAYS}거래일 분할 매수를 시작합니다. 실제 주문은 나가지 않습니다."
        )
        qty_row = [{"text": f"{q1:,}주 연습", "callback_data": _callback_data(suggestion_id, "q1")}]
        if q2 != q1:
            qty_row.append({"text": f"{q2:,}주 연습", "callback_data": _callback_data(suggestion_id, "q2")})

    markup = {
        "inline_keyboard": [
            qty_row,
            [
                {"text": "무시", "callback_data": _callback_data(suggestion_id, "skip")},
                {"text": "7일 끄기", "callback_data": _callback_data(suggestion_id, "mute")},
            ],
        ]
    }
    return text, markup


def _order_deep_link(code: str, account_id: str, mode: str) -> str:
    query = urlencode({"order": code, "account": account_id, "mode": mode})
    path = f"/portfolio?{query}"
    entry = ecosystem.tool("value-invest")
    base = ecosystem.resolved_url(entry) if entry else ""
    return f"{base.rstrip('/')}{path}" if base else path


def _switch_role_and_sides(pair: dict[str, Any], code: str) -> tuple[str, dict[str, Any], dict[str, Any]] | None:
    pair_kind = pair.get("pair_kind")
    if pair_kind == "pref_spread":
        common = pair.get("common") if isinstance(pair.get("common"), dict) else {}
        preferred = pair.get("preferred") if isinstance(pair.get("preferred"), dict) else {}
        if _norm_code(common.get("code")) == code:
            return "common", common, preferred
        if _norm_code(preferred.get("code")) == code:
            return "preferred", preferred, common
    elif pair_kind == "holding_nav":
        holding = pair.get("holding") if isinstance(pair.get("holding"), dict) else {}
        subsidiary = pair.get("subsidiary") if isinstance(pair.get("subsidiary"), dict) else {}
        if _norm_code(holding.get("code")) == code:
            return "holding", holding, subsidiary
        if _norm_code(subsidiary.get("code")) == code:
            return "subsidiary", subsidiary, holding
    return None


def _pair_prices(pair_kind: str, sell_role: str, inputs: dict[str, Any]) -> tuple[float | None, float | None]:
    if pair_kind == "pref_spread":
        common_p = _pos_num(inputs.get("common_price"))
        pref_p = _pos_num(inputs.get("preferred_price"))
        return (common_p, pref_p) if sell_role == "common" else (pref_p, common_p)
    if pair_kind == "holding_nav":
        hold_p = _pos_num(inputs.get("holding_price"))
        sub_p = _pos_num(inputs.get("sub_price"))
        return (hold_p, sub_p) if sell_role == "holding" else (sub_p, hold_p)
    return None, None


def _is_preferred_meta(meta: dict[str, Any]) -> bool:
    traded = meta.get("traded_role")
    if traded is not None:
        return traded == "preferred"
    return meta.get("pair_role") == "common"


async def _evaluate_switch_pairs(
    user: str,
    account_id: str,
    code: str,
    stock_name: str,
    held_qty: int,
    today,
    budget: list[int],
) -> list[dict[str, Any]]:
    try:
        pairs = await refs.switch_pairs(user, account_id, code)
    except _NH_ERRORS:
        return []
    found: list[dict[str, Any]] = []
    for pair in pairs or []:
        if not isinstance(pair, dict):
            continue
        pair_kind = pair.get("pair_kind")
        if pair_kind not in ("pref_spread", "holding_nav"):
            continue
        sides = _switch_role_and_sides(pair, code)
        if sides is None:
            continue
        sell_role, sell_info, buy_info = sides
        buy_code = _norm_code(buy_info.get("code"))
        if not buy_code or buy_code == code:
            continue
        target_key = f"switch:{code}:{buy_code}"
        if await repo.is_blocked(user, target_key, today, cooldown_days=COOLDOWN_DAYS):
            continue
        if budget[0] >= MAX_PAIRS_PER_SCAN:
            break
        budget[0] += 1
        try:
            inputs = await refs.pair_inputs(user, account_id, pair)
        except _NH_ERRORS:
            continue
        if not isinstance(inputs, dict) or not inputs.get("live"):
            continue
        metric = _finite_num(inputs.get("metric"))
        sell_price, buy_price = _pair_prices(pair_kind, sell_role, inputs)
        if metric is None or sell_price is None or buy_price is None:
            continue
        try:
            band = await refs.pair_band(pair, sell_role, metric)
        except _NH_ERRORS:
            continue
        if not isinstance(band, dict):
            continue
        default_param = _finite_num(band.get("default_param"))
        if default_param is None:
            continue
        if not _is_triggered("switch", pair_kind, sell_role, metric, default_param):
            continue
        high_side = _is_high_side("switch", pair_kind, sell_role)
        found.append({
            "kind": "switch",
            "account_id": account_id,
            "target_key": target_key,
            "stock_code": code,
            "stock_name": str(sell_info.get("name") or stock_name or code),
            "pair_code": buy_code,
            "pair_name": str(buy_info.get("name") or buy_code),
            "pair_kind": pair_kind,
            "sell_role": sell_role,
            "param": default_param,
            "metric": metric,
            "band": band,
            "held_qty": held_qty,
            "sell_price": sell_price,
            "buy_price": buy_price,
            "weight_pct": _finite_num(inputs.get("weight_pct")),
            "extremity": _extremity(high_side, metric, default_param, band),
        })
    return found


async def _evaluate_buy_candidates(
    user: str,
    account_id: str,
    code: str,
    stock_name: str,
    held_qty: int,
    today,
    budget: list[int],
    book_cache: dict[tuple[str, str], dict[str, Any] | None],
) -> list[dict[str, Any]]:
    target_key = f"buy:{code}"
    if await repo.is_blocked(user, target_key, today, cooldown_days=COOLDOWN_DAYS):
        return []
    try:
        metas = await refs.applicable(user, account_id, code)
    except _NH_ERRORS:
        return []
    if not isinstance(metas, dict):
        return []

    eligible_kinds: list[tuple[str, dict[str, Any]]] = []
    pref_meta = metas.get("pref_spread")
    if isinstance(pref_meta, dict) and _is_preferred_meta(pref_meta):
        eligible_kinds.append(("pref_spread", pref_meta))
    holding_meta = metas.get("holding_nav")
    if isinstance(holding_meta, dict):
        eligible_kinds.append(("holding_nav", holding_meta))
    if not eligible_kinds:
        return []

    found: list[dict[str, Any]] = []
    for pair_kind, meta in eligible_kinds:
        if budget[0] >= MAX_PAIRS_PER_SCAN:
            break
        budget[0] += 1
        cache_key = (account_id, code)
        if cache_key not in book_cache:
            try:
                book_cache[cache_key] = await stock_orders.book(user, account_id, code)
            except _NH_ERRORS:
                book_cache[cache_key] = None
        snapshot = book_cache[cache_key]
        price = _pos_num(snapshot.get("price")) if isinstance(snapshot, dict) else None
        if price is None:
            continue
        try:
            reference = await refs.reference(user, account_id, code, pair_kind, meta)
        except _NH_ERRORS:
            continue
        if not isinstance(reference, dict) or not reference.get("live"):
            continue
        ref_value = _pos_num(reference.get("value"))
        if ref_value is None:
            continue
        metric = refs.live_metric(pair_kind, meta, price, ref_value)
        if metric is None:
            continue
        try:
            band = await refs.band(pair_kind, meta, "buy", metric)
        except _NH_ERRORS:
            continue
        if not isinstance(band, dict):
            continue
        default_param = _finite_num(band.get("default_param"))
        if default_param is None:
            continue
        if not _is_triggered("buy", pair_kind, None, metric, default_param):
            continue
        high_side = _is_high_side("buy", pair_kind, None)
        found.append({
            "kind": "buy",
            "account_id": account_id,
            "target_key": target_key,
            "stock_code": code,
            "stock_name": str(stock_name or (snapshot.get("name") if isinstance(snapshot, dict) else None) or code),
            "pair_code": _norm_code(meta.get("pair_code")) if pair_kind == "pref_spread" else None,
            "pair_name": str(meta.get("pair_name")).strip() if pair_kind == "pref_spread" and meta.get("pair_name") else None,
            "pair_kind": pair_kind,
            "sell_role": None,
            "param": default_param,
            "metric": metric,
            "band": band,
            "held_qty": held_qty,
            "price": price,
            "weight_pct": None,
            "extremity": _extremity(high_side, metric, default_param, band),
        })
    return found


def _priority_key(candidate: dict[str, Any]) -> tuple[int, tuple[float, float], float, int]:
    weight = (
        float(candidate["weight_pct"])
        if candidate.get("sell_role") == "holding" and candidate.get("weight_pct") is not None
        else 0.0
    )
    return (1 if candidate["kind"] == "switch" else 0, candidate["extremity"], weight, int(candidate["held_qty"]))


async def _send_candidate(
    user: str,
    token: str,
    chat_id: str,
    candidate: dict[str, Any],
    *,
    now: datetime,
) -> bool:
    kind = candidate["kind"]
    account_id = candidate["account_id"]
    stock_code = candidate["stock_code"]

    est_buy_qty: int | None = None
    display_qty: int
    if kind == "switch":
        try:
            cap = await stock_orders.capacity(user, account_id, stock_code, "sell", None)
        except _NH_ERRORS:
            return False
        sellable = int(float(cap.get("quantity") or 0)) if isinstance(cap, dict) else 0
        if sellable <= 0:
            return False
        q1 = sellable
        q2 = max(1, sellable // 2)
        display_qty = sellable
        est_buy_qty = max(
            1,
            math.floor(sellable * candidate["sell_price"] * (1.0 - SELL_COST_RATE) / candidate["buy_price"]),
        )
        choices = {"q1": q1, "q2": q2}
    else:
        held_qty = int(candidate["held_qty"])
        if held_qty <= 0:
            return False
        q1 = max(1, int(held_qty * 0.10))
        q2 = max(1, int(held_qty * 0.25))
        display_qty = held_qty
        choices = {"q1": q1, "q2": q2}

    suggestion_id = await repo.create(
        user,
        account_id,
        kind=kind,
        target_key=candidate["target_key"],
        stock_code=stock_code,
        stock_name=candidate["stock_name"],
        pair_code=candidate["pair_code"],
        pair_name=candidate["pair_name"],
        pair_kind=candidate["pair_kind"],
        sell_role=candidate["sell_role"],
        param=candidate["param"],
        metric=candidate["metric"],
        band=candidate["band"],
        choices=choices,
        now=now,
    )
    text, markup = build_message_and_markup(
        suggestion_id,
        kind=kind,
        stock_name=candidate["stock_name"],
        pair_name=candidate["pair_name"],
        pair_kind=candidate["pair_kind"],
        sell_role=candidate["sell_role"],
        metric=candidate["metric"],
        param=candidate["param"],
        band=candidate["band"],
        choices=choices,
        held_qty=display_qty,
        price=candidate.get("price"),
        est_buy_qty=est_buy_qty,
    )
    message_id = await telegram.send_message_get_id(token, chat_id, text, reply_markup=markup)
    if message_id is None:
        await repo.delete(suggestion_id)
        return False
    await repo.set_message_ref(
        suggestion_id,
        {
            "bot_key": telegram_bot_repo.bot_key(token),
            "chat_id": str(chat_id),
            "message_id": int(message_id),
        },
    )
    await telegram_refs.remember(user, token, chat_id, message_id, stock_code)
    return True


async def scan_user(user: str, token: str, chat_id: str, *, now: datetime | None = None) -> int:
    """사용자 1명의 보유 종목을 검사해 텔레그램 제안을 보낸다. 보낸 건수를 돌려준다."""
    current = now or now_kst()
    today = current.date()
    if await user_settings.get_user_setting(user, SETTING_KEY) == "0":
        return 0
    sent_today = await repo.count_on_date(user, today)
    if sent_today >= MAX_DAILY_PER_USER:
        return 0
    accounts = await stock_orders.eligible_accounts(user)
    if not accounts:
        return 0

    entries: list[tuple[str, str, str, int]] = []
    for acc in accounts:
        account_id = acc["account_id"]
        positions = await account_holdings.list_positions(user, account_id)
        for pos in positions:
            code = _norm_code(pos.get("stock_code"))
            if not order_rules.STOCK_CODE.fullmatch(code):
                continue
            held_qty = int(float(pos.get("quantity") or 0))
            if held_qty <= 0:
                continue
            stock_name = str(pos.get("stock_name") or code).strip()
            entries.append((account_id, code, stock_name, held_qty))
    if not entries:
        return 0

    budget = [0]
    book_cache: dict[tuple[str, str], dict[str, Any] | None] = {}
    by_stock: dict[str, list[dict[str, Any]]] = {}

    total_entries = len(entries)
    start = _scan_cursor.get(user, 0) % total_entries
    checked = 0
    for offset in range(total_entries):
        if budget[0] >= MAX_PAIRS_PER_SCAN:
            break
        account_id, code, stock_name, held_qty = entries[(start + offset) % total_entries]
        if await repo.is_stock_in_cooldown(user, code, today, cooldown_days=COOLDOWN_DAYS):
            checked += 1
            continue
        switch_hits = await _evaluate_switch_pairs(user, account_id, code, stock_name, held_qty, today, budget)
        buy_hits = await _evaluate_buy_candidates(
            user, account_id, code, stock_name, held_qty, today, budget, book_cache
        )
        if switch_hits or buy_hits:
            by_stock.setdefault(code, []).extend(switch_hits)
            by_stock[code].extend(buy_hits)
        checked += 1
    _scan_cursor[user] = (start + checked) % total_entries

    if not by_stock:
        return 0

    ranked_groups: list[list[dict[str, Any]]] = []
    for candidates in by_stock.values():
        candidates.sort(key=_priority_key, reverse=True)
        ranked_groups.append(candidates)
    ranked_groups.sort(key=lambda group: _priority_key(group[0]), reverse=True)

    sent_now = 0
    for group in ranked_groups:
        if sent_today >= MAX_DAILY_PER_USER:
            break
        for candidate in group:
            if await repo.is_stock_in_cooldown(user, candidate["stock_code"], today, cooldown_days=COOLDOWN_DAYS):
                break
            if await repo.is_blocked(user, candidate["target_key"], today, cooldown_days=COOLDOWN_DAYS):
                continue
            if await _send_candidate(user, token, chat_id, candidate, now=current):
                sent_today += 1
                sent_now += 1
                break
    return sent_now


async def scan_all(*, now: datetime | None = None) -> int:
    """모든 대상 사용자를 한 번 검사한다. 보낸 제안 총 건수를 돌려준다."""
    current = now or now_kst()
    await repo.expire_old_pending(current.date(), now=current)
    channels = await telegram_bot_repo.list_bot_channels()
    total = 0
    for ch in channels:
        user = ch["google_sub"]
        config = ch.get("config") or {}
        token = str(config.get("bot_token") or telegram.default_token() or "").strip()
        chat_id = str(config.get("chat_id") or "").strip()
        if not token or not chat_id:
            continue
        try:
            total += await scan_user(user, token, chat_id, now=current)
        except Exception as exc:  # noqa: BLE001 — 사용자 하나의 장애가 다른 사용자 제안 검사를 멈추지 않게 격리
            logger.warning("algo suggestions scan failed user=%s: %s", user[:8], type(exc).__name__)
    return total


def _resolve_message_id(row: dict[str, Any], chat_id: str, message_id: int | None) -> int | None:
    if isinstance(message_id, int) and message_id > 0:
        return message_id
    ref = row.get("message_ref")
    if isinstance(ref, dict) and str(ref.get("chat_id") or "") == str(chat_id):
        mid = ref.get("message_id")
        if isinstance(mid, int) and mid > 0:
            return mid
    return None


async def _clear_buttons(token: str, chat_id: str, message_id: int | None) -> None:
    if message_id:
        await telegram.edit_message_reply_markup(token, chat_id, message_id)


async def handle_callback(
    google_sub: str,
    token: str,
    chat_id: str,
    callback_query_id: str,
    data: str,
    *,
    message_id: int | None = None,
) -> str:
    """``sg:<suggestion_id>:<choice>`` 버튼 콜백을 검증·실행한다."""
    parts = str(data or "").split(":")
    if len(parts) != 3 or parts[0] != "sg" or not parts[1].isdigit() or parts[2] not in _CHOICES:
        await telegram.answer_callback_query(token, callback_query_id)
        return "suggest:invalid"

    suggestion_id = int(parts[1])
    choice = parts[2]
    row = await repo.get(suggestion_id)

    # 소유자 불일치 또는 없는 제안 — 타인의 메시지·행은 건드리지 않는다.
    if row is None or row["google_sub"] != google_sub:
        await telegram.answer_callback_query(token, callback_query_id, text=STALE_MESSAGE)
        return "suggest:not_owner"

    now = now_kst()
    target_mid = _resolve_message_id(row, chat_id, message_id)
    created_day = repo.kst_date_of(row.get("created_at"))

    if row["status"] != "pending" or created_day != now.date():
        if row["status"] == "pending" and (created_day is None or created_day < now.date()):
            await repo.expire_one(suggestion_id, google_sub, now=now)
        await _clear_buttons(token, chat_id, target_mid)
        await telegram.answer_callback_query(token, callback_query_id, text=STALE_MESSAGE)
        await telegram.send_message_get_id(token, chat_id, STALE_MESSAGE, reply_to_message_id=target_mid)
        return "suggest:stale"

    if choice in ("skip", "mute"):
        days = SKIP_QUIET_DAYS if choice == "skip" else MUTE_QUIET_DAYS
        status = "dismissed" if choice == "skip" else "muted"
        quiet_until = (now.date() + timedelta(days=days)).strftime("%Y%m%d")
        if not await repo.decide_quiet(suggestion_id, google_sub, status, quiet_until, now=now):
            await _clear_buttons(token, chat_id, target_mid)
            await telegram.answer_callback_query(token, callback_query_id, text=STALE_MESSAGE)
            return "suggest:stale"
        reply = f"{days}일간 같은 제안을 보내지 않습니다."
        await _clear_buttons(token, chat_id, target_mid)
        await telegram.answer_callback_query(token, callback_query_id, text=reply)
        await telegram.send_message_get_id(token, chat_id, reply, reply_to_message_id=target_mid)
        return f"suggest:{status}"

    # q1 / q2 — 연습 모드 시작
    raw_qty = (row.get("choices") or {}).get(choice)
    quantity = int(raw_qty) if isinstance(raw_qty, (int, float)) and raw_qty >= 1 else 0
    if quantity < 1:
        await _clear_buttons(token, chat_id, target_mid)
        await telegram.answer_callback_query(token, callback_query_id, text="선택한 수량이 올바르지 않습니다.")
        return "suggest:invalid"

    if not await repo.claim_accepting(suggestion_id, google_sub, now=now):
        await _clear_buttons(token, chat_id, target_mid)
        await telegram.answer_callback_query(token, callback_query_id, text=STALE_MESSAGE)
        return "suggest:duplicate"

    client_order_id = f"suggest-{suggestion_id}"
    try:
        link = await stock_orders.link(google_sub, row["account_id"])
        environment = link["environment"]
        if row["kind"] == "switch":
            request_body = {
                "account_id": row["account_id"],
                "environment": environment,
                "pair_kind": row["pair_kind"],
                "sell_code": row["stock_code"],
                "buy_code": row["pair_code"],
                "quantity": quantity,
                "days": DEFAULT_DAYS,
                "param": float(row["param"]),
                "speed": DEFAULT_SPEED,
                "dry_run": True,
                "client_order_id": client_order_id,
            }
            created = await algo_switches.create(google_sub, row["account_id"], request_body, source="telegram")
            result_kind = "switch"
            result_id = created.get("switch_id") if isinstance(created, dict) else None
            mode = "switch"
        else:
            request_body = {
                "account_id": row["account_id"],
                "code": row["stock_code"],
                "side": "buy",
                "quantity": quantity,
                "days": DEFAULT_DAYS,
                "limit_kind": row["pair_kind"],
                "limit_param": float(row["param"]),
                "speed": DEFAULT_SPEED,
                "dry_run": True,
                "environment": environment,
                "client_order_id": client_order_id,
            }
            created = await algo_orders.create(google_sub, row["account_id"], request_body, source="telegram")
            result_kind = "algo"
            result_id = created.get("algo_id") if isinstance(created, dict) else None
            mode = "algo"
    except BrokerError as exc:
        await repo.finish_failed(suggestion_id, now=now_kst())
        await _clear_buttons(token, chat_id, target_mid)
        await telegram.answer_callback_query(token, callback_query_id, text="시작하지 못했습니다.")
        await telegram.send_message_get_id(
            token, chat_id, f"연습 주문을 시작하지 못했습니다: {exc}", reply_to_message_id=target_mid
        )
        return "suggest:failed"
    except _CREATE_ERRORS as exc:
        logger.warning("algo suggestion accept failed id=%s: %s", suggestion_id, type(exc).__name__)
        await repo.finish_failed(suggestion_id, now=now_kst())
        await _clear_buttons(token, chat_id, target_mid)
        await telegram.answer_callback_query(token, callback_query_id, text="시작하지 못했습니다.")
        await telegram.send_message_get_id(
            token, chat_id, "일시적인 오류로 연습 주문을 시작하지 못했습니다.", reply_to_message_id=target_mid
        )
        return "suggest:failed"

    await repo.finish_accepted(suggestion_id, result_kind, result_id, now=now_kst())
    await _clear_buttons(token, chat_id, target_mid)
    await telegram.answer_callback_query(token, callback_query_id, text="연습 모드로 시작했습니다.")
    deep_link = _order_deep_link(row["stock_code"], row["account_id"], mode)
    reply_text = f"연습 모드로 시작했습니다. 허브 주문 창에서 확인 후 실주문으로 전환하세요.\n{deep_link}"
    reply_mid = await telegram.send_message_get_id(token, chat_id, reply_text, reply_to_message_id=target_mid)
    if reply_mid:
        await telegram_refs.remember(google_sub, token, chat_id, reply_mid, row["stock_code"])
    return "suggest:accepted"


async def run_loop(
    stop: asyncio.Event,
    *,
    wake_seconds: float = WAKE_SECONDS,
    scan_interval_seconds: float = SCAN_INTERVAL_SECONDS,
    initial_delay_seconds: float = INITIAL_DELAY_SECONDS,
) -> None:
    """5분마다 깨어나 거래일 09:30~14:50이고 마지막 검사에서 30분 경과 시 검사한다."""
    try:
        await asyncio.wait_for(stop.wait(), timeout=initial_delay_seconds)
        return
    except TimeoutError:
        pass
    last_scan: datetime | None = None
    while not stop.is_set():
        now = now_kst()
        due = last_scan is None or (now - last_scan).total_seconds() >= scan_interval_seconds
        if is_scan_window(now) and due:
            last_scan = now
            try:
                await scan_all(now=now)
            except _LOOP_ERRORS as exc:
                logger.warning("algo suggestions loop error: %s", type(exc).__name__)
        try:
            await asyncio.wait_for(stop.wait(), timeout=wake_seconds)
        except TimeoutError:
            pass
