"""Portfolio alert evaluation with edge-triggered de-duplication.

A rule fires once when its condition flips from unmet → met (and the rule is
``armed``). After firing it disarms; it re-arms when the condition is no longer
met. This stops every evaluation tick from re-sending the same alert while a
threshold stays crossed, yet lets it fire again on the next genuine crossing.

Rule shapes:
* per-stock      — ``price_above`` / ``price_below`` (one rule per holding).
* portfolio-wide — ``nav_above`` / ``nav_below`` and ``daily_change_above`` /
  ``daily_change_below`` (whole-portfolio NAV / NAV daily change).
* blanket        — ``target_reached`` (every holding's own 목표가) and
  ``daily_change_abs`` (every holding moving ±n% intraday). One rule covers all
  holdings; per-holding edge state lives in ``state_json`` so each holding fires
  once independently.

Data sources are reused so alerts agree with what the UI shows:
* per-stock price / daily change → ``runtime_quotes.fetch_quote``
* effective 목표가 → 수식이면 라이브 평가, else ``target_price`` column, else
  우선주 본주가, else 지주사 지분가치/주, else 매입가×1.3. 동적(수식·보유지분)
  목표가를 라이브로 못 구하면 폴백 없이 건너뛴다 — ``_effective_target`` 참고
* portfolio NAV → ``services.portfolio.intraday_snapshot._fetch_total_value``
* prev-close NAV → latest ``portfolio_snapshots`` row (the Today baseline)

Quote fetching is shared per evaluation pass (``evaluate_all``): every user's
rules are planned first, the union of codes is fetched once — domestic codes
with one bulk call, the rest (and bulk misses) with a bounded gather — and the
resulting map feeds both rule evaluation and the NAV valuation. On KRX
non-trading days domestic misses use the cached last price instead of a forced
REST refresh.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime

import httpx

from core.errors import AppError, DBError
from repositories import calendar_rules as calendar_rules_repo
from repositories import corp_codes
from repositories import db as db_repo
from repositories import notifications as notifications_repo
from repositories import portfolio as portfolio_repo
from repositories import snapshots as snapshots_repo
from services.krx_limits import krx_lower_limit, krx_upper_limit
from services.notifications import alert_analysis, alert_delivery, calendar_rules, channels
from services.portfolio import foreign, runtime_quotes
from services.portfolio.identifiers import common_stock_code, is_preferred_stock, is_special_asset
from services.portfolio.target_resolver import (
    holding_value_meta,
    holding_value_meta_map,
    holding_value_per_share,
    resolve_formula_target,
)
from services.portfolio.time_windows import portfolio_today_baseline_date, settlement_marker_seconds

logger = logging.getLogger(__name__)
_DB_ERRORS = (DBError, sqlite3.Error, OSError)
_QUOTE_ERRORS = (TimeoutError, httpx.HTTPError, AppError, sqlite3.Error, OSError, ValueError, TypeError, KeyError)
_FEED_ERRORS = (httpx.HTTPError, AppError, sqlite3.Error, OSError, ValueError, TypeError, KeyError)
_CALENDAR_FETCH_ERRORS = (httpx.HTTPError, AppError, TimeoutError, sqlite3.Error, OSError, ValueError, TypeError, KeyError)
_evaluate_all_lock = asyncio.Lock()
_evaluate_calendar_lock = asyncio.Lock()
# 패스 공유 시세의 개별 조회 동시성(벌크가 못 채운 국내·해외·특수자산).
QUOTE_FETCH_CONCURRENCY = 4
# 외부 시세 조회 기한. notify-alerts 타이머(curl --max-time 120) 안에 패스가 끝나도록
# 종목별·패스 전체 상한을 둔다. 기한을 넘긴 종목은 조회 실패({})와 같다 — 규칙은
# 건너뛰고 NAV 는 기존 결측 처리를 따른다.
ALERT_QUOTE_TIMEOUT_SECONDS = 20.0
REGULAR_DAILY_QUOTE_TIMEOUT_SECONDS = 10.0
ALERT_QUOTE_PASS_BUDGET_SECONDS = 60.0

PRICE_TYPES = frozenset({"price_above", "price_below"})            # scope=stock
NAV_TYPES = frozenset({"nav_above", "nav_below"})                  # scope=portfolio
PORTFOLIO_DAILY_TYPES = frozenset({"daily_change_above", "daily_change_below"})  # scope=portfolio
TARGET_TYPES = frozenset({"target_reached"})                      # blanket (all holdings)
DAILY_ABS_TYPES = frozenset({"daily_change_abs"})                 # blanket (all holdings, ±n%)
LIMIT_TYPES = frozenset({"limit_reached"})                        # blanket (all holdings, 상/하한가)
# blanket 중 시세가 필요한 것(전 종목 quote)과 외부 feed(공시/리포트)를 구분.
BLANKET_QUOTE_TYPES = TARGET_TYPES | DAILY_ABS_TYPES | LIMIT_TYPES
BLANKET_FEED_TYPES = frozenset({"disclosure_new_all", "report_new_all"})  # 보유 전 종목 신규 공시/리포트
BLANKET_TYPES = BLANKET_QUOTE_TYPES | BLANKET_FEED_TYPES
# 개별 종목(분석 화면) 알림 — 보유 여부 무관, scope='stock'.
STOCK_DAILY_ABS_TYPES = frozenset({"stock_daily_abs"})            # 개별 종목 일간 등락률 ±n%
STOCK_FEED_TYPES = frozenset({"disclosure_new", "report_new"})    # 신규 공시 / 신규 리포트
# 리밸런싱 드리프트 — scope=portfolio, 임계값은 목표별 tolerance(rebalance_targets)
# 가 대신하므로 rule.threshold 는 쓰지 않는다(0). 목표별 엣지 상태는 state_json.
REBALANCE_TYPES = frozenset({"rebalance_drift"})
# 알림 직후 AI 원인 분석(alert_analysis)을 붙일 수 있는 유형 — 가격이 움직인 알림만.
AI_ANALYSIS_TYPES = (
    PRICE_TYPES | NAV_TYPES | PORTFOLIO_DAILY_TYPES | BLANKET_QUOTE_TYPES | STOCK_DAILY_ABS_TYPES
)
ALL_ALERT_TYPES = (
    PRICE_TYPES | NAV_TYPES | PORTFOLIO_DAILY_TYPES | BLANKET_TYPES
    | STOCK_DAILY_ABS_TYPES | STOCK_FEED_TYPES | REBALANCE_TYPES
)


def _condition_met(alert_type: str, metric: float, threshold: float) -> bool:
    if alert_type.endswith("_above"):
        return metric >= threshold
    if alert_type.endswith("_below"):
        return metric <= threshold
    return False


def _fmt_num(value: float | None) -> str:
    """가격/금액 표시: 정수 단위는 소숫점 없이 반올림하고 통화 suffix는 붙이지 않는다."""
    if value is None:
        return "-"
    try:
        number = float(value)
    except (TypeError, ValueError):
        return str(value)
    return f"{round(number):,}"


def _fmt_pct(value: float | None) -> str:
    if value is None:
        return "-"
    return f"{value:+.2f}%"


def _fmt_thresh(value: float | None) -> str:
    """임계 % 표시: 불필요한 소숫점 0 제거 (5 → '5', 2.5 → '2.5')."""
    if value is None:
        return "-"
    try:
        return f"{float(value):g}"
    except (TypeError, ValueError):
        return str(value)


def _daily_abs_dedupe_key(alert_type: str, code: str, threshold: float | None) -> str:
    return f"alert:{alert_type}:{code}:{_fmt_thresh(threshold)}"


def _analysis_dedupe_key(alert_type: str, code: str, threshold: float | None) -> str:
    """AI 분석 중복 방지 키 — 전체·개별 일간 등락률 규칙이 겹쳐도 분석은 한 번만 간다."""
    kind = "daily" if alert_type in (DAILY_ABS_TYPES | STOCK_DAILY_ABS_TYPES) else alert_type
    return f"alert-ai:{kind}:{code}:{_fmt_thresh(threshold)}"


def _to_float(value) -> float | None:
    if value in (None, ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _quote_change_pct(quote: dict) -> float | None:
    return _to_float((quote or {}).get("change_pct"))


def _is_foreign_stock(code: str) -> bool:
    """해외 종목인가 — 국내 코드와 현금·금·RP·코인·선물 같은 가상 코드는 아니다."""
    return not runtime_quotes.is_korean_stock(code) and not is_special_asset(code)


async def _regular_daily_quote(code: str) -> dict:
    """Regular-session daily quote for foreign stock daily-change alerts.

    해외 종목만 Yahoo 심볼(GOOGL.O → GOOGL)로 조회하고, 전체를
    ``REGULAR_DAILY_QUOTE_TIMEOUT_SECONDS`` 안에 끝낸다. 가상 코드(CASH_* 등)는
    외부 조회 없이 ``{}``."""
    if not _is_foreign_stock(code):
        return {}
    try:
        async with asyncio.timeout(REGULAR_DAILY_QUOTE_TIMEOUT_SECONDS):
            await foreign.ensure_ticker_map()
            ticker = foreign.yfinance_direct_ticker(foreign._ticker_map.get(code) or code)
            quote = await foreign.yfinance_fetch_quote_fast(ticker, require_regular_session=True)
            if not quote:
                resolved = await foreign.resolve_foreign_reuters(code)
                if resolved and foreign.yfinance_direct_ticker(resolved) != ticker:
                    quote = await foreign.yfinance_fetch_quote_fast(resolved, require_regular_session=True)
                    await foreign.remember_quote_ticker(code, resolved, quote_ok=bool(quote))
            return quote or {}
    except _QUOTE_ERRORS as exc:
        logger.info("regular daily quote failed for %s: %s", code, str(exc) or type(exc).__name__)
        return {}


async def _safe_quote(code: str, *, regular_daily_change: bool = False, market_open: bool = True) -> dict:
    """Fetch a quote dict ({price, change_pct, ...}) or {} on any failure.

    ``market_open=False`` (KRX 휴장일) 이면 국내 종목을 REST 강제 조회하지 않고
    캐시된 마지막 시세를 우선하는 일반 조회를 쓴다.
    """
    try:
        async with asyncio.timeout(ALERT_QUOTE_TIMEOUT_SECONDS):
            if runtime_quotes.is_korean_stock(code):
                if market_open:
                    quote = await runtime_quotes.fetch_quote(code, force_refresh=True, use_ws_cache=False)
                else:
                    quote = await runtime_quotes.fetch_quote(code)
            else:
                quote = await runtime_quotes.fetch_quote(
                    code,
                    force_refresh=regular_daily_change,
                    use_ws_cache=not regular_daily_change,
                )
    except _QUOTE_ERRORS as exc:
        logger.warning("alert quote fetch failed for %s: %s", code, str(exc) or type(exc).__name__)
        return {}
    if not quote or quote.get("_stale") is True:
        quote = {}
    if regular_daily_change and _is_foreign_stock(code):
        daily_quote = await _regular_daily_quote(code)
        daily_change_pct = _quote_change_pct(daily_quote)
        if daily_change_pct is not None:
            daily_only = not quote
            quote = dict(quote or daily_quote)
            quote["change_pct"] = daily_change_pct
            if daily_only:
                # 가격까지 정규장 일간 시세에서 왔다 — NAV 합산에는 쓰지 않는다.
                quote["_daily_only"] = True
        elif quote:
            # 장후 등락률이나 기준일이 검증되지 않은 시세는 일간 알림에 쓰지 않는다.
            quote = {**quote, "change_pct": None}
    if not quote or quote.get("_stale") is True:
        return {}
    return quote


def _quote_price(quote: dict) -> float | None:
    return _to_float((quote or {}).get("price"))


# 동적 목표가를 못 구해 건너뛴 종목 — 평가 패스마다 반복되므로 종목별 하루 1회만
# 경고한다. 조용히 알림이 빠지는 상황을 로그로는 볼 수 있게.
_unresolved_target_logged: dict[str, str] = {}


def _warn_unresolved_target(code: str, source: str) -> None:
    today = _today_str()
    if _unresolved_target_logged.get(code) == today:
        return
    _unresolved_target_logged[code] = today
    logger.warning(
        "target alert skipped for %s: %s 를 라이브로 평가하지 못했습니다 (폴백 없음)",
        code,
        source,
    )


async def _effective_target(
    item: dict, common_price: float | None, holding_meta: dict | None = None
) -> float | None:
    """Resolve the 목표가 the UI shows — 화면과 같은 우선순위로, 라이브로.

    순서: 수식이면 라이브 평가 → 저장된 숫자 목표가 → 우선주 본주가 →
    지주/보유지분 종목이면 지분가치/주 → 매입가×1.3. 비활성(×)이면 None.

    **동적 목표가는 폴백하지 않는다.** 수식(보유지분·BPS 등)이나 보유지분
    자동 목표가를 라이브로 못 구하면 그 종목은 이번 패스를 건너뛴다(None).
    저장된 target_price 는 수식의 '저장 시점' 값이고 매입가×1.3 자동값은 실제
    목표가보다 훨씬 낮을 수 있어(삼성생명: 자동 ~13만 vs 실제 ~78만), 폴백하면
    이미 지나온 가격에 '목표가 달성' 오알림이 나간다. 화면
    (portfolio-actions.js ``_computeTargetPrice``)도 수식이면 자동값으로
    떨어지지 않는다.
    """
    if item.get("target_price_disabled"):
        return None
    code = item.get("stock_code") or ""
    formula = (item.get("target_price_formula") or "").strip()
    if formula:
        resolved = await resolve_formula_target(code, formula, item.get("avg_price"))
        if resolved is None:
            _warn_unresolved_target(code, f"수식 '{formula}'")
        return resolved
    saved = _to_float(item.get("target_price"))
    if saved is not None and saved > 0:
        return saved
    if is_preferred_stock(code):
        return common_price if common_price and common_price > 0 else None
    meta = holding_meta if holding_meta is not None else holding_value_meta(code)
    if meta:
        resolved = await holding_value_per_share(code, meta=meta)
        if resolved is None:
            _warn_unresolved_target(code, "보유지분 자동 목표가")
        return resolved
    avg = _to_float(item.get("avg_price"))
    return avg * 1.3 if avg and avg > 0 else None


async def _portfolio_nav(
    google_sub: str,
    *,
    quote_map: dict[str, dict] | None = None,
    market_open: bool = True,
) -> float | None:
    """Canonical intraday NAV — reuse the snapshot summation so the alert NAV
    matches the stored snapshots exactly. Returns None if it can't be valued.

    ``quote_map`` 은 패스 공유 시세 — 맵에 없는 종목만 개별 조회한다."""
    from services.portfolio import intraday_snapshot as snapshot_intraday
    try:
        if quote_map is None:
            total = await snapshot_intraday._fetch_total_value(google_sub)
        else:
            total = await snapshot_intraday._fetch_total_value(
                google_sub, quote_map=quote_map, force_kr=market_open
            )
    except (snapshot_intraday.IntradaySnapshotIncomplete, *_QUOTE_ERRORS) as exc:
        logger.info("alert NAV unavailable for %s: %s", google_sub[:8], exc)
        return None
    return total if total and total > 0 else None


async def _prev_close_value(google_sub: str) -> tuple[float | None, str | None]:
    """전일 결산 '총평가액'과 그 결산 날짜.

    일간 등락률은 오늘 총평가액(_portfolio_nav)과 같은 스케일인 total_value 와
    비교해야 한다. 과거에 per-unit `nav`(기준가, ~천원대)와 비교해 수억 %가 나오던
    버그를 막는다.
    """
    baseline = portfolio_today_baseline_date()
    db = await db_repo.get_db()
    cursor = await db.execute(
        "SELECT date, total_value, nav FROM portfolio_snapshots"
        " WHERE google_sub = ? AND date <= ? ORDER BY date DESC LIMIT 1",
        (google_sub, baseline),
    )
    row = await cursor.fetchone()
    if not row:
        return None, None
    value = _to_float(row["total_value"])
    if value is None:
        value = _to_float(row["nav"])
    return (value if value and value > 0 else None), row["date"]


async def _net_cashflow_since_settlement(google_sub: str, snap_date: str | None) -> float:
    """결산(20:00) 이후 입금(+)·출금(-) 순합. Today 카드와 동일한 보정으로,
    오늘 들어온/나간 현금을 수익률에서 제외한다."""
    if not snap_date:
        return 0.0
    rows = await snapshots_repo.get_cashflows_created_after(google_sub, settlement_marker_seconds(snap_date))
    net = 0.0
    for row in rows:
        amount = _to_float(row["amount"]) or 0.0
        if row["type"] == "deposit":
            net += amount
        elif row["type"] in {"withdrawal", "distribution"}:
            net -= amount
    return net


def _today_str() -> str:
    # last_triggered_at / state_json 의 발송시각도 datetime.now() 로 저장되므로
    # 같은 시계(서버 로컬=KST)로 비교해 TZ 어긋남을 피한다.
    return datetime.now().strftime("%Y-%m-%d")


def _fired_today(last_triggered_at) -> bool:
    """동일 알림이 오늘 이미 발송됐는지 — 하루 1회 상한용.

    조건이 임계값 근처에서 오르내리거나 평가기가 둘 돌아 같은 알림이 하루에
    여러 번 가던 문제를 막는다. 다음 날이 되면 last_triggered_at 이 어제라 다시
    1회 발송 가능.
    """
    return bool(last_triggered_at) and str(last_triggered_at)[:10] == _today_str()


def _note_suffix(rule: dict) -> str:
    note = (rule.get("note") or "").strip()
    return f"\n📝 {note}" if note else ""


def _emphasize(text: str) -> str:
    """중요 알림: 강조 헤더로 감싸 메신저에서 더 눈에 띄게 한다.

    텔레그램·카카오 모두 plain text 로 보내므로(마크다운 미적용) 굵게 대신
    이모지·구분선으로 강조한다. 카카오 200자 제한을 감안해 헤더는 짧게 둔다.
    """
    return f"🚨🚨 중요 알림 🚨🚨\n━━━━━━━━━━\n{text}"


def _format_portfolio_message(rule: dict, metric: float) -> str:
    alert_type = rule["alert_type"]
    threshold = rule["threshold"]
    direction = "이상" if alert_type.endswith("_above") else "이하"
    if alert_type in NAV_TYPES:
        return (
            f"🔔 포트폴리오 총평가액 알림\n"
            f"현재 {_fmt_num(metric)} (기준 {_fmt_num(threshold)} {direction})"
            f"{_note_suffix(rule)}"
        )
    return (
        f"🔔 포트폴리오 일간 등락률 알림\n"
        f"현재 {_fmt_pct(metric)} (기준 {_fmt_pct(threshold)} {direction})"
        f"{_note_suffix(rule)}"
    )


def _format_price_message(rule: dict, name: str, metric: float) -> str:
    direction = "이상" if rule["alert_type"].endswith("_above") else "이하"
    return (
        f"🔔 [{name}] 지정가 알림\n"
        f"현재가 {_fmt_num(metric)} (지정가 {_fmt_num(rule['threshold'])} {direction})"
        f"{_note_suffix(rule)}"
    )


def _format_stock_daily_message(rule: dict, name: str, metric: float) -> str:
    return (
        f"🔔 [{name}] 일간 등락률 알림\n"
        f"현재 {_fmt_pct(metric)} (기준 ±{_fmt_thresh(rule['threshold'])}%)"
        f"{_note_suffix(rule)}"
    )


def _format_disclosure_message(rule: dict, name: str, item: dict, reprice_line: str = "") -> str:
    rcept = str(item.get("rcept_no") or "").strip()
    url = f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcept}" if rcept else ""
    lines = [f"📑 [{name}] 새 공시", str(item.get("report_nm") or "").strip(), reprice_line]
    if url:
        lines.append(url)
    return "\n".join(p for p in lines if p) + _note_suffix(rule)


def _format_report_message(rule: dict, name: str, item: dict) -> str:
    firm = str(item.get("firm") or "").strip()
    title = str(item.get("title") or "").strip()
    head = " · ".join(p for p in (firm, title) if p)
    lines = [f"📈 [{name}] 새 리포트"]
    if head:
        lines.append(head)
    extras = []
    rec = str(item.get("recommendation") or "").strip()
    tp = str(item.get("target_price") or "").strip()
    if rec:
        extras.append(rec)
    if tp:
        extras.append(f"목표가 {tp}")
    if extras:
        lines.append(" / ".join(extras))
    url = str(item.get("pdf_url") or "").strip() or str(item.get("source_url") or "").strip()
    if url:
        lines.append(url)
    return "\n".join(lines) + _note_suffix(rule)


def _format_rebalance_message(rule: dict, breached_items: list[dict]) -> str:
    """리밸런싱 알림 본문 — 이탈 항목을 '이름 현재% (목표 n%, ±x.x%p)' 줄로 나열."""
    lines = ["⚖️ 리밸런싱 알림 — 목표 비중 이탈"]
    for item in breached_items:
        label = str(item.get("label") or item.get("key") or "")
        if item.get("scope") == "group":
            label += " 그룹"
        current = item.get("current_weight_pct") or 0.0
        drift = item.get("drift_pct") or 0.0
        lines.append(
            f"{label} {current:.1f}% (목표 {_fmt_thresh(item.get('target_weight_pct'))}%, {drift:+.1f}%p)"
        )
    return "\n".join(lines) + _note_suffix(rule)


async def _eval_rebalance(google_sub: str, rule: dict) -> int:
    """리밸런싱 드리프트 규칙 평가 — 목표별 엣지 트리거.

    services.portfolio.rebalance 의 보고서(최근 일별 스냅샷 기준 — 시세 조회
    없음)를 읽어 |드리프트| > tolerance 인 목표를 찾는다. 목표별 상태는
    blanket 규칙과 같은 형식으로 state_json 에 저장한다:
    ``{"<scope>:<key>": {"armed": bool, "fired": "YYYY-MM-DD"|None}}``.
    발화하면 disarm, 허용 오차 안으로 복귀하면 re-arm, 같은 날은 1회만
    (fired 날짜 상한) — 기존 규칙들의 엣지 시멘틱과 동일. 새로 발화하는
    목표들은 한 메시지로 묶어 보낸다.
    """
    from services.portfolio import rebalance as rebalance_service

    try:
        report = await rebalance_service.compute_rebalance(google_sub)
    except (*_DB_ERRORS, ValueError, TypeError, KeyError) as exc:
        logger.warning("rebalance report failed for %s: %s", google_sub[:8], exc)
        return 0

    try:
        state = json.loads(rule.get("state_json") or "{}")
    except (TypeError, ValueError):
        state = {}
    if not isinstance(state, dict):
        state = {}

    today_str = _today_str()
    to_send: list[dict] = []
    changed = False
    for item in report.get("items", []):
        state_key = f"{item.get('scope')}:{item.get('key')}"
        entry = state.get(state_key)
        if isinstance(entry, dict):
            armed = bool(entry.get("armed", True))
            fired = entry.get("fired")
        else:
            armed = True
            fired = None
        if item.get("breached") and armed and fired != today_str:
            to_send.append(item)
            state[state_key] = {"armed": False, "fired": today_str}
            changed = True
        elif not item.get("breached") and not armed:
            state[state_key] = {"armed": True, "fired": fired}
            changed = True

    sent = 0
    if to_send:
        message = _format_rebalance_message(rule, to_send)
        if rule.get("important"):
            message = _emphasize(message)
        sent = await alert_delivery.dispatch(google_sub, rule["id"], message)
    if changed:
        await notifications_repo.set_portfolio_alert_state_json(rule["id"], json.dumps(state))
    return sent


async def _eval_blanket(google_sub: str, rule: dict, items_by_code: dict, quote_map: dict) -> int:
    """Evaluate a blanket rule across every holding with per-holding edge state."""
    try:
        state = json.loads(rule.get("state_json") or "{}")
    except (TypeError, ValueError):
        state = {}
    if not isinstance(state, dict):
        state = {}

    alert_type = rule["alert_type"]
    threshold = rule["threshold"]
    today_str = _today_str()
    sent = 0
    changed = False
    # 연계 프로젝트 파일을 종목마다 다시 읽지 않도록 패스당 1회만 받는다.
    holding_meta_map = holding_value_meta_map() if alert_type in TARGET_TYPES else {}

    for code, item in items_by_code.items():
        quote = quote_map.get(code, {})
        name = item.get("stock_name") or code
        condition = False
        text = None

        if alert_type in TARGET_TYPES:
            price = _quote_price(quote)
            if price is None:
                continue
            common_price = _quote_price(quote_map.get(common_stock_code(code), {}))
            target = await _effective_target(item, common_price, holding_meta_map.get(code) or {})
            if target is None:
                continue
            condition = price >= target
            if condition:
                text = f"🎯 [{name}] 목표가 달성\n현재가 {_fmt_num(price)} (목표가 {_fmt_num(target)})"
        elif alert_type in LIMIT_TYPES:
            # 상/하한가는 국내 주식만. 전일 기준가(previous_close)에 호가단위를
            # 적용한 정확한 상한가/하한가와 현재가를 비교한다(근사 ±30% 아님).
            if not runtime_quotes.is_korean_stock(code):
                continue
            price = _quote_price(quote)
            base = _to_float(quote.get("previous_close"))
            if price is None or base is None:
                continue
            upper = krx_upper_limit(base)
            lower = krx_lower_limit(base)
            if upper is not None and price >= upper:
                condition = True
                text = f"🔼 [{name}] 상한가 도달\n현재가 {_fmt_num(price)} (상한가 {_fmt_num(upper)})"
            elif lower is not None and price <= lower:
                condition = True
                text = f"🔽 [{name}] 하한가 도달\n현재가 {_fmt_num(price)} (하한가 {_fmt_num(lower)})"
        else:  # daily_change_abs
            chg = _quote_change_pct(quote)
            if chg is None:
                continue
            condition = abs(chg) >= threshold
            if condition:
                text = f"🔔 [{name}] 일간 등락률 알림\n현재 {_fmt_pct(chg)} (기준 ±{_fmt_thresh(threshold)}%)"

        # per-holding 상태: {"armed": bool, "fired": "YYYY-MM-DD"|None}.
        # 레거시 형식(bool)도 수용. fired 가 오늘이면 재발송하지 않음(하루 1회).
        entry = state.get(code)
        if isinstance(entry, dict):
            armed = bool(entry.get("armed", True))
            fired = entry.get("fired")
        else:
            armed = entry if isinstance(entry, bool) else True
            fired = None

        if condition and armed and fired != today_str:
            message = (text or "") + _note_suffix(rule)
            if rule.get("important"):
                message = _emphasize(message)
            dedupe_key = (
                _daily_abs_dedupe_key(alert_type, code, threshold)
                if alert_type in DAILY_ABS_TYPES
                else None
            )
            sent += await alert_delivery.dispatch(
                google_sub, rule["id"], message, dedupe_key=dedupe_key, stock_code=code
            )
            alert_analysis.schedule_stock(
                google_sub, rule, code=code, name=name, quote=quote, trigger=text or "",
                dedupe_key=_analysis_dedupe_key(alert_type, code, threshold),
            )
            state[code] = {"armed": False, "fired": today_str}
            changed = True
        elif not condition and not armed:
            state[code] = {"armed": True, "fired": fired}
            changed = True

    if changed:
        await notifications_repo.set_portfolio_alert_state_json(rule["id"], json.dumps(state))
    return sent


# --- 신규 공시 / 리포트 (개별 종목 feed 알림) -------------------------------
#
# baseline(마지막으로 관측한 최신 식별자)을 state_json 에 저장한다. 구독 직후
# baseline 이 없으면 현재 최신을 저장만 하고 미발송(과거 항목 폭탄 방지). 이후
# 최신이 baseline 과 달라지면 1회 발송하고 baseline 을 갱신한다. armed/하루1회
# 상한은 쓰지 않는다(갱신 자체가 dedup).
#
# 외부 API 비용은 두 단계로 줄인다: (1) 같은 평가 패스에서 같은 종목을 여러
# 사용자가 구독해도 ``feed_cache`` 로 1회만 조회, (2) 패스 간에는 모듈 전역
# TTL 캐시로 과도한 재조회를 막는다.
_FEED_TTL_SECONDS = 600.0
_disc_cache: dict[str, tuple[float, dict | None]] = {}
_rep_cache: dict[str, tuple[float, dict | None]] = {}


def _is_excluded_disclosure(report_nm: str) -> bool:
    """발행 관련 저신호 공시(증권발행실적보고서·증권신고서·투자설명서 등) 제외."""
    from services.market.daily import (
        _SECURITIES_LOW_SIGNAL_DISCLOSURE_KEYWORDS,
        _compact_disclosure_text,
        _matches_disclosure_keyword,
    )
    compact = _compact_disclosure_text(report_nm)
    return _matches_disclosure_keyword(compact, _SECURITIES_LOW_SIGNAL_DISCLOSURE_KEYWORDS)


async def _fetch_latest_disclosure(code: str) -> dict | None:
    from services.dart import client as dart_client
    try:
        corp_code = await corp_codes.get_corp_code(code)
        if not corp_code:
            return None
        items = await dart_client.fetch_recent_disclosures(corp_code)
    except _FEED_ERRORS as exc:
        logger.info("disclosure fetch failed for %s: %s", code, exc)
        return None
    recent = [
        item for item in items or []
        if not _is_excluded_disclosure(str(item.get("report_nm") or ""))
    ][:_RECENT_DISCLOSURES_KEPT]
    if not recent:
        return None
    # 최신순이므로 첫 비저신호 공시가 최신. 두 조회 사이에 여러 건이 나와도 놓치지
    # 않도록 최근 목록을 함께 실어 보낸다(_disclosures_since 가 기준선 이후를 고른다).
    return {**recent[0], "_recent": recent}


# 한 번 조회에서 기준선 이후 공시로 인정할 최대 건수 — 기준선이 오래돼(서버 중단 등)
# 한꺼번에 많이 보이면 최신 몇 건만 보내고 나머지는 로그로 남긴다.
_RECENT_DISCLOSURES_KEPT = 20
_MAX_NEW_DISCLOSURES_PER_PASS = 5


def _disclosures_since(latest: dict, baseline: str, code: str = "") -> list[dict]:
    """기준선(접수번호) 이후 새 공시를 오래된 것부터 돌려준다.

    DART 접수번호(rcept_no)는 14자리 날짜순 번호라 같은 길이의 숫자 문자열 비교가
    시간순이다. 형식이 다르면 예전처럼 최신 1건만 비교한다.
    """
    recent = latest.get("_recent") or [latest]
    ident = str(latest.get("rcept_no") or "")
    idents = [str(item.get("rcept_no") or "") for item in recent]
    comparable = baseline.isdigit() and all(i.isdigit() and len(i) == len(baseline) for i in idents)
    if comparable:
        newer = [item for item, i in zip(recent, idents) if i > baseline]
    else:
        newer = [latest] if ident and ident != baseline else []
    if len(newer) > _MAX_NEW_DISCLOSURES_PER_PASS:
        logger.info(
            "disclosure backlog for %s: %d new since %s, sending latest %d",
            code, len(newer), baseline, _MAX_NEW_DISCLOSURES_PER_PASS,
        )
        newer = newer[:_MAX_NEW_DISCLOSURES_PER_PASS]
    return list(reversed(newer))


async def _fetch_latest_report_sig(code: str) -> dict | None:
    from services.market.sources import naver_research as report_client
    try:
        report = await report_client.fetch_latest_report(code)
    except _FEED_ERRORS as exc:
        logger.info("report fetch failed for %s: %s", code, exc)
        return None
    if not report:
        return None
    sig = "|".join(str(report.get(k) or "") for k in ("date", "title", "firm", "pdf_url"))
    return {
        "sig": sig,
        "firm": report.get("firm"),
        "title": report.get("title"),
        "target_price": report.get("target_price"),
        "recommendation": report.get("recommendation"),
    }


async def _cached_feed(kind: str, code: str, feed_cache: dict | None):
    """공시('disc')/리포트('rep') 최신값을 per-pass + 모듈 TTL 캐시로 조회."""
    import time as _time

    pass_key = (kind, code)
    if feed_cache is not None and pass_key in feed_cache:
        return feed_cache[pass_key]
    store = _disc_cache if kind == "disc" else _rep_cache
    now = _time.time()
    hit = store.get(code)
    if hit and now - hit[0] < _FEED_TTL_SECONDS:
        result = hit[1]
    else:
        result = await (_fetch_latest_disclosure(code) if kind == "disc" else _fetch_latest_report_sig(code))
        store[code] = (now, result)
    if feed_cache is not None:
        feed_cache[pass_key] = result
    return result


async def _safe_disclosure_reprice_line(
    code: str, item: dict, holding: dict | None, google_sub: str, recent: list[dict] | None
) -> str:
    from services.portfolio import disclosure_reprice

    try:
        return await disclosure_reprice.format_notification_reprice_line(
            code, item, holding, google_sub=google_sub, recent_disclosures=recent
        )
    except Exception as exc:  # noqa: BLE001 — 부가 정보 경계, 본 공시 알림을 막지 않음
        logger.warning("disclosure reprice line failed (%s): %s", code, exc)
        return ""


async def _eval_stock_feed(
    google_sub: str,
    rule: dict,
    name: str,
    feed_cache: dict | None,
    holding: dict | None = None,
) -> int:
    code = rule.get("stock_code") or ""
    if not code:
        return 0
    alert_type = rule["alert_type"]
    try:
        state = json.loads(rule.get("state_json") or "{}")
    except (TypeError, ValueError):
        state = {}
    if not isinstance(state, dict):
        state = {}
    baseline = state.get("baseline")

    if alert_type == "disclosure_new":
        latest = await _cached_feed("disc", code, feed_cache)
        if not latest:
            return 0
        ident = str(latest.get("rcept_no") or "")
        text = _format_disclosure_message(rule, name, latest)
    else:  # report_new
        latest = await _cached_feed("rep", code, feed_cache)
        if not latest:
            return 0
        ident = str(latest.get("sig") or "")
        text = _format_report_message(rule, name, latest)

    if not ident:
        return 0
    if baseline is None or ident == baseline:
        # 첫 관측(또는 변화 없음): 기준선만 저장/유지, 발송 안 함.
        if baseline != ident:
            await notifications_repo.set_portfolio_alert_state_json(rule["id"], json.dumps({"baseline": ident}))
        return 0
    if alert_type == "disclosure_new":
        recent = latest.get("_recent")
        texts = [
            _format_disclosure_message(
                rule,
                name,
                item,
                await _safe_disclosure_reprice_line(code, item, holding, google_sub, recent),
            )
            for item in _disclosures_since(latest, str(baseline), code)
        ]
    else:
        texts = [text]
    sent = 0
    for one in texts:
        sent += await alert_delivery.dispatch(
            google_sub, rule["id"], _emphasize(one) if rule.get("important") else one, stock_code=code
        )
    await notifications_repo.set_portfolio_alert_state_json(rule["id"], json.dumps({"baseline": ident}))
    return sent


async def _eval_blanket_feed(
    google_sub: str, rule: dict, items_by_code: dict, override_codes: set, feed_cache: dict | None
) -> int:
    """보유 전 종목 신규 공시/리포트(blanket). per-holding baseline 을 state_json
    ``{"<code>": "<ident>"}`` 에 저장한다.

    개별(분석 화면) 규칙이 있는 종목(override_codes)은 스킵 — 그 종목은 개별 설정이
    우선한다. 첫 관측은 baseline 만 저장(미발송), 이후 식별자가 바뀌면 1회 발송.
    """
    try:
        state = json.loads(rule.get("state_json") or "{}")
    except (TypeError, ValueError):
        state = {}
    if not isinstance(state, dict):
        state = {}

    kind = "disc" if rule["alert_type"] == "disclosure_new_all" else "rep"
    sent = 0
    changed = False
    for code, item in items_by_code.items():
        if code in override_codes:
            continue  # 개별 설정(켜짐/꺼짐)이 전체에 우선 → blanket 평가 제외
        latest = await _cached_feed(kind, code, feed_cache)
        if not latest:
            continue
        raw = latest.get("rcept_no") if kind == "disc" else latest.get("sig")
        ident = str(raw or "")
        if not ident:
            continue
        baseline = state.get(code)
        if baseline is None:
            state[code] = ident  # 첫 관측: 기준선만, 미발송
            changed = True
            continue
        if ident == baseline:
            continue
        name = item.get("stock_name") or code
        if kind == "disc":
            recent = latest.get("_recent")
            texts = [
                _format_disclosure_message(
                    rule,
                    name,
                    d,
                    await _safe_disclosure_reprice_line(code, d, item, google_sub, recent),
                )
                for d in _disclosures_since(latest, str(baseline), code)
            ]
        else:
            texts = [_format_report_message(rule, name, latest)]
        for text in texts:
            if rule.get("important"):
                text = _emphasize(text)
            sent += await alert_delivery.dispatch(google_sub, rule["id"], text, stock_code=code)
        state[code] = ident
        changed = True

    if changed:
        await notifications_repo.set_portfolio_alert_state_json(rule["id"], json.dumps(state))
    return sent


@dataclass
class _UserPlan:
    """한 사용자의 평가 준비물 — 규칙·보유·필요한 시세 코드."""

    google_sub: str
    rules: list[dict]
    items_by_code: dict[str, dict]
    pending_sent: int
    needed: set[str] = field(default_factory=set)
    daily_metric_codes: set[str] = field(default_factory=set)
    override_disc: set[str] = field(default_factory=set)
    override_rep: set[str] = field(default_factory=set)
    needs_nav: bool = False
    needs_pf_daily: bool = False

    @property
    def nav_codes(self) -> set[str]:
        return set(self.items_by_code) if (self.needs_nav or self.needs_pf_daily) else set()


@dataclass
class _PassQuotes:
    """한 평가 패스가 사용자 전체에 공유하는 시세.

    ``quotes`` 는 ``_safe_quote`` 결과(stale·실패는 ``{}``)와 같은 형식이다.
    ``daily_codes`` 는 정규장 일간 등락률로 보강해 받은 코드들.
    """

    quotes: dict[str, dict] = field(default_factory=dict)
    daily_codes: set[str] = field(default_factory=set)
    market_open: bool = True

    def for_user(self, plan: _UserPlan) -> dict[str, dict]:
        user_map: dict[str, dict] = {}
        for code in plan.needed:
            quote = self.quotes.get(code, {})
            if quote.get("_daily_only") and code not in plan.daily_metric_codes:
                # 종전에는 일간 보강 없이 조회해 결측이었을 값이다.
                quote = {}
            user_map[code] = quote
        return user_map

    def nav_map(self) -> dict[str, dict]:
        # 일간 시세로만 가격을 얻은 종목은 NAV 합산에서 빼 개별 조회로 돌린다.
        return {code: quote for code, quote in self.quotes.items() if not quote.get("_daily_only")}


async def _plan_user(google_sub: str) -> _UserPlan | int:
    """규칙·보유를 읽고 필요한 시세를 계산한다. 평가할 게 없으면 발송 수(int)."""
    rules = await notifications_repo.list_portfolio_alerts(google_sub, enabled_only=True)
    if not rules:
        return 0
    if not await channels.has_active_channel(google_sub):
        return 0

    pending_sent = await alert_delivery.flush_pending(google_sub)

    items_by_code: dict[str, dict] = {}
    try:
        from services.portfolio.fx import annotate_avg_price_krw
        for item in await annotate_avg_price_krw(await portfolio_repo.get_portfolio(google_sub)):
            item = {**item, "avg_price": item.get("avg_price_krw", item.get("avg_price"))}
            items_by_code[item["stock_code"]] = item
    except (*_DB_ERRORS, AppError, httpx.HTTPError, ValueError, TypeError, KeyError) as exc:
        logger.warning("portfolio alert load failed user=%s: %s", str(google_sub)[:8], exc)
        if any(r["alert_type"] in BLANKET_TYPES for r in rules):
            logger.warning("skipping blanket portfolio alerts after portfolio load failure user=%s", str(google_sub)[:8])
            rules = [r for r in rules if r["alert_type"] not in BLANKET_TYPES]
            if not rules:
                return pending_sent

    plan = _UserPlan(google_sub=google_sub, rules=rules, items_by_code=items_by_code, pending_sent=pending_sent)

    # --- which quotes do we need? ---
    # price + 개별 종목 일간등락률 규칙의 종목 시세가 필요하다.
    metric_codes = {
        r["stock_code"] for r in rules
        if r["alert_type"] in (PRICE_TYPES | STOCK_DAILY_ABS_TYPES) and r.get("stock_code")
    }
    plan.daily_metric_codes = {
        r["stock_code"] for r in rules
        if r["alert_type"] in STOCK_DAILY_ABS_TYPES and r.get("stock_code")
    }
    has_quote_blanket = any(r["alert_type"] in BLANKET_QUOTE_TYPES for r in rules)
    has_daily_blanket = any(r["alert_type"] in DAILY_ABS_TYPES for r in rules)
    plan.needed = set(metric_codes)
    if has_quote_blanket:
        plan.needed |= set(items_by_code)
    if has_daily_blanket:
        plan.daily_metric_codes |= set(items_by_code)
    # 전체 신규 공시/리포트(blanket feed)가 있으면, 개별 규칙이 걸린 종목은 그 종목의
    # 개별 설정(켜짐/꺼짐)이 우선하므로 blanket 평가에서 제외한다(enabled 무관 조회).
    if any(r["alert_type"] in BLANKET_FEED_TYPES for r in rules):
        for r in await notifications_repo.list_portfolio_alerts(google_sub):
            code = r.get("stock_code")
            if not code:
                continue
            if r.get("alert_type") == "disclosure_new":
                plan.override_disc.add(code)
            elif r.get("alert_type") == "report_new":
                plan.override_rep.add(code)
    # 우선주 자동 목표가는 본주가를 추가로 조회해야 한다.
    if any(r["alert_type"] in TARGET_TYPES for r in rules):
        for code, item in items_by_code.items():
            if item.get("target_price") in (None, "") and not item.get("target_price_disabled") and is_preferred_stock(code):
                plan.needed.add(common_stock_code(code))

    plan.needs_nav = any(r["alert_type"] in NAV_TYPES for r in rules)
    plan.needs_pf_daily = any(r["alert_type"] in PORTFOLIO_DAILY_TYPES for r in rules)
    return plan


async def _gather_safe_quotes(
    codes: list[str], daily_codes: set[str], *, market_open: bool
) -> dict[str, dict]:
    """``_safe_quote`` 를 동시성 제한으로 병렬 실행한다(실패는 ``{}``).

    패스 전체가 ``ALERT_QUOTE_PASS_BUDGET_SECONDS`` 를 넘기면 남은 조회를 취소하고
    ``{}`` 로 둔다 — 느린 외부 조회 몇 개가 알림 타이머 기한을 넘기지 않게."""
    semaphore = asyncio.Semaphore(QUOTE_FETCH_CONCURRENCY)
    results: dict[str, dict] = {code: {} for code in codes}
    finished: set[str] = set()

    async def _one(code: str) -> None:
        async with semaphore:
            if code in daily_codes:
                results[code] = await _safe_quote(code, regular_daily_change=True, market_open=market_open)
            else:
                results[code] = await _safe_quote(code, market_open=market_open)
            finished.add(code)

    try:
        async with asyncio.timeout(ALERT_QUOTE_PASS_BUDGET_SECONDS):
            await asyncio.gather(*(_one(code) for code in codes))
    except TimeoutError:
        unfinished = [code for code in codes if code not in finished]
        logger.warning(
            "alert quote pass exceeded %.0fs; %d codes left unpriced: %s",
            ALERT_QUOTE_PASS_BUDGET_SECONDS, len(unfinished), ", ".join(unfinished[:8]),
        )
    return results


async def _prefetch_pass_quotes(plans: list[_UserPlan], *, market_open: bool) -> _PassQuotes:
    """패스의 모든 사용자 코드 합집합을 한 번만 조회한다.

    국내 코드는 벌크 1회(``runtime_quotes.fetch_bulk_kr_quotes``)로 먼저 채우고,
    벌크가 못 채운 코드와 해외·특수자산은 ``_safe_quote`` 로 병렬 조회한다.
    """
    needed: set[str] = set()
    daily: set[str] = set()
    for plan in plans:
        needed |= plan.needed | plan.nav_codes
        daily |= plan.daily_metric_codes
    pass_quotes = _PassQuotes(daily_codes=daily, market_open=market_open)
    if not needed:
        return pass_quotes
    ordered = sorted(needed)
    korean = [code for code in ordered if runtime_quotes.is_korean_stock(code)]
    if korean:
        # best-effort: 벌크 실패는 개별 조회로 흡수한다(return_exceptions).
        (bulk,) = await asyncio.gather(runtime_quotes.fetch_bulk_kr_quotes(korean), return_exceptions=True)
        if isinstance(bulk, BaseException):
            logger.warning("alert bulk quote prefetch failed; falling back per code: %s", bulk)
            bulk = {}
        for code in korean:
            quote = bulk.get(code)
            if runtime_quotes.usable_quote(quote):
                pass_quotes.quotes[code] = quote
    misses = [code for code in ordered if code not in pass_quotes.quotes]
    pass_quotes.quotes.update(await _gather_safe_quotes(misses, daily, market_open=market_open))
    return pass_quotes


async def _evaluate_plan(
    plan: _UserPlan,
    quote_map: dict[str, dict],
    *,
    feed_cache: dict | None,
    nav_quotes: dict[str, dict] | None = None,
    market_open: bool = True,
) -> int:
    google_sub = plan.google_sub
    rules = plan.rules
    items_by_code = plan.items_by_code

    async def _name(code: str | None) -> str:
        item = items_by_code.get(code or "")
        nm = item.get("stock_name") if item else None
        if nm:
            return nm
        try:  # 비보유 종목(분석 화면 알림)은 corp_codes 표에서 이름 보강
            return (await corp_codes.get_corp_name(code)) or code or ""
        except _DB_ERRORS as exc:
            logger.debug("corp name lookup failed for %s: %s", code, exc)
            return code or ""

    nav: float | None = None  # 오늘 총평가액 (총평가액 알림 + 일간등락 분자)
    pf_daily_pct: float | None = None
    if plan.needs_nav or plan.needs_pf_daily:
        if nav_quotes is None:
            nav = await _portfolio_nav(google_sub)
        else:
            nav = await _portfolio_nav(google_sub, quote_map=nav_quotes, market_open=market_open)
    if plan.needs_pf_daily and nav is not None:
        prev_total, prev_date = await _prev_close_value(google_sub)
        if prev_total:
            # 오늘 들어온/나간 현금은 수익률에서 제외 (Today 카드와 동일).
            net_cf = await _net_cashflow_since_settlement(google_sub, prev_date)
            pf_daily_pct = (nav - net_cf - prev_total) / prev_total * 100.0

    sent = plan.pending_sent
    for rule in rules:
        alert_type = rule["alert_type"]

        if alert_type in BLANKET_FEED_TYPES:
            override = plan.override_disc if alert_type == "disclosure_new_all" else plan.override_rep
            sent += await _eval_blanket_feed(google_sub, rule, items_by_code, override, feed_cache)
            continue

        if alert_type in BLANKET_TYPES:  # quote blanket (목표가/일간등락/상하한가)
            sent += await _eval_blanket(google_sub, rule, items_by_code, quote_map)
            continue

        if alert_type in STOCK_FEED_TYPES:
            code = rule.get("stock_code") or ""
            sent += await _eval_stock_feed(
                google_sub, rule, await _name(code), feed_cache, items_by_code.get(code)
            )
            continue

        if alert_type in REBALANCE_TYPES:  # 리밸런싱 드리프트 (스냅샷 기반, 시세 불필요)
            sent += await _eval_rebalance(google_sub, rule)
            continue

        # single-metric rules (price / 개별 일간등락 / nav / portfolio daily): armed 플래그
        if alert_type in PRICE_TYPES:
            metric = _quote_price(quote_map.get(rule.get("stock_code") or "", {}))
        elif alert_type in STOCK_DAILY_ABS_TYPES:
            metric = _quote_change_pct(quote_map.get(rule.get("stock_code") or "", {}))
        elif alert_type in NAV_TYPES:
            metric = nav
        else:  # portfolio daily change
            metric = pf_daily_pct

        if metric is None:
            continue
        if alert_type in STOCK_DAILY_ABS_TYPES:
            condition = abs(metric) >= rule["threshold"]
        else:
            condition = _condition_met(alert_type, metric, rule["threshold"])
        armed = bool(rule["armed"])
        if condition and armed and not _fired_today(rule.get("last_triggered_at")):
            name = await _name(rule.get("stock_code"))
            # 사용자 메모는 발송문에만 넣고 AI 분석 근거로는 넘기지 않는다.
            plain_rule = {**rule, "note": ""}
            if alert_type in PRICE_TYPES:
                text = _format_price_message(plain_rule, name, metric)
            elif alert_type in STOCK_DAILY_ABS_TYPES:
                text = _format_stock_daily_message(plain_rule, name, metric)
            else:
                text = _format_portfolio_message(plain_rule, metric)
            trigger = text
            text += _note_suffix(rule)
            if rule.get("important"):
                text = _emphasize(text)
            dedupe_key = (
                _daily_abs_dedupe_key(alert_type, rule.get("stock_code") or "", rule["threshold"])
                if alert_type in STOCK_DAILY_ABS_TYPES
                else None
            )
            stock_code = rule.get("stock_code") if alert_type in PRICE_TYPES or alert_type in STOCK_DAILY_ABS_TYPES else None
            sent += await alert_delivery.dispatch(
                google_sub, rule["id"], text, dedupe_key=dedupe_key, stock_code=stock_code
            )
            if stock_code:
                alert_analysis.schedule_stock(
                    google_sub, rule, code=stock_code, name=name, quote=quote_map.get(stock_code) or {},
                    trigger=trigger, dedupe_key=_analysis_dedupe_key(alert_type, stock_code, rule["threshold"]),
                )
            else:
                alert_analysis.schedule_portfolio(
                    google_sub, rule, items=list(items_by_code.values()),
                    quotes=quote_map if nav_quotes is None else nav_quotes, trigger=trigger,
                )
            await notifications_repo.set_portfolio_alert_state(rule["id"], armed=False, last_value=metric, triggered=True)
        elif not condition and not armed:
            await notifications_repo.set_portfolio_alert_state(rule["id"], armed=True, last_value=metric, triggered=False)
        else:
            await notifications_repo.set_portfolio_alert_state(rule["id"], armed=armed, last_value=metric, triggered=False)
    return sent


async def evaluate_user(google_sub: str, *, feed_cache: dict | None = None) -> int:
    """Evaluate all enabled rules for one user. Returns alerts sent.

    단독 호출은 이 사용자에게 필요한 시세만 종목별로 조회한다. 여러 사용자를
    한 패스로 평가할 때는 ``evaluate_all`` 이 시세를 한 번에 받아 공유한다.
    """
    plan = await _plan_user(google_sub)
    if isinstance(plan, int):
        return plan
    quote_map = await _gather_safe_quotes(sorted(plan.needed), plan.daily_metric_codes, market_open=True)
    return await _evaluate_plan(plan, quote_map, feed_cache=feed_cache)


async def _guard_user(google_sub: str, coro):
    """사용자 하나의 실패가 패스 전체를 멈추지 않게 한다(실패 시 None)."""
    try:
        return await coro
    except Exception as exc:  # noqa: BLE001 — 의도된 경계: 사용자별 독립 실패 격리
        logger.warning("alert evaluation failed for %s: %s", google_sub[:8], exc)
        return None


async def evaluate_all() -> dict:
    """One evaluation pass over every user with portfolio holdings or alert rules.

    개별 종목(분석 화면) 알림은 보유 종목이 아닐 수 있으므로, 보유 사용자에 더해
    알림 규칙이 하나라도 있는 사용자도 평가 대상에 포함한다. 같은 공시/리포트
    종목을 여러 사용자가 구독해도 외부 API 를 한 번만 치도록 feed_cache 를 공유한다.
    시세도 같은 방식으로 공유한다 — 전 사용자 규칙을 먼저 계획해 코드 합집합을
    한 번만 조회하고(국내 벌크 1회), 그 맵으로 규칙과 NAV 를 함께 평가한다.
    """
    if _evaluate_all_lock.locked():
        logger.info("alert evaluation skipped: previous pass still running")
        return {"users": 0, "evaluated": 0, "sent": 0, "skipped": "already_running"}
    async with _evaluate_all_lock:
        users = set(await snapshots_repo.get_all_users_with_portfolio())
        try:
            users |= set(await notifications_repo.get_all_users_with_alerts())
        except _DB_ERRORS as exc:
            logger.warning("alert rule user discovery failed: %s", exc)
        feed_cache: dict = {}
        total_sent = 0
        evaluated = 0
        plans: list[_UserPlan] = []
        for google_sub in users:
            outcome = await _guard_user(google_sub, _plan_user(google_sub))
            if isinstance(outcome, _UserPlan):
                plans.append(outcome)
            elif outcome is not None:
                total_sent += outcome
                evaluated += 1
        if plans:
            market_open = runtime_quotes.kr_trading_day()
            pass_quotes = await _prefetch_pass_quotes(plans, market_open=market_open)
            nav_quotes = pass_quotes.nav_map()
            for plan in plans:
                sent = await _guard_user(
                    plan.google_sub,
                    _evaluate_plan(
                        plan,
                        pass_quotes.for_user(plan),
                        feed_cache=feed_cache,
                        nav_quotes=nav_quotes,
                        market_open=market_open,
                    ),
                )
                if sent is not None:
                    total_sent += sent
                    evaluated += 1
        return {"users": len(users), "evaluated": evaluated, "sent": total_sent}


# --- Economic calendar event result alerts ---------------------------------

_CALENDAR_STALE_DAYS = 30


def _calendar_num(value) -> float | None:
    """Extract a comparable number from a calendar value ('3.2%','$24.86B','115K')."""
    cleaned = "".join(c for c in str(value or "") if c.isdigit() or c in ".-")
    if cleaned in ("", "-", ".", "-."):
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def _calendar_surprise(actual, forecast) -> str:
    a = _calendar_num(actual)
    f = _calendar_num(forecast)
    if a is None or f is None:
        return ""
    if a > f:
        return "📈 예상 상회"
    if a < f:
        return "📉 예상 하회"
    return "= 예상 부합"


def _format_calendar_message(sub: dict, ev: dict) -> str:
    flag = (ev.get("flag") or "").strip()
    cname = (ev.get("country_name") or sub.get("country_name") or "").strip()
    name = (ev.get("event") or sub.get("event") or "").strip()
    actual = (ev.get("actual") or "").strip()
    forecast = (ev.get("forecast") or sub.get("forecast") or "").strip()
    previous = (ev.get("previous") or sub.get("previous") or "").strip()

    head = " ".join(p for p in (flag, cname) if p)
    line2 = f"{head} · {name}" if head else name
    detail = f"실제 {actual or '-'}"
    extras = []
    if forecast:
        extras.append(f"예상 {forecast}")
    if previous:
        extras.append(f"이전 {previous}")
    if extras:
        detail += f" ({', '.join(extras)})"

    lines = ["📅 경제지표 결과 발표", line2, detail]
    surprise = _calendar_surprise(actual, forecast)
    if surprise:
        lines.append(surprise)
    return "\n".join(lines)


async def evaluate_calendar_all() -> dict:
    if _evaluate_calendar_lock.locked():
        return {"subs": 0, "sent": 0, "skipped": "already_running"}
    async with _evaluate_calendar_lock:
        return await _evaluate_calendar_all()


async def _evaluate_calendar_all() -> dict:
    """Fire 'result released' alerts for subscribed calendar events.

    One shared fetch covers pending subscriptions and recurring rules. Rules
    discover the next seven days of events; recent past dates catch delayed
    releases. Manual and automatic subscriptions share an event's fired flag.
    """
    from collections import defaultdict
    from datetime import timedelta

    from services.market import economic_calendar

    today_date = alert_delivery.now_kst().date()
    today = today_date.isoformat()
    stale_cutoff = (today_date - timedelta(days=_CALENDAR_STALE_DAYS)).isoformat()
    await notifications_repo.delete_stale_calendar_subscriptions(stale_cutoff)
    pending = await notifications_repo.list_pending_calendar_subscriptions()
    rules = await calendar_rules_repo.list_rules()
    if not pending and not rules:
        return {"subs": 0, "sent": 0}

    # A future event has no result yet; only dates up to today can fire.
    candidates = [s for s in pending if (s.get("event_date") or "") <= today]

    events_by_id: dict[str, dict] = {}
    dates = [s["event_date"] for s in candidates if s.get("event_date") and s["event_date"] >= stale_cutoff]
    dates.extend(max(r["starts_at"][:10], stale_cutoff) for r in rules)
    if dates:
        countries = sorted({s.get("country") for s in candidates if s.get("country")} | {r["country"] for r in rules})
        try:
            data = await economic_calendar.fetch_economic_calendar(
                start_date=min(dates),
                end_date=(today_date + timedelta(days=7)).isoformat() if rules else today,
                countries=countries or None,
                importance=["high", "mid", "low"],
            )
            events_by_id = {
                str(e["index_id"]): e for e in data.get("events", []) if e.get("index_id")
            }
            await calendar_rules.discover(rules, list(events_by_id.values()))
            pending = await notifications_repo.list_pending_calendar_subscriptions()
            candidates = [s for s in pending if s["event_date"] <= today]
        except _CALENDAR_FETCH_ERRORS as exc:
            logger.warning("calendar alert fetch failed: %s", exc)

    by_user: dict[str, list] = defaultdict(list)
    for sub in candidates:
        by_user[sub["google_sub"]].append(sub)

    sent = 0
    for google_sub, subs in by_user.items():
        try:
            if not await channels.has_active_channel(google_sub):
                continue
            for sub in subs:
                ev = events_by_id.get(sub.get("event_id"))
                if not ev or not (ev.get("actual") or "").strip():
                    continue
                if sub.get("automatic"):
                    current_rules = await calendar_rules_repo.list_rules(google_sub)
                    if not any(calendar_rules.matches(r, ev) for r in current_rules):
                        continue
                delivered = await channels.dispatch(google_sub, _format_calendar_message(sub, ev))
                if delivered:
                    await notifications_repo.mark_calendar_subscription_fired(sub["id"])
                    sent += 1
        except Exception as exc:  # noqa: BLE001 — 의도된 경계: 사용자별 캘린더 알림 독립 실패 격리
            logger.warning("calendar alert eval failed for %s: %s", google_sub[:8], exc)

    return {"subs": len(pending), "sent": sent}


async def run_alert_loop(stop_event: asyncio.Event, *, interval_seconds: float, initial_delay_seconds: float = 30.0) -> None:
    """Periodically evaluate alerts until ``stop_event`` is set."""
    if interval_seconds <= 0:
        logger.info("alert loop disabled (NOTIFY_ALERT_INTERVAL_S<=0)")
        return
    # Credentials are per-user, so we don't gate on any env token — users with
    # a registered channel are picked up by evaluate_user; others are skipped.
    logger.info("alert loop starting (interval=%.0fs)", interval_seconds)
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=initial_delay_seconds)
        return  # stopped during initial delay
    except asyncio.TimeoutError:
        pass
    while not stop_event.is_set():
        try:
            result = await evaluate_all()
            if result.get("sent"):
                logger.info("alert loop sent %d notifications", result["sent"])
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — 의도된 경계: 백그라운드 알림 루프
            logger.warning("alert loop pass failed: %s", exc)
        try:
            cal = await evaluate_calendar_all()
            if cal.get("sent"):
                logger.info("calendar alert loop sent %d notifications", cal["sent"])
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — 의도된 경계: 백그라운드 캘린더 알림 루프
            logger.warning("calendar alert pass failed: %s", exc)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except asyncio.TimeoutError:
            pass
    logger.info("alert loop stopped")
