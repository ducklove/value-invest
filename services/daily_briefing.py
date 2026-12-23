"""AI 브리핑 — 예약 배치로 미리 생성해 메신저로 푸시한다.

철학: '기다리지 않는 화면'. 사용자가 접속해 생성을 기다리는 대신, 정해진 시각의
systemd timer 배치가 결산 데이터로 브리핑을 만들어
이미 연결된 알림 채널(텔레그램/카카오)로 보낸다.

구성:
* ``build_briefing_context``  — 모닝 07:00 평가/해외 성과, 오후 확정 성과, 나이트 장후 변화,
  기여 상위/하위 종목, 신규 공시·리포트, 오늘 경제 일정, 시장 지표. 모두
  기존 저장 데이터/캐시에서 읽는다 — 새 스크래핑 없음.
* ``generate_briefing``       — 'daily_briefing' 모델 프로필로 LLM 호출
  (services.ai_client 경유, usage ledger 자동 기록). LLM 실패 시 컨텍스트를
  템플릿으로 렌더한 비-AI 요약으로 폴백 — 발송이 OpenRouter 가용성에 묶이지
  않는다.
* ``send_briefings``          — 옵트인 사용자 순회·생성·발송. 사용자별로
  격리(한 명의 실패가 다른 사용자를 막지 않음)하고 system_events 에 결과를
  남긴다.

옵트인은 user_settings K/V(``daily_briefing_enabled`` = "true")로, 기본 OFF.
의존 방향: ai_config / repositories / 형제 서비스만. routes 는 import 금지.
"""

from __future__ import annotations

import logging
import re
import sqlite3
from datetime import timedelta
from math import copysign, isfinite

import httpx

from core.errors import AppError, DBError, ExternalServiceError
from domain.numbers import parse_number as _safe_float
from repositories import dart_review as dart_review_repo
from repositories import notifications as notifications_repo
from repositories import portfolio as portfolio_repo
from repositories import snapshots as snapshots_repo
from repositories import user_settings as user_settings_repo
from repositories import wiki as wiki_repo
from services import ai_client
from services.ai import config as ai_config
from services.market import indicators as market_indicators
from services.market import movers as market_movers
from services.market.formatting import format_indicator_change as _indicator_change_text
from services.market.sources import close_price as close_price_client
from services.notifications import channels
from services.portfolio import after_close, ai_analysis, morning_valuation, snapshot_views, time_windows

logger = logging.getLogger(__name__)
_DB_BLOCK_ERRORS = (DBError, sqlite3.Error, OSError, ValueError, TypeError, KeyError)
_MARKET_BLOCK_ERRORS = (httpx.HTTPError, AppError, TimeoutError, ValueError, TypeError, KeyError)
_LLM_ERRORS = (
    ai_client.OpenRouterError,
    AppError,
    httpx.HTTPError,
    TimeoutError,
    sqlite3.Error,
    OSError,
    ValueError,
    TypeError,
    KeyError,
)
_EVENT_LOG_ERRORS = (DBError, sqlite3.Error, OSError)

FEATURE = "daily_briefing"
OPT_IN_KEY = "daily_briefing_enabled"
CUSTOM_INSTRUCTIONS_KEY = "daily_briefing_custom_instructions"
DEFAULT_BRIEFING_TYPE = "morning"

MAX_TOKENS = 1600  # 섹션·항목 줄나눔까지 담을 여유 — 폭주 방지 상한.
MOVER_COUNT = 3
CALENDAR_EVENT_LIMIT = 6
FEED_ITEM_LIMIT = 5
MIN_USABLE_AI_LINES = 3
MAX_CUSTOM_INSTRUCTIONS_CHARS = 1200
DOMESTIC_INDEX_LABELS = {"KOSPI": "코스피", "KOSDAQ": "코스닥"}
FLOW_MARKET_LABELS = {"kospi": "코스피", "kosdaq": "코스닥"}
FLOW_INVESTOR_LABELS = {"individual": "개인", "foreign": "외국인", "institution": "기관"}
TODAY_PORTFOLIO_BRIEFING_TYPES = {"market_close"}

BRIEFING_PROFILES: dict[str, dict[str, str]] = {
    "morning": {
        "name": "모닝 브리핑",
        "title": "🌅 모닝 브리핑",
        "schedule_label": "월~토 07:30",
        "description": "오늘 07:00 평가와 간밤 해외그룹 성과, 개장 전 확인할 일정을 정리합니다.",
        "focus": "오늘 07:00 KST 평가 기준으로 간밤 해외주식과 해외그룹 손익·기여 종목을 먼저 설명합니다.",
        "outline": (
            "해외 그룹 성과(평가액·손익·수익률·비중, 상승/하락 수와 주요 기여 종목)를 맨 앞에, "
            "오늘 07:00 총평가액과 직전 결산 대비 입출금 제외 성과, 간밤 해외시장 동향, "
            "야간선물 일간 변동, 오늘의 일정, 새 공시·리포트, 오늘 주요 경제 일정, "
            "오늘 확인할 포인트 1~2개."
        ),
        "enabled_key": OPT_IN_KEY,
        "instructions_key": CUSTOM_INSTRUCTIONS_KEY,
    },
    "market_close": {
        "name": "클로징 브리핑",
        "title": "🔔 클로징 브리핑",
        "schedule_label": "평일 15:45 (정산 완료 후)",
        "description": "정규장 마감 직후, 당일 국내장 흐름과 보유 종목 변동을 정리합니다.",
        "focus": "정규장 마감 직후 코스피·코스닥 지수, 투자자 수급, 오늘 포트폴리오 성과를 우선합니다.",
        "outline": (
            "확정된 정규장 일간 성과와 주요 기여 종목을 먼저 설명하고, 코스피·코스닥 지수와 수급 동향, "
            "새 공시·리포트, 마감 후 확인할 포인트 1~2개."
        ),
        "enabled_key": "daily_briefing_market_close_enabled",
        "instructions_key": "daily_briefing_market_close_custom_instructions",
    },
    "night": {
        "name": "나이트 브리핑",
        "title": "🌙 나이트 브리핑",
        "schedule_label": "평일 20:40",
        "description": "정규장 종가 대비 애프터마켓 변화와 장후 공시·뉴스를 정리합니다.",
        "focus": "정규장 종가 대비 애프터마켓 가격 변화와 장후 공시·뉴스를 우선합니다. 정규장 일간 성과를 장후 성과로 설명하지 않습니다.",
        "outline": (
            "장 마감 이후 새 공시·리포트와 해외/야간 변수 변화를 먼저 정리하고, "
            "정규장 종가 대비 장후 변동, 야간선물·환율 등 내일 시장 전망 재료, "
            "내일 확인할 포인트 1~2개."
        ),
        "enabled_key": "daily_briefing_night_enabled",
        "instructions_key": "daily_briefing_night_custom_instructions",
    },
}
BRIEFING_ORDER = tuple(BRIEFING_PROFILES.keys())

SYSTEM_PROMPT = """당신은 개인 투자자를 위한 포트폴리오 브리핑 작성자입니다.
규칙:
- 제공된 데이터에만 근거하고, 없는 수치를 꾸며내지 마세요.
- 메신저(텔레그램/카카오) plain text 로 전송되므로 마크다운·HTML 없이
  이모지와 줄바꿈만으로 구성하세요. (*, #, - 같은 기호 금지 — 항목 앞은 "• ")
- 한 줄에는 한 가지 정보만 담고, 여러 항목을 쉼표로 이어 붙이지 마세요.
- 금액은 천 단위마다 콤마를 넣어 읽기 쉽게 쓰세요 (예: 1,234,567 / 10.34억).
- 전체 20줄 이내, 한 줄은 짧게. 한국어로 작성하세요.
- 단정적 매수/매도 권유 대신 확인할 포인트를 제시하세요."""


# ---------------------------------------------------------------------------
# Opt-in (user_settings K/V — 기본 OFF)
# ---------------------------------------------------------------------------


def normalize_briefing_type(value: object = None) -> str:
    kind = str(value or DEFAULT_BRIEFING_TYPE).strip().lower().replace("-", "_")
    if kind in {"daily", "daily_briefing", "am"}:
        kind = DEFAULT_BRIEFING_TYPE
    if kind in {"close", "closing", "marketclose"}:
        kind = "market_close"
    if kind not in BRIEFING_PROFILES:
        raise ValueError(f"지원하지 않는 브리핑 유형입니다: {value}")
    return kind


def briefing_profile(briefing_type: object = None) -> dict[str, str]:
    kind = normalize_briefing_type(briefing_type)
    return {"kind": kind, **BRIEFING_PROFILES[kind]}


def briefing_profiles() -> list[dict[str, str]]:
    return [briefing_profile(kind) for kind in BRIEFING_ORDER]


def _enabled_key(briefing_type: object = None) -> str:
    return BRIEFING_PROFILES[normalize_briefing_type(briefing_type)]["enabled_key"]


def _instructions_key(briefing_type: object = None) -> str:
    return BRIEFING_PROFILES[normalize_briefing_type(briefing_type)]["instructions_key"]


async def is_enabled(google_sub: str, briefing_type: object = None) -> bool:
    value = await user_settings_repo.get_user_setting(google_sub, _enabled_key(briefing_type))
    return (value or "").strip().lower() == "true"


async def set_enabled(google_sub: str, enabled: bool, briefing_type: object = None) -> None:
    await user_settings_repo.set_user_setting(
        google_sub, _enabled_key(briefing_type), "true" if enabled else "false"
    )


async def opted_in_users(briefing_type: object = None) -> list[str]:
    return await user_settings_repo.get_users_with_setting(_enabled_key(briefing_type), "true")


def normalize_custom_instructions(value: object) -> str:
    """User-supplied briefing guidance, bounded before it enters the LLM prompt."""
    text = str(value or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    return text[:MAX_CUSTOM_INSTRUCTIONS_CHARS]


async def get_custom_instructions(google_sub: str, briefing_type: object = None) -> str:
    value = await user_settings_repo.get_user_setting(google_sub, _instructions_key(briefing_type))
    return normalize_custom_instructions(value)


async def set_custom_instructions(google_sub: str, instructions: object, briefing_type: object = None) -> str:
    text = normalize_custom_instructions(instructions)
    await user_settings_repo.set_user_setting(google_sub, _instructions_key(briefing_type), text)
    return text


async def briefing_setting(google_sub: str, briefing_type: object = None) -> dict:
    profile = briefing_profile(briefing_type)
    return {
        "kind": profile["kind"],
        "name": profile["name"],
        "title": profile["title"],
        "schedule_label": profile["schedule_label"],
        "description": profile["description"],
        "enabled": await is_enabled(google_sub, profile["kind"]),
        "custom_instructions": await get_custom_instructions(google_sub, profile["kind"]),
        "max_custom_instructions_chars": MAX_CUSTOM_INSTRUCTIONS_CHARS,
    }


async def briefing_settings(google_sub: str) -> list[dict]:
    return [await briefing_setting(google_sub, kind) for kind in BRIEFING_ORDER]


def _instruction_preferences(custom_instructions: str | None) -> dict[str, bool]:
    """Detect template sections explicitly requested by the user."""
    text = normalize_custom_instructions(custom_instructions)
    lower = text.lower()
    return {
        "has_custom": bool(text),
        "overseas_groups": (
            any(token in text for token in ("해외", "해외 그룹", "해외주식", "미국", "글로벌"))
            or any(token in lower for token in ("foreign", "overseas", "global"))
        ),
        "night_futures": (
            any(token in text for token in ("야간선물", "야간 선물", "나이트선물"))
            or any(token in lower for token in ("night futures", "overnight futures"))
        ),
        "calendar_alerts": (
            "캘린더" in text and any(token in text for token in ("알림", "알람", "켜"))
        )
        or ("calendar" in lower and any(token in lower for token in ("alert", "alarm", "enabled"))),
    }


# ---------------------------------------------------------------------------
# Context assembly (pure data — no LLM)
# ---------------------------------------------------------------------------


def _nav_block(latest: dict | None, prev: dict | None) -> dict | None:
    if not latest or not latest.get("total_value"):
        return None
    block: dict = {
        "date": latest.get("date"),
        "total_value": float(latest["total_value"]),
        "prev_date": None,
        "prev_value": None,
        "change_krw": None,
        "change_pct": None,
    }
    prev_value = float(prev["total_value"]) if prev and prev.get("total_value") else None
    if prev_value and prev_value > 0:
        change = block["total_value"] - prev_value + float(latest.get("distribution_amount") or 0)
        block.update(
            prev_date=prev.get("date"),
            prev_value=prev_value,
            change_krw=change,
            change_pct=change / prev_value * 100.0,
        )
    return block


def _price_row_date(row: dict) -> str | None:
    text = str(
        row.get("date")
        or row.get("trade_date")
        or row.get("business_date")
        or row.get("stck_bsop_date")
        or ""
    ).strip()
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:]}"
    return text[:10] or None


def _price_change_from_rows(rows: list[dict], target_date: str) -> dict | None:
    points: list[tuple[str, float]] = []
    for row in rows:
        row_date = _price_row_date(row)
        close = _safe_float(row.get("close") or row.get("close_price") or row.get("stck_clpr"))
        if row_date and row_date <= target_date and close is not None and close > 0:
            points.append((row_date, close))
    points.sort(key=lambda item: item[0])
    if len(points) < 2:
        return None

    current_date, current_close = points[-1]
    prev_date, prev_close = points[-2]
    if current_date != target_date or prev_close <= 0:
        return None

    return {
        "date": current_date,
        "price": current_close,
        "prev_date": prev_date,
        "prev_price": prev_close,
        "change_pct": (current_close / prev_close - 1.0) * 100.0,
    }


async def _daily_price_changes_by_code(codes: list[str], since: str | None, until: str | None) -> dict[str, dict]:
    if not codes or not since or not until:
        return {}
    try:
        rows_by_code = await close_price_client.get_daily_prices_batch(
            codes,
            since=since,
            until=until,
            fields=("close",),
        )
    except (ExternalServiceError, httpx.HTTPError, ValueError, TypeError, KeyError) as exc:
        logger.warning("briefing daily price change block failed: %s", exc)
        return {}

    changes: dict[str, dict] = {}
    for code in codes:
        rows = rows_by_code.get(code) or rows_by_code.get(code.upper()) or []
        change = _price_change_from_rows(rows, until)
        if change is not None:
            changes[code] = change
    return changes


def _movers(
    curr_rows: list[dict],
    prev_rows: list[dict],
    names: dict[str, str],
    price_changes: dict[str, dict] | None = None,
    *,
    allow_snapshot_fallback: bool = False,
) -> dict:
    """두 결산에 공통으로 남은 수량 × 주당 가격 변화. 매매 원금은 제외한다.

    같은 방향의 포지션만 작은 절대 수량으로 계산한다. 신규·전량 매도·방향
    전환은 제외한다. 종가가 없으면 수량으로 나눈 원화 단가 변화만 사용하며,
    수량 누락이나 대체 시세는 평가액 증감으로 추측하지 않는다. 스냅샷 사이
    동일 수량의 장중 왕복매매는 구분하지 못하므로 실제 매매손익과는 다르다.
    """
    prev_by_code = {r["stock_code"]: r for r in prev_rows}
    price_changes = price_changes or {}
    deltas: list[dict] = []
    for row in curr_rows:
        code = row["stock_code"]
        if code.startswith("CASH_"):
            continue
        previous = prev_by_code.get(code)
        if not previous or row.get("priced_from_fallback") or previous.get("priced_from_fallback"):
            continue
        quantity = _safe_float(row.get("quantity"))
        prev_quantity = _safe_float(previous.get("quantity"))
        mv = _safe_float(row.get("market_value"))
        prev_mv = _safe_float(previous.get("market_value"))
        if any(value is None or not isfinite(value) for value in (quantity, prev_quantity, mv, prev_mv)):
            continue
        if quantity == 0 or prev_quantity == 0 or (quantity > 0) != (prev_quantity > 0):
            continue
        unit_price, prev_unit_price = mv / quantity, prev_mv / prev_quantity
        if not all(isfinite(value) and value > 0 for value in (unit_price, prev_unit_price)):
            continue
        common_quantity = copysign(min(abs(quantity), abs(prev_quantity)), quantity)
        price_change = price_changes.get(code)
        if price_change:
            price = price_change["price"]
            change = common_quantity * unit_price * (price - price_change["prev_price"]) / price
            change_pct = price_change["change_pct"]
            basis = "price"
            extra = {
                "price": price,
                "prev_price": price_change["prev_price"],
            }
        elif allow_snapshot_fallback:
            change = common_quantity * (unit_price - prev_unit_price)
            change_pct = (unit_price / prev_unit_price - 1.0) * 100.0
            basis = "snapshot_price"
            extra = {}
        else:
            continue
        if not isfinite(change) or not isfinite(change_pct) or change == 0:
            continue
        deltas.append(
            {
                "stock_code": code,
                "stock_name": names.get(code, code),
                "change_krw": change,
                "change_pct": change_pct,
                "basis": basis,
                "quantity": common_quantity,
                **extra,
            }
        )
    deltas.sort(key=lambda d: d["change_krw"], reverse=True)
    top = [d for d in deltas[:MOVER_COUNT] if d["change_krw"] > 0]
    bottom = [d for d in reversed(deltas[-MOVER_COUNT:]) if d["change_krw"] < 0]
    return {"top": top, "bottom": bottom}


def _format_domestic_index(code: str, item: dict | None) -> str | None:
    if not item or not item.get("value"):
        return None
    change = _indicator_change_text(item)
    suffix = f" ({change})" if change else ""
    return f"{DOMESTIC_INDEX_LABELS.get(code, code)} {item.get('value')}{suffix}"


async def _fetch_domestic_market_block() -> list[str]:
    data = await market_indicators.fetch_indicators(["KOSPI", "KOSDAQ"])
    rows: list[str] = []
    for code in ("KOSPI", "KOSDAQ"):
        line = _format_domestic_index(code, data.get(code) or {})
        if line:
            rows.append(line)
    return rows


def _format_flow_value(value: str | None, direction: str | None) -> str:
    text = str(value or "").strip()
    if not text:
        return "-"
    if direction == "up" and not text.startswith(("+", "-")):
        text = f"+{text}"
    return f"{text}억"


def _format_market_flow(market: str, row: dict | None) -> str | None:
    if not row:
        return None
    parts: list[str] = []
    for key, label in FLOW_INVESTOR_LABELS.items():
        item = row.get(key) or {}
        parts.append(f"{label} {_format_flow_value(item.get('value'), item.get('direction'))}")
    date_text = f"({row.get('date')})" if row.get("date") else ""
    return f"{FLOW_MARKET_LABELS.get(market, market)}{date_text} " + " / ".join(parts)


async def _fetch_market_flow_block() -> list[str]:
    flows = await market_movers.fetch_investor_flows()
    rows: list[str] = []
    for market in ("kospi", "kosdaq"):
        line = _format_market_flow(market, flows.get(market))
        if line:
            rows.append(line)
    return rows


async def _net_cashflow_since_settlement(google_sub: str, snap_date: str | None) -> float:
    if not snap_date:
        return 0.0
    rows = await snapshots_repo.get_cashflows_created_after(google_sub, time_windows.settlement_marker_seconds(snap_date))
    net = 0.0
    for row in rows:
        amount = _safe_float(row["amount"]) or 0.0
        if row["type"] == "deposit":
            net += amount
        elif row["type"] in {"withdrawal", "distribution"}:
            net -= amount
    return net


async def _fetch_today_portfolio_block(google_sub: str, today_iso: str) -> dict | None:
    """확정 정규장 성과. 미정산 자료를 현재가로 대체하지 않는다."""
    return await snapshot_views.regular_performance(google_sub, today_iso)


def _signed_indicator_value(value: str | None, direction: str | None) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    if text.startswith(("+", "-")):
        return text
    if direction == "up":
        return f"+{text}"
    if direction == "down":
        return f"-{text}"
    return text


async def _fetch_night_futures_block() -> dict | None:
    data = (await market_indicators.fetch_indicators(["NIGHT_FUTURES"])).get("NIGHT_FUTURES") or {}
    if not data.get("value"):
        return None
    direction = data.get("direction") or ""
    return {
        "value": data.get("value") or "",
        "change": _signed_indicator_value(data.get("change"), direction),
        "change_pct": _signed_indicator_value(data.get("change_pct"), direction),
        "direction": direction,
        "_stale": bool(data.get("_stale")),
    }


async def _today_calendar_alerts(google_sub: str, today_iso: str) -> list[dict]:
    subs = await notifications_repo.list_calendar_subscriptions(google_sub, pending_only=True)
    return [
        {
            "time": s.get("event_datetime") or "",
            "country_name": s.get("country_name") or s.get("country") or "",
            "event": s.get("event") or "",
            "importance": s.get("importance") or "",
            "forecast": s.get("forecast") or "",
            "previous": s.get("previous") or "",
        }
        for s in subs
        if str(s.get("event_date") or "") == today_iso
    ][:CALENDAR_EVENT_LIMIT]


async def build_briefing_context(google_sub: str, briefing_type: object = None) -> dict:
    """브리핑 입력 데이터를 모아 dict 로 돌려준다 — LLM 없이 테스트 가능.

    각 소스는 독립적으로 best-effort: 하나가 비거나 실패해도 나머지로 브리핑을
    만든다 (모두 기존 저장 데이터 — 새 외부 수집 없음).
    """
    profile = briefing_profile(briefing_type)
    today = time_windows.today_kst_date()
    context: dict = {
        "google_sub": google_sub,
        "date": today.isoformat(),
        "briefing_type": profile["kind"],
        "briefing_name": profile["name"],
        "briefing_title": profile["title"],
        "briefing_schedule": profile["schedule_label"],
        "briefing_focus": profile["focus"],
        "briefing_outline": profile["outline"],
        "nav": None,
        "portfolio_today": None,
        "morning_valuation": None,
        "movers": {"top": [], "bottom": []},
        "overseas_groups": [],
        "filings": [],
        "reports": [],
        "calendar": [],
        "tomorrow_calendar": [],
        "calendar_alerts": [],
        "night_futures": None,
        "domestic_market": [],
        "market_flows": [],
        "market": [],
    }

    # --- 오후 정규장 확정 성과와 기여 종목. ---
    if profile["kind"] == "market_close":
        try:
            latest = await snapshots_repo.get_latest_snapshot(google_sub)
            if latest:
                if latest["date"] != today.isoformat() or latest.get("price_basis") != "regular_close_v1":
                    raise ValueError("당일 정규장 정산 미완료")
                prev = await snapshots_repo.get_latest_snapshot_before_date(google_sub, latest["date"])
                if prev and prev.get("price_basis") != latest["price_basis"]:
                    prev = None
                latest["distribution_amount"] = sum(row["amount"] for row in await snapshots_repo.get_distribution_flows(google_sub)
                                                      if row["applied_snapshot_date"] == latest["date"])
                context["nav"] = _nav_block(latest, prev)
                curr_rows = await snapshots_repo.get_stock_snapshot_rows_on_or_before(google_sub, latest["date"])
                prev_rows = await snapshots_repo.get_stock_snapshot_rows_on_or_before(google_sub, prev["date"]) if prev else []
                # 총평가 결산과 날짜가 다른 종목 스냅샷으로 기여도를 만들지 않는다.
                curr_rows = [row for row in curr_rows if row["date"] == latest["date"]]
                prev_rows = [row for row in prev_rows if prev and row["date"] == prev["date"]]
                names = {r["stock_code"]: r.get("stock_name") or r["stock_code"] for r in prev_rows + curr_rows}
                prev_codes = {row["stock_code"] for row in prev_rows}
                mover_codes = sorted(
                    row["stock_code"]
                    for row in curr_rows
                    if row["stock_code"] in prev_codes and not row["stock_code"].startswith("CASH_")
                )
                price_changes = {}  # 정규장 스냅샷 단가만 사용: 기존 일봉은 장후 가격을 포함할 수 있다.
                context["movers"] = _movers(
                    curr_rows,
                    prev_rows,
                    names,
                    price_changes,
                    allow_snapshot_fallback=True,
                )
                movers = (context["movers"].get("top") or []) + (context["movers"].get("bottom") or [])
                context["diagnostics"] = {
                    "mover_candidates": len(mover_codes),
                    "price_change_codes": len(price_changes),
                    "mover_value_fallbacks": 0,
                    "mover_snapshot_price_fallbacks": sum(1 for m in movers if m.get("basis") == "snapshot_price"),
                }
                context["mover_basis_note"] = "기여도는 전일·당일 결산의 공통 보유 수량 기준입니다. 당일 매매손익은 포함하지 않습니다."
        except _DB_BLOCK_ERRORS as exc:
            logger.warning("briefing NAV block failed user=%s: %s", google_sub[:8], exc)

    # --- 오늘 포트폴리오 성과 (클로징/나이트: 현재 평가액 vs 전일 결산, 입출금 제외) ---
    if profile["kind"] in TODAY_PORTFOLIO_BRIEFING_TYPES:
        try:
            context["portfolio_today"] = await _fetch_today_portfolio_block(google_sub, today.isoformat())
        except _DB_BLOCK_ERRORS as exc:
            logger.warning("briefing today portfolio block failed user=%s: %s", google_sub[:8], exc)

    if profile["kind"] == "night":
        context["after_close"] = await after_close.load(google_sub, today.isoformat())

    # --- 모닝은 07:00에 고정한 평가·해외 성과만 사용한다. 전일 결산으로 대체하지 않는다. ---
    if profile["kind"] == "morning":
        try:
            valuation = await morning_valuation.load(google_sub, today.isoformat())
            context["morning_valuation"] = valuation
            context["overseas_groups"] = (valuation or {}).get("overseas_groups") or []
        except (*_DB_BLOCK_ERRORS, AttributeError) as exc:
            logger.warning("briefing overseas group block failed user=%s: %s", google_sub[:8], exc)

    # --- 신규 공시 리뷰 / 증권사 리포트 (보유 종목만) ---
    try:
        holdings = await portfolio_repo.get_portfolio(google_sub=google_sub)
        codes = [it["stock_code"] for it in holdings if not it["stock_code"].startswith("CASH_")]
        holding_names = {
            it["stock_code"]: it.get("stock_name") or it["stock_code"]
            for it in holdings
        }
        since = (
            f"{today.isoformat()}T15:30:00"
            if profile["kind"] == "night"
            else (today - timedelta(days=1)).isoformat()
        )
        context["filings"] = await dart_review_repo.list_recent_reviews(
            codes, since, limit=FEED_ITEM_LIMIT
        )
        reports = await wiki_repo.list_recent_entries(
            codes, since, limit=FEED_ITEM_LIMIT
        )
        context["reports"] = [
            {**report, "stock_name": holding_names.get(report.get("stock_code"), report.get("stock_code"))}
            for report in reports
        ]
    except _DB_BLOCK_ERRORS as exc:
        logger.warning("briefing feed block failed user=%s: %s", google_sub[:8], exc)

    # --- 오늘 주요 경제 일정 (캐시되는 기존 캘린더 fetch — 중요도 '상'만) ---
    try:
        from services.market import economic_calendar

        data = await economic_calendar.fetch_economic_calendar(
            start_date=today.isoformat(),
            end_date=today.isoformat(),
            importance=["high"],
        )
        context["calendar"] = [
            {
                "time": e.get("time") or "",
                "country_name": e.get("country_name") or "",
                "flag": e.get("flag") or "",
                "event": e.get("event") or "",
            }
            for e in (data.get("events") or [])[:CALENDAR_EVENT_LIMIT]
        ]
    except _MARKET_BLOCK_ERRORS as exc:
        logger.warning("briefing calendar block failed: %s", exc)

    # --- 내일 주요 일정 (나이트 브리핑 전망 재료) ---
    if profile["kind"] == "night":
        try:
            from services.market import economic_calendar

            tomorrow = today + timedelta(days=1)
            data = await economic_calendar.fetch_economic_calendar(
                start_date=tomorrow.isoformat(),
                end_date=tomorrow.isoformat(),
                importance=["high"],
            )
            context["tomorrow_calendar"] = [
                {
                    "time": e.get("time") or "",
                    "country_name": e.get("country_name") or "",
                    "flag": e.get("flag") or "",
                    "event": e.get("event") or "",
                }
                for e in (data.get("events") or [])[:CALENDAR_EVENT_LIMIT]
            ]
        except _MARKET_BLOCK_ERRORS as exc:
            logger.warning("briefing tomorrow calendar block failed: %s", exc)

    # --- 오늘 알림이 켜져 있는 캘린더 이벤트 ---
    try:
        context["calendar_alerts"] = await _today_calendar_alerts(google_sub, today.isoformat())
    except _DB_BLOCK_ERRORS as exc:
        logger.warning("briefing calendar alert block failed user=%s: %s", google_sub[:8], exc)

    # --- 야간선물 일간 상승률/하락률 ---
    if profile["kind"] != "market_close":
        try:
            context["night_futures"] = await _fetch_night_futures_block()
        except _MARKET_BLOCK_ERRORS as exc:
            logger.warning("briefing night futures block failed: %s", exc)

    # --- 국내 지수 + 투자자 수급 (클로징/나이트 브리핑 핵심 입력) ---
    if profile["kind"] in {"market_close", "night"}:
        try:
            context["domestic_market"] = await _fetch_domestic_market_block()
        except _MARKET_BLOCK_ERRORS as exc:
            logger.warning("briefing domestic market block failed: %s", exc)
        try:
            context["market_flows"] = await _fetch_market_flow_block()
        except _MARKET_BLOCK_ERRORS as exc:
            logger.warning("briefing market flow block failed: %s", exc)

    # --- 시장 지표 (ai_analysis 의 헬퍼 재사용 — 실패 시 안내 한 줄) ---
    context["market"] = await ai_analysis.market_summary_lines()
    return context


# ---------------------------------------------------------------------------
# Rendering (template fallback + LLM prompt share the same section builders)
#
# 메신저 가독성 규칙: 섹션 제목 한 줄 + "• " 항목 줄, 섹션 사이 빈 줄, 금액은
# 천 단위 콤마(1억 이상은 억/조). 템플릿은 이 규칙대로 렌더하고, LLM 출력은
# 같은 규칙을 프롬프트로 요구한 뒤 normalize_message_text 로 마지막에 다듬는다.
# ---------------------------------------------------------------------------

BULLET = "• "

# 콤마가 빠진 큰 정수만 잡는다 — 소수(0.12345)·이미 찍힌 콤마·시각(21:30)·
# 경로(/12345)는 앞뒤 문자로, 종목코드(005930)는 선두 0으로 걸러진다. 날짜
# (2026-06-23)는 5자리 연속 숫자가 없어 애초에 걸리지 않는다. 1만 미만은
# 콤마 없이도 읽히므로 5자리부터.
_BARE_NUMBER_RE = re.compile(r"(?<![\d,:/])(?<!\d\.)([1-9]\d{4,})(?![\d,:/])(?!\.\d)")
_LIST_MARKER_RE = re.compile(r"^\s*[-*–—]\s+")
_BLANK_RUN_RE = re.compile(r"\n{3,}")


def format_thousands(text: str) -> str:
    """콤마 없이 나온 큰 숫자에 천 단위 구분을 넣는다 (LLM 출력 방어)."""
    return _BARE_NUMBER_RE.sub(lambda m: f"{int(m.group(1)):,}", text)


def normalize_message_text(text: str) -> str:
    """발송 직전 마지막 정리 — 목록 기호·빈 줄·큰 숫자 표기를 통일한다."""
    lines = [_LIST_MARKER_RE.sub(BULLET, line).rstrip() for line in (text or "").splitlines()]
    return _BLANK_RUN_RE.sub("\n\n", format_thousands("\n".join(lines))).strip()


def _bullets(items) -> list[str]:
    return [f"{BULLET}{str(item).strip()}" for item in items if str(item or "").strip()]


def _section(header: str, items) -> list[str]:
    """제목 + 항목 줄들. 항목이 하나도 없으면 섹션 자체를 만들지 않는다."""
    rows = _bullets(items)
    return [header, *rows] if rows else []


def _fmt_money(value: float | None) -> str:
    if value is None:
        return "-"
    text = ai_analysis.fmt_krw(value)
    return text[:-1] if text.endswith("원") else text


def _fmt_signed_krw(value: float) -> str:
    sign = "+" if value >= 0 else "-"
    return f"{sign}{_fmt_money(abs(value))}"


def _fmt_mover(mover: dict) -> str:
    pct = mover.get("change_pct")
    label = {"price": "가격", "snapshot_price": "원화 단가"}.get(mover.get("basis"), "평가액")
    pct_text = f" ({label} {pct:+.1f}%)" if pct is not None else ""
    return f"{mover['stock_name']} {_fmt_signed_krw(mover['change_krw'])}{pct_text}"


def _fmt_overseas_group(group: dict) -> str:
    value = group.get("market_value")
    head = f"{group.get('group_name') or '해외'} {_fmt_money(value) if value is not None else '-'}"
    change = group.get("change_krw")
    pct = group.get("change_pct")
    weight = group.get("weight_pct")
    parts: list[str] = []
    if change is not None:
        pct_text = f", {pct:+.2f}%" if pct is not None else ""
        parts.append(f"{_fmt_signed_krw(change)}{pct_text}")
    if weight is not None:
        parts.append(f"비중 {weight:.1f}%")
    return f"{head} ({' · '.join(parts)})" if parts else head


def _morning_sections(context: dict) -> list[list[str]]:
    valuation = context.get("morning_valuation")
    groups = context.get("overseas_groups") or []
    items = []
    if valuation:
        stamp = valuation["as_of"][:16].replace("T", " ")
        items.append(f"평가 기준 {stamp} KST")
        if valuation.get("source") == "late":
            items.append("07:00 미수집 · 실제 재평가 시각 기준")
        if valuation.get("prev_date"):
            items.append(f"비교: {valuation['prev_date']} 결산 · 원화 환산")
    for group in groups:
        items.append(_fmt_overseas_group(group))
        if "up_count" in group:
            items.append(f"{group['stock_count']}종목 · 상승 {group['up_count']} / 하락 {group['down_count']} / 보합 {group['flat_count']}")
        if group.get("comparison_unavailable"):
            items.append("수량 변경·비교자료 누락: 그룹 수익률 산출 보류")
        for label, key in (("상승 기여", "top"), ("하락 기여", "bottom")):
            for mover in group.get(key) or []:
                pct = mover.get("change_pct")
                pct_text = f" ({pct:+.2f}%)" if pct is not None else ""
                items.append(f"{label} {mover['stock_name']} {_fmt_signed_krw(mover['change_krw'])}{pct_text}")
        if group.get("missing"):
            items.append("시세 미확인: " + ", ".join(group["missing"]))
    sections = [_section("🌏 해외 그룹 성과", items)] if items else []
    if not valuation:
        sections.append(_section("📊 오늘 07:00 평가", ["07:00 평가 데이터 미수집 · 총평가액 확인 불가"]))
        return sections
    totals = []
    if valuation.get("total_value") is not None:
        totals.append(f"총평가 {_fmt_money(valuation['total_value'])}")
    else:
        totals.append("시세 누락으로 총평가액 산출 보류")
    if valuation.get("change_krw") is not None:
        totals.append(f"직전 결산 대비 {_fmt_signed_krw(valuation['change_krw'])} ({valuation['change_pct']:+.2f}%)")
    if valuation.get("net_cashflow"):
        totals.append(f"입출금 {_fmt_signed_krw(valuation['net_cashflow'])} 제외")
    if valuation.get("missing"):
        totals.append("시세 미확인: " + ", ".join(valuation["missing"]))
    sections.append(_section(f"📊 총평가 ({valuation['as_of'][:16].replace('T', ' ')} KST)", totals))
    return sections


def _fmt_calendar_alert(item: dict) -> str:
    event = item.get("event") or "일정"
    head = " ".join(p for p in (item.get("time"), item.get("country_name")) if p)
    details = " / ".join(
        f"{label} {value}"
        for label, value in (("예상", item.get("forecast")), ("이전", item.get("previous")))
        if value
    )
    text = f"{head} {event}".strip()
    return f"{text} ({details})" if details else text


def _nav_section(nav: dict, label: str, notes: list[str] | None = None) -> list[str]:
    items = [f"총평가 {_fmt_money(nav.get('total_value'))}"]
    if nav.get("change_krw") is not None:
        pct = nav.get("change_pct")
        pct_text = f" ({pct:+.2f}%)" if pct is not None else ""
        items.append(f"전일 대비 {_fmt_signed_krw(nav['change_krw'])}{pct_text}")
    items.extend(notes or [])
    return _section(f"📊 {label} ({nav.get('date')})", items)


def _today_portfolio_section(today: dict) -> list[str]:
    notes = ["정규장 확정 평가"] if today.get("source") == "regular_close" else []
    if today.get("comparison_unavailable"):
        notes.append("정산 기준 변경 · 첫 기준점")
    if today.get("source") == "live":
        notes.append("실시간 평가액 기준")
    if today.get("net_cashflow"):
        notes.append("입출금 제외")
    return _nav_section(today, "오늘", [" · ".join(notes)] if notes else None)


def _filing_items(context: dict) -> list[str]:
    return [
        f"[{f.get('corp_name') or f.get('stock_code')}] {f.get('report_name') or ''}".rstrip()
        for f in context.get("filings") or []
    ]


def _report_items(context: dict) -> list[str]:
    items = []
    for r in context.get("reports") or []:
        head = " · ".join(p for p in (r.get("firm"), r.get("title")) if p)
        items.append(f"[{r.get('stock_name') or r.get('stock_code')}] {head}".rstrip())
    return items


def _feed_sections(context: dict, *, night: bool) -> list[list[str]]:
    filings = _filing_items(context)
    reports = _report_items(context)
    if night:
        # 나이트 브리핑은 '장 마감 이후 변경'을 한 섹션으로 모아 첫머리에 둔다.
        items = [f"공시 {t}" for t in filings] + [f"리포트 {t}" for t in reports]
        return [["🕘 장 마감 이후 변경", *(_bullets(items) or [f"{BULLET}새 공시·리포트 없음"])]]
    return [
        section
        for section in (
            _section("📑 새 공시 리뷰", filings),
            _section("📈 새 리포트", reports),
        )
        if section
    ]


def _calendar_section(label: str, events: list[dict]) -> list[str]:
    return _section(
        f"📅 {label}",
        [
            " ".join(p for p in (e.get("time"), e.get("flag"), e.get("event")) if p)
            for e in events
        ],
    )


def _night_futures_line(night: dict | None) -> str | None:
    if not night:
        return None
    move = " ".join(p for p in (night.get("change"), night.get("change_pct")) if p)
    stale = " · 이전값" if night.get("_stale") else ""
    if move:
        return f"🌙 야간선물: {night.get('value')} ({move}{stale})"
    return f"🌙 야간선물: {night.get('value')}{stale}"


def _market_section(context: dict) -> list[str]:
    # market_summary_lines 는 "- KOSPI: 2,900 (+0.5%)" 형태 — 목록 기호를 벗겨
    # 다른 섹션과 같은 불릿으로 맞춘다.
    return _section(
        "🌐 시장 지표",
        [_LIST_MARKER_RE.sub("", str(line or "")).strip() for line in context.get("market") or []],
    )


def _requested_missing_context_lines(context: dict, custom_instructions: str | None) -> list[str]:
    requested = _instruction_preferences(custom_instructions)
    kind = context.get("briefing_type") or DEFAULT_BRIEFING_TYPE
    lines: list[str] = []
    if kind == "morning" and requested["overseas_groups"] and not context.get("overseas_groups"):
        lines.append("🌏 해외 그룹 성과: 오늘 평가에서 해외 그룹 데이터를 찾지 못했습니다.")
    if requested["calendar_alerts"] and not context.get("calendar_alerts"):
        lines.append("📅 오늘의 일정: 오늘 예정된 알림 설정 이벤트가 없습니다.")
    if kind != "market_close" and requested["night_futures"] and not context.get("night_futures"):
        lines.append("🌙 야간선물: 현재 조회 가능한 값이 없습니다.")
    return lines


def _context_sections(context: dict, custom_instructions: str | None = None) -> list[list[str]]:
    """컨텍스트를 섹션(제목 줄 + 항목 줄들) 목록으로 — 템플릿 폴백 본문이자
    LLM 프롬프트의 데이터 섹션."""
    sections: list[list[str]] = []
    kind = context.get("briefing_type") or DEFAULT_BRIEFING_TYPE

    def add(section: list[str]) -> None:
        if section:
            sections.append(section)

    domestic_market = context.get("domestic_market") or []
    market_flows = context.get("market_flows") or []


    if kind == "night":
        valuation = context.get("after_close")
        if valuation:
            moves = sorted(valuation["holdings"], key=lambda r: abs(r.get("change_pct") or 0), reverse=True)
            add(_section("🌙 정규장 종가 대비 장후 변동", [
                f"{r['stock_name']} {r['change_pct']:+.2f}%" for r in moves[:5] if r.get("change_pct") is not None
            ]))
            add([valuation["basis_note"]])
            if valuation["missing"]:
                add(["장후 시세 일부 미수집: " + ", ".join(valuation["missing"])])
        else:
            add(["장후 평가 미수집 — 정규장 일간 성과로 대체하지 않습니다."])
        for section in _feed_sections(context, night=True):
            add(section)

    if kind == "morning":
        for section in _morning_sections(context):
            add(section)

    portfolio_today = context.get("portfolio_today")
    if kind in TODAY_PORTFOLIO_BRIEFING_TYPES and portfolio_today:
        add(_today_portfolio_section(portfolio_today))

    nav = context.get("nav")
    if kind == "market_close" and not portfolio_today:
        add(["정규장 정산 미완료 — 확정 일간 성과 대기 중"])
    if nav and kind == "market_close" and not portfolio_today:
        add(_nav_section(nav, "최근 결산"))

    movers = context.get("movers") or {}
    if kind in {"market_close", "morning"}:
        add(_section("📈 상승 기여", [_fmt_mover(m) for m in movers.get("top") or []]))
        add(_section("📉 하락 기여", [_fmt_mover(m) for m in movers.get("bottom") or []]))
        if context.get("mover_basis_note"):
            add([context["mover_basis_note"]])

    if kind == "market_close":
        add(_section("🇰🇷 국내 지수", domestic_market))
        add(_section("💰 수급 동향", market_flows))


    if kind != "night":
        for section in _feed_sections(context, night=False):
            add(section)

    add(_calendar_section("오늘 주요 일정", context.get("calendar") or []))
    add(_section(
        "📅 오늘의 일정",
        [_fmt_calendar_alert(item) for item in context.get("calendar_alerts") or []],
    ))

    if kind != "market_close":
        night_line = _night_futures_line(context.get("night_futures"))
        if night_line:
            add([night_line])

    add(_calendar_section("내일 주요 일정", context.get("tomorrow_calendar") or []))

    if kind == "night":
        add(["🔎 내일 시장 전망: 야간선물·환율·미국장 흐름과 내일 주요 일정을 함께 점검하세요."])
        add(_section("🇰🇷 국내 지수", domestic_market))
        add(_section("💰 수급 동향", market_flows))

    add(_market_section(context))

    for line in _requested_missing_context_lines(context, custom_instructions):
        add([line])
    return sections


def _sections_text(sections: list[list[str]]) -> str:
    """섹션 사이에 빈 줄 하나 — 메신저에서 덩어리로 읽히게."""
    return "\n\n".join("\n".join(section) for section in sections)


def _context_lines(context: dict, custom_instructions: str | None = None) -> list[str]:
    return [
        line
        for section in _context_sections(context, custom_instructions)
        for line in section
    ]


def _nonempty_lines(text: str) -> list[str]:
    return [line.strip() for line in (text or "").splitlines() if line.strip()]


def _template_body_sections(context: dict, custom_instructions: str | None = None) -> list[list[str]]:
    sections = _context_sections(context, custom_instructions)
    if not sections:
        sections = [["오늘은 요약할 새 데이터가 없습니다."]]
    movers = context.get("movers") or {}
    kind = context.get("briefing_type") or DEFAULT_BRIEFING_TYPE
    if kind != "market_close" and context.get("nav") and not movers.get("top") and not movers.get("bottom"):
        sections.append(["기여 종목: 공통 보유분의 확인 가능한 가격 변동이 없어 세부 기여는 생략했습니다."])
    if sum(len(section) for section in sections) < MIN_USABLE_AI_LINES:
        sections.append(["오늘 확인: 큰 변동의 원인을 종목별 가격·환율·현금흐름으로 나눠 점검하세요."])
    return sections


_INCOMPLETE_LINE_SUFFIXES = ("(", "[", "{", "+", "-", "/", "·", "•", ",", ":", "(+", "(-")


def _ai_text_rejection_reason(text: str, finish_reason: str | None = None) -> str | None:
    if finish_reason == "length":
        return "finish_reason_length"
    lines = _nonempty_lines(text)
    if len(lines) < MIN_USABLE_AI_LINES:
        return "too_short"
    if not any("브리핑" in line for line in lines[:2]):
        return "missing_title"
    last = lines[-1].strip()
    if last.endswith(_INCOMPLETE_LINE_SUFFIXES):
        return "incomplete_tail"
    if text.count("(") > text.count(")") or text.count("[") > text.count("]"):
        return "unbalanced_delimiter"
    return None


def _ai_text_is_usable(text: str, finish_reason: str | None = None) -> bool:
    return _ai_text_rejection_reason(text, finish_reason) is None


def _briefing_stats(context: dict, text: str) -> dict:
    movers = context.get("movers") or {}
    mover_rows = (movers.get("top") or []) + (movers.get("bottom") or [])
    return {
        "briefing_type": context.get("briefing_type") or DEFAULT_BRIEFING_TYPE,
        "text_lines": len(_nonempty_lines(text)),
        "context_lines": len(_context_lines(context)),
        "has_nav": bool(context.get("nav")),
        "has_morning_valuation": bool(context.get("morning_valuation")),
        "valuation_as_of": (context.get("morning_valuation") or {}).get("as_of"),
        "valuation_source": (context.get("morning_valuation") or {}).get("source"),
        "valuation_missing": (context.get("morning_valuation") or {}).get("missing") or [],
        "mover_top": len(movers.get("top") or []),
        "mover_bottom": len(movers.get("bottom") or []),
        "mover_value_fallbacks": sum(1 for m in mover_rows if m.get("basis") == "market_value"),
        "overseas_groups": len(context.get("overseas_groups") or []),
        "has_night_futures": bool(context.get("night_futures")),
        "filings": len(context.get("filings") or []),
        "reports": len(context.get("reports") or []),
        "calendar": len(context.get("calendar") or []),
        "calendar_alerts": len(context.get("calendar_alerts") or []),
        "market": len(context.get("market") or []),
        **(context.get("diagnostics") or {}),
    }


def render_template_briefing(context: dict, custom_instructions: str | None = None) -> str:
    """LLM 없이 컨텍스트만으로 만든 브리핑 — OpenRouter 장애 시에도 발송된다."""
    sections = _template_body_sections(context, custom_instructions)
    title = context.get("briefing_title") or BRIEFING_PROFILES[DEFAULT_BRIEFING_TYPE]["title"]
    header = f"{title} ({context.get('date')})"
    return normalize_message_text(f"{header}\n\n{_sections_text(sections)}")


def build_prompt(context: dict, custom_instructions: str | None = None) -> str:
    morning = (context.get("briefing_type") or DEFAULT_BRIEFING_TYPE) == "morning"
    sections = _context_sections(context, custom_instructions)
    if morning:
        # 이미 확정한 평가 섹션은 LLM 입력에서도 제외해 중복·재해석을 막는다.
        sections = [section for section in sections if not section[0].startswith(("🌏 해외 그룹 성과", "📊"))]
    data = _sections_text(sections) or "(데이터 없음)"
    custom = normalize_custom_instructions(custom_instructions)
    title = context.get("briefing_title") or BRIEFING_PROFILES[DEFAULT_BRIEFING_TYPE]["title"]
    name = context.get("briefing_name") or BRIEFING_PROFILES[DEFAULT_BRIEFING_TYPE]["name"]
    focus = context.get("briefing_focus") or BRIEFING_PROFILES[DEFAULT_BRIEFING_TYPE]["focus"]
    outline = context.get("briefing_outline") or BRIEFING_PROFILES[DEFAULT_BRIEFING_TYPE]["outline"]
    custom_block = ""
    if custom:
        custom_block = f"""
사용자 추가 지시:
{custom}

위 추가 지시는 제공 데이터와 시스템 규칙을 벗어나지 않는 범위에서 반영하세요.
"""
    if morning:
        focus = "개장 전 필요한 간밤 해외시장 지표, 야간선물과 오늘의 일정을 설명합니다."
        outline = (
            "간밤 해외시장 동향, 야간선물, 오늘 일정과 확인할 포인트. "
            "해외 그룹 성과와 총평가 섹션은 시스템이 원본 수치로 맨 앞에 붙입니다. "
            "사용자 추가 지시의 해외그룹·포트폴리오 성과 항목은 이미 그 섹션에서 처리했습니다. "
            "작성 본문에서는 그룹 평가액·손익·기여 종목·총평가·평가 기준 시각을 반복하지 마세요."
        )
    return f"""오늘 날짜: {context.get('date')}

아래는 한 투자자의 포트폴리오 데이터입니다.

{data}
{custom_block}

위 데이터로 {name}을 작성하세요.
- 첫 줄: "{title} ({context.get('date')})" — 그 다음은 빈 줄.
- 브리핑 성격: {focus}
- 구성 순서: {outline}
- 형식: 섹션마다 "이모지 + 섹션 제목" 한 줄을 쓰고, 세부 항목은 다음 줄부터
  "{BULLET}"로 시작하는 한 줄씩 나열하세요. 섹션과 섹션 사이에는 빈 줄 하나.
- 한 줄에 여러 항목을 쉼표로 이어 붙이지 말고, 한 줄은 40자 이내로 짧게.
- 숫자: 금액은 천 단위마다 콤마(예: 1,234,567), 1억 이상은 억/조 단위(예: 10.34억).
  금액은 숫자만 표시하고 통화 단위 '원'은 붙이지 마세요.
  등락률은 부호와 소수 둘째 자리까지(예: +1.23%).
- 위 데이터의 숫자 표기를 그대로 옮기세요. 임의로 반올림하거나 단위를 바꾸지 마세요.
- 사용자 추가 지시가 요구한 섹션은 데이터가 없더라도 '대상 없음' 또는 '현재 조회 불가'로 짧게 표시하세요.
- 그 외 데이터가 없는 섹션은 건너뛰세요. 빈 줄을 빼고 전체 20줄 이내."""


# ---------------------------------------------------------------------------
# Generation (LLM → template fallback)
# ---------------------------------------------------------------------------


async def generate_briefing(google_sub: str, briefing_type: object = None) -> dict:
    """한 사용자의 브리핑 텍스트 생성.

    LLM 경로는 ai_client.post_chat_completion 을 쓰므로 usage ledger
    (feature='daily_briefing') 기록은 성공/실패 모두 자동이다. 어떤 이유로든
    LLM 텍스트를 못 얻으면 템플릿 렌더로 폴백 — 발송 자체는 항상 가능하다.
    """
    profile = briefing_profile(briefing_type)
    context = await build_briefing_context(google_sub, profile["kind"])
    custom_instructions = await get_custom_instructions(google_sub, profile["kind"])
    fallback_text = render_template_briefing(context, custom_instructions)
    try:
        model = await ai_config.get_model_for_feature(FEATURE)
        payload = {
            "model": model,
            "messages": [
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": build_prompt(context, custom_instructions)},
            ],
            "max_tokens": MAX_TOKENS,
            # 주어진 수치를 옮겨 쓰는 짧은 글이라 추론이 필요 없다. effort 단계를
            # 지원하지 않는 모델(qwen flash)은 "low"도 상한 없이 추론해 MAX_TOKENS 를
            # 다 쓰고 본문이 비므로, 모든 종류에 기본 최소/없음 정책을 쓴다.
            **ai_config.openrouter_reasoning_controls(model),
        }
        result = await ai_client.post_chat_completion(
            feature=FEATURE,
            payload=payload,
            google_sub=google_sub,
            model=model,
            model_profile=FEATURE,
            ok_if_content=True,
        )
        # 목록 기호·빈 줄·천 단위 콤마는 여기서 통일 — 프롬프트만으로는 매번
        # 같은 표기가 나오지 않는다.
        text = normalize_message_text(result.get("content") or "")
        if text:
            rejection_reason = _ai_text_rejection_reason(text, result.get("finish_reason"))
            if rejection_reason is None and profile["kind"] == "morning":
                if any(word in text for word in ("총평가", "해외 그룹 성과", "평가 기준")):
                    rejection_reason = "repeated_valuation"
                else:
                    body = "\n".join(text.splitlines()[1:]).strip()
                    fixed = _sections_text(_morning_sections(context))
                    text = normalize_message_text(
                        f"{profile['title']} ({context['date']})\n\n{fixed}\n\n{body}"
                    )
            if rejection_reason is None:
                return {
                    "text": text,
                    "source": "ai",
                    "model": result.get("model") or model,
                    "context": context,
                    "stats": _briefing_stats(context, text),
                    "briefing_type": profile["kind"],
                    "briefing_name": profile["name"],
                    "custom_instructions": bool(custom_instructions),
                }
            logger.warning(
                "daily briefing LLM unusable user=%s reason=%s lines=%s finish_reason=%s",
                google_sub[:8],
                rejection_reason,
                len(_nonempty_lines(text)),
                result.get("finish_reason"),
            )
            return {
                "text": fallback_text,
                "source": "template",
                "model": None,
                "fallback_reason": f"ai_{rejection_reason}",
                "context": context,
                "stats": _briefing_stats(context, fallback_text),
                "briefing_type": profile["kind"],
                "briefing_name": profile["name"],
                "custom_instructions": bool(custom_instructions),
            }
        logger.warning("daily briefing LLM returned empty content user=%s", google_sub[:8])
    except _LLM_ERRORS as exc:
        logger.warning("daily briefing LLM failed user=%s: %s", google_sub[:8], exc)
    return {
        "text": fallback_text,
        "source": "template",
        "model": None,
        "fallback_reason": "ai_failed_or_empty",
        "context": context,
        "stats": _briefing_stats(context, fallback_text),
        "briefing_type": profile["kind"],
        "briefing_name": profile["name"],
        "custom_instructions": bool(custom_instructions),
    }


async def generate_test_message(google_sub: str, briefing_type: object = None) -> dict:
    """Build the exact one-off message used by the UI's test-send button."""
    profile = briefing_profile(briefing_type)
    briefing = await generate_briefing(google_sub, profile["kind"])
    text = f"🧪 {profile['name']} 테스트 발송\n\n{briefing['text']}"
    return {**briefing, "text": text}


# ---------------------------------------------------------------------------
# Batch send
# ---------------------------------------------------------------------------


async def send_briefings(briefing_type: object = None) -> dict:
    """옵트인 사용자 전체에 브리핑 생성·발송. 사용자별 결과는 system_events
    (source='daily_briefing')에 남고, 한 사용자의 실패가 다음 사용자를 막지
    않는다."""
    from core import observability

    profile = briefing_profile(briefing_type)
    users = await opted_in_users(profile["kind"])
    if profile["kind"] == "morning":
        now = time_windows.now_kst()
        start = now.replace(hour=7, minute=30, second=0, microsecond=0)
        # 타이머 달력 변경 후 지난 실행이 즉시 기동돼도 한낮에 발송하지 않는다.
        if now.weekday() == 6 or not start <= now < start + timedelta(minutes=10):
            return {"briefing_type": profile["kind"], "briefing_name": profile["name"],
                    "users": len(users), "sent": 0, "failed": 0, "skipped": len(users),
                    "reason": "outside_morning_session"}
    if profile["kind"] in {"market_close", "night"}:
        from domain.market_calendar import closing_at
        now = time_windows.now_kst()
        close = closing_at(now.date().isoformat())
        # 정상일 15:45 / 지연 마감일 16:45 중 해당 세션 한 번만 실행한다.
        outside = close is None or (profile["kind"] == "market_close" and
                                    not close + timedelta(minutes=15) <= now < close + timedelta(minutes=25))
        if outside:
            return {"briefing_type": profile["kind"], "briefing_name": profile["name"],
                    "users": len(users), "sent": 0, "failed": 0, "skipped": len(users),
                    "reason": "outside_market_session"}
    sent = failed = skipped = 0
    for google_sub in users:
        try:
            if not await channels.has_active_channel(google_sub):
                skipped += 1
                await observability.record_event(
                    "daily_briefing",
                    "send_skipped",
                    details={
                        "user": google_sub[:8],
                        "briefing_type": profile["kind"],
                        "briefing_name": profile["name"],
                        "reason": "no_active_channel",
                    },
                    wait=True,
                )
                continue
            if profile["kind"] == "morning":
                # 직접 내부 호출에도 동일한 보장: 진행 중인 수집은 capture의
                # 잠금으로 기다리고, 저장 전 실패하면 미수집 본문을 보내지 않는다.
                if await morning_valuation.load(google_sub, now.date().isoformat()) is None:
                    await morning_valuation.capture(google_sub)
            if profile["kind"] == "market_close":
                snapshot = await snapshots_repo.get_snapshot_by_date(google_sub, time_windows.today_kst_date().isoformat())
                if not snapshot or snapshot.get("price_basis") != "regular_close_v1":
                    raise ValueError("당일 정규장 정산 미완료: 확정 성과 브리핑 발송 보류")
            briefing = await generate_briefing(google_sub, profile["kind"])
            delivered = await channels.dispatch(google_sub, briefing["text"])
            if delivered > 0:
                sent += 1
                stats = briefing.get("stats") or _briefing_stats(briefing.get("context") or {}, briefing["text"])
                await observability.record_event(
                    "daily_briefing",
                    "send_ok",
                    details={
                        "user": google_sub[:8],
                        "briefing_type": profile["kind"],
                        "briefing_name": profile["name"],
                        "source": briefing["source"],
                        "model": briefing.get("model"),
                        "fallback_reason": briefing.get("fallback_reason"),
                        "stats": stats,
                        "channels": delivered,
                    },
                    wait=True,
                )
            else:
                failed += 1
                await observability.record_event(
                    "daily_briefing",
                    "send_fail",
                    level="warning",
                    details={
                        "user": google_sub[:8],
                        "briefing_type": profile["kind"],
                        "briefing_name": profile["name"],
                        "reason": "no_channel_delivered",
                    },
                    wait=True,
                )
        except Exception as exc:  # noqa: BLE001 — 의도된 경계: 사용자별 브리핑 발송 독립 실패 격리
            failed += 1
            logger.warning("daily briefing failed user=%s: %s", google_sub[:8], exc)
            try:
                await observability.record_event(
                    "daily_briefing",
                    "send_fail",
                    level="error",
                    details={
                        "user": google_sub[:8],
                        "briefing_type": profile["kind"],
                        "briefing_name": profile["name"],
                        "error": str(exc)[:300],
                    },
                    wait=True,
                )
            except _EVENT_LOG_ERRORS as log_exc:
                logger.debug("daily briefing error event log failed user=%s: %s", google_sub[:8], log_exc)
    return {
        "briefing_type": profile["kind"],
        "briefing_name": profile["name"],
        "users": len(users),
        "sent": sent,
        "failed": failed,
        "skipped": skipped,
    }
