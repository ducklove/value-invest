"""Monthly household KRW net-worth reconciliation report.

Reconciles household net-worth change between the preceding month's actual
last calendar day (or the first usable day in the target month, flagged as
partial) and the target month's latest usable day.  Recognized portfolio
attribution components (price, FX, combined, dividend, interest, other income,
fee) are pulled from ``services.portfolio.attribution.build_attribution`` over
the exact ``portfolio_date`` endpoints and verified against dates and amounts.
External portfolio flows and distributions are never relabelled as household
savings; new or removed assets are never assumed to be gains; matched real
estate items are distinguished as reported valuation changes; all remaining
residual (transfers, cash/savings/spending, debt principal, unattributed items,
and sub-won rounding differences) is classified as ``unclassified`` so the
report always reconciles to the exact KRW.
"""

from __future__ import annotations

import calendar
import math
import re
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from domain.timeutil import today_kst
from services.household_assets import ASSET_CATEGORIES
from services.portfolio import attribution

_MONTH_RE = re.compile(r"^\d{4}-\d{2}$")

CATEGORY_LABELS: dict[str, str] = {
    "portfolio": "투자 포트폴리오",
    **{key: str(meta["label"]) for key, meta in ASSET_CATEGORIES.items()},
    "unclassified": "미분류 차이",
}

_CATEGORY_ORDER: tuple[str, ...] = (
    "portfolio",
    *ASSET_CATEGORIES.keys(),
)

# Recognized attribution keys from services.portfolio.attribution.build_attribution.
# external_flow, distribution, and portfolio unclassified intentionally stay out
# of recognized household gains so internal transfers and cashflows net cleanly
# in household unclassified without double counting.
_PORTFOLIO_COMPONENTS: tuple[tuple[str, str, str], ...] = (
    ("price", "portfolio_price", "포트폴리오 가격 변화"),
    ("fx", "portfolio_fx", "포트폴리오 환율 변화"),
    ("combined", "portfolio_combined", "포트폴리오 가격·환율 미분리"),
    ("dividend", "portfolio_dividend", "포트폴리오 배당 수입"),
    ("interest", "portfolio_interest", "포트폴리오 이자 수입"),
    ("other_income", "portfolio_other_income", "포트폴리오 기타 수입"),
    ("fee", "portfolio_fee", "포트폴리오 수수료·세금"),
)

_FLOW_ONLY_ATTRIBUTION_KEYS = frozenset({"external_flow", "distribution"})

_REAL_ESTATE_COMPONENT_KEY = "real_estate_valuation"
_REAL_ESTATE_COMPONENT_LABEL = "부동산 평가액 변동"
_UNCLASSIFIED_COMPONENT_KEY = "unclassified"
_UNCLASSIFIED_COMPONENT_LABEL = "저축·소비·이체·부채상환 등 미분류"

_AMOUNT_TOLERANCE_KRW = 1.0


def _parse_month(month: str) -> tuple[str, date, date, date]:
    raw = str(month or "").strip()
    if not _MONTH_RE.fullmatch(raw):
        raise ValueError("month 형식은 YYYY-MM이어야 합니다.")
    year, month_num = (int(part) for part in raw.split("-"))
    if not 1 <= month_num <= 12:
        raise ValueError("month 값은 01~12 사이여야 합니다.")
    month_start = date(year, month_num, 1)
    month_end = date(year, month_num, calendar.monthrange(year, month_num)[1])
    prev_month_end = month_start - timedelta(days=1)
    return raw, prev_month_end, month_start, month_end


def _valid_iso_date(value: Any) -> str | None:
    if value is None:
        return None
    raw = str(value).strip()
    if len(raw) != 10:
        return None
    try:
        return date.fromisoformat(raw).isoformat()
    except ValueError:
        return None


def _finite_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(out):
        return None
    return out


def _round_krw(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return int(value)
    num = _finite_float(value)
    if num is None:
        return None
    return int(Decimal(str(num)).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _dedupe_notes(notes: list[str]) -> list[str]:
    return list(dict.fromkeys(note for note in notes if note))


def _normalize_rows(rows: list[dict] | None) -> list[dict]:
    by_date: dict[str, dict] = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        day = _valid_iso_date(row.get("date"))
        if not day:
            continue
        by_date[day] = {**row, "date": day}
    return [by_date[day] for day in sorted(by_date)]


def _unavailable_report(month: str, notes: list[str]) -> dict[str, Any]:
    return {
        "month": month,
        "available": False,
        "partial": False,
        "start_date": None,
        "end_date": None,
        "starting_value": None,
        "ending_value": None,
        "change": None,
        "components": [],
        "categories": [],
        "notes": _dedupe_notes(notes),
    }


def _signed_categories(row: dict, net_worth: int) -> tuple[dict[str, int], bool]:
    raw_categories = row.get("categories")
    result: dict[str, int] = {}

    if isinstance(raw_categories, dict) and raw_categories:
        for key, raw_value in raw_categories.items():
            cat_key = str(key or "").strip()
            if not cat_key:
                continue
            amount = _round_krw(raw_value)
            if amount is None:
                continue
            if cat_key == "liability":
                amount = -abs(amount)
            result[cat_key] = amount
    else:
        raw_items = row.get("items")
        if isinstance(raw_items, list):
            for item in raw_items:
                if not isinstance(item, dict):
                    continue
                cat_key = str(item.get("category") or "").strip()
                amount = _round_krw(item.get("amount"))
                if not cat_key or amount is None:
                    continue
                signed = -abs(amount) if cat_key == "liability" else amount
                result[cat_key] = result.get(cat_key, 0) + signed

    if "portfolio" not in result:
        portfolio_amount = _round_krw(row.get("portfolio"))
        if portfolio_amount is not None:
            result["portfolio"] = portfolio_amount

    if "liability" not in result:
        liabilities_amount = _round_krw(row.get("liabilities"))
        if liabilities_amount is not None and liabilities_amount != 0:
            result["liability"] = -abs(liabilities_amount)

    diff = net_worth - sum(result.values())
    if diff != 0:
        result["unclassified"] = result.get("unclassified", 0) + diff
        return result, True
    return result, False


def _build_category_deltas(
    start_row: dict,
    end_row: dict,
    start_nw: int,
    end_nw: int,
) -> tuple[list[dict[str, Any]], bool, list[str]]:
    start_cats, start_mismatch = _signed_categories(start_row, start_nw)
    end_cats, end_mismatch = _signed_categories(end_row, end_nw)

    present_keys = set(start_cats) | set(end_cats)
    ordered_keys: list[str] = [k for k in _CATEGORY_ORDER if k in present_keys]
    extra_keys = sorted(k for k in present_keys if k not in _CATEGORY_ORDER and k != "unclassified")
    ordered_keys.extend(extra_keys)
    if "unclassified" in present_keys:
        ordered_keys.append("unclassified")

    categories: list[dict[str, Any]] = []
    for key in ordered_keys:
        sv = start_cats.get(key, 0)
        ev = end_cats.get(key, 0)
        if sv == 0 and ev == 0:
            continue
        categories.append(
            {
                "key": key,
                "label": CATEGORY_LABELS.get(key, key),
                "starting_value": sv,
                "ending_value": ev,
                "change": ev - sv,
            }
        )

    notes: list[str] = []
    mismatch = start_mismatch or end_mismatch
    if mismatch:
        notes.append("카테고리 합계와 순자산 간 차이가 있어 미분류 차이 항목으로 보정했습니다.")
    return categories, mismatch, notes


def _unique_items_by_id(row: dict) -> dict[str, dict]:
    raw_items = row.get("items")
    if not isinstance(raw_items, list):
        return {}
    by_id: dict[str, dict] = {}
    duplicated: set[str] = set()
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        asset_id = str(item.get("asset_id") or "").strip()
        if not asset_id:
            continue
        if asset_id in by_id or asset_id in duplicated:
            duplicated.add(asset_id)
            by_id.pop(asset_id, None)
            continue
        by_id[asset_id] = item
    return by_id


def _matched_real_estate_change(start_row: dict, end_row: dict) -> tuple[int, int]:
    start_items = _unique_items_by_id(start_row)
    end_items = _unique_items_by_id(end_row)
    total_change = 0
    matched_count = 0
    for asset_id in sorted(set(start_items) & set(end_items)):
        s_item = start_items[asset_id]
        e_item = end_items[asset_id]
        if s_item.get("category") != "real_estate" or e_item.get("category") != "real_estate":
            continue
        s_amt = _round_krw(s_item.get("amount"))
        e_amt = _round_krw(e_item.get("amount"))
        if s_amt is None or e_amt is None:
            continue
        total_change += e_amt - s_amt
        matched_count += 1
    return total_change, matched_count


async def _fetch_verified_portfolio_attribution(
    google_sub: str,
    start_row: dict,
    end_row: dict,
) -> tuple[dict[str, int] | None, bool, list[str]]:
    start_p = _round_krw(start_row.get("portfolio"))
    end_p = _round_krw(end_row.get("portfolio"))
    start_pd = _valid_iso_date(start_row.get("portfolio_date"))
    end_pd = _valid_iso_date(end_row.get("portfolio_date"))

    if start_p is None or end_p is None:
        return (
            None,
            True,
            ["기준일 또는 종료일의 포트폴리오 평가액이 없어 포트폴리오 수익 분해를 적용하지 않았습니다."],
        )

    if start_pd is None or end_pd is None:
        if start_p == 0 and end_p == 0:
            return None, False, []
        return (
            None,
            True,
            ["투자 정산일이 없어 투자자산의 변동 원인을 구분할 수 없습니다."],
        )

    if start_pd == end_pd:
        if start_p != end_p:
            return (
                None,
                True,
                [f"포트폴리오 기준일({end_pd})이 동일하지만 평가액이 달라 포트폴리오 수익 분해를 적용하지 않았습니다."],
            )
        return (
            None,
            False,
            [f"두 날짜 모두 {end_pd}에 정산한 투자계좌 잔액을 사용했습니다."],
        )

    if start_pd > end_pd:
        return (
            None,
            True,
            [f"포트폴리오 기준일 순서가 역전되어({start_pd} > {end_pd}) 포트폴리오 수익 분해를 적용하지 않았습니다."],
        )

    attr_start = (date.fromisoformat(start_pd) + timedelta(days=1)).isoformat()
    attr_end = end_pd
    try:
        attr = await attribution.build_attribution(google_sub, attr_start, attr_end)
    except ValueError as exc:
        return (
            None,
            True,
            [f"포트폴리오 수익 분해 기간 검증 실패({exc})로 포트폴리오 변동을 미분류로 처리했습니다."],
        )

    if not isinstance(attr, dict) or not attr.get("available"):
        reason = str((attr or {}).get("message") or "").strip() if isinstance(attr, dict) else ""
        detail = f" ({reason})" if reason else ""
        return (
            None,
            True,
            [f"포트폴리오 수익 분해를 사용할 수 없어{detail} 포트폴리오 변동을 미분류로 처리했습니다."],
        )

    attr_baseline_date = _valid_iso_date(attr.get("baseline_date"))
    attr_ending_date = _valid_iso_date(attr.get("ending_date"))
    if attr_baseline_date != start_pd or attr_ending_date != end_pd:
        return (
            None,
            True,
            [
                f"포트폴리오 수익 분해 기준일({attr_baseline_date or '-'}~{attr_ending_date or '-'})이 "
                f"가구 기록 기준일({start_pd}~{end_pd})과 일치하지 않아 포트폴리오 분해를 제외했습니다."
            ],
        )

    attr_start_val = _finite_float(attr.get("starting_value"))
    attr_end_val = _finite_float(attr.get("ending_value"))
    if (
        attr_start_val is None
        or attr_end_val is None
        or abs(attr_start_val - start_p) > _AMOUNT_TOLERANCE_KRW
        or abs(attr_end_val - end_p) > _AMOUNT_TOLERANCE_KRW
    ):
        return (
            None,
            True,
            ["포트폴리오 수익 분해의 시작·종료 평가액이 가구 기록과 일치하지 않아 포트폴리오 분해를 제외했습니다."],
        )

    raw_components = attr.get("components")
    if not isinstance(raw_components, list):
        return (
            None,
            True,
            ["포트폴리오 수익 분해 항목 형식이 올바르지 않아 포트폴리오 분해를 제외했습니다."],
        )

    recognized_keys = {source_key for source_key, _, _ in _PORTFOLIO_COMPONENTS}
    parsed: dict[str, int] = {}
    has_flow_only = False
    for entry in raw_components:
        if not isinstance(entry, dict):
            continue
        key = str(entry.get("key") or "").strip()
        if not key:
            continue
        if key in _FLOW_ONLY_ATTRIBUTION_KEYS:
            flow_val = _finite_float(entry.get("amount"))
            if flow_val is not None and abs(flow_val) >= 0.5:
                has_flow_only = True
            continue
        if key not in recognized_keys:
            continue
        if key in parsed:
            return (
                None,
                True,
                ["포트폴리오 수익 분해에 중복 항목이 있어 포트폴리오 분해를 제외했습니다."],
            )
        rounded = _round_krw(entry.get("amount"))
        if rounded is None:
            return (
                None,
                True,
                ["포트폴리오 수익 분해 금액이 올바르지 않아 포트폴리오 분해를 제외했습니다."],
            )
        parsed[key] = rounded

    notes: list[str] = []
    if has_flow_only:
        notes.append("투자계좌 입출금·분배금에는 가구 내 이체가 섞일 수 있어 미분류에 포함했습니다.")
    return parsed, False, notes


async def monthly_report(google_sub: str, month: str, rows: list[dict]) -> dict[str, Any]:
    """Build an exact KRW monthly household net-worth reconciliation report."""
    month_str, prev_month_end, month_start, month_end = _parse_month(month)
    prev_month_end_iso = prev_month_end.isoformat()
    month_start_iso = month_start.isoformat()
    month_end_iso = month_end.isoformat()

    normalized = _normalize_rows(rows)
    by_date = {row["date"]: row for row in normalized}
    usable_in_month = [
        row
        for row in normalized
        if month_start_iso <= row["date"] <= month_end_iso
        and _round_krw(row.get("net_worth")) is not None
    ]

    if not usable_in_month:
        return _unavailable_report(
            month_str,
            [f"{month_str} 기간에 순자산이 기록된 가용 데이터가 없어 월간 리포트를 생성할 수 없습니다."],
        )

    notes: list[str] = []
    partial = False

    prev_row = by_date.get(prev_month_end_iso)
    if prev_row is not None and _round_krw(prev_row.get("net_worth")) is not None:
        start_row = prev_row
    else:
        start_row = usable_in_month[0]
        partial = True
        notes.append(
            f"지난달 말({prev_month_end_iso}) 기록이 없어 이번 달 첫 기록부터 비교합니다."
        )

    end_row = usable_in_month[-1]
    if start_row["date"] >= end_row["date"]:
        return _unavailable_report(
            month_str,
            [
                f"월간 순자산 변동을 집계하려면 서로 다른 날짜의 가용 기록이 2개 이상 필요합니다. (확인된 기준일: {end_row['date']})"
            ],
        )

    if end_row["date"] < month_end_iso:
        partial = True
        if month_end > today_kst():
            notes.append(f"이번 달은 {end_row['date']}까지 집계했습니다.")
        else:
            notes.append(f"월말({month_end_iso}) 기록이 없어 {end_row['date']}까지 집계했습니다.")

    for label, row in (("기준일", start_row), ("종료일", end_row)):
        status = str(row.get("status") or "ok").strip().lower()
        if status == "partial":
            partial = True
            notes.append(f"{label}({row['date']}) 일부 금액을 확인할 수 없습니다.")
        elif status == "stale":
            partial = True
            notes.append(f"{label}({row['date']}) 이전 시점의 투자 평가액을 사용했습니다.")
        elif status != "ok":
            partial = True
            notes.append(f"{label}({row['date']}) 데이터 상태({status})를 확인해 주세요.")

    start_nw = _round_krw(start_row.get("net_worth"))
    end_nw = _round_krw(end_row.get("net_worth"))
    assert start_nw is not None and end_nw is not None
    change = end_nw - start_nw

    categories, cat_mismatch, cat_notes = _build_category_deltas(start_row, end_row, start_nw, end_nw)
    if cat_mismatch:
        partial = True
    notes.extend(cat_notes)

    attr_amounts, attr_partial, attr_notes = await _fetch_verified_portfolio_attribution(
        google_sub,
        start_row,
        end_row,
    )
    if attr_partial:
        partial = True
    notes.extend(attr_notes)

    components: list[dict[str, Any]] = []
    recognized_total = 0

    if attr_amounts is not None:
        for source_key, component_key, component_label in _PORTFOLIO_COMPONENTS:
            amount = attr_amounts.get(source_key, 0)
            if amount != 0:
                components.append(
                    {
                        "key": component_key,
                        "label": component_label,
                        "amount": amount,
                    }
                )
                recognized_total += amount

    if attr_amounts and any(attr_amounts.get(k) for k in ("price", "fx", "combined")):
        notes.append("가격·환율 효과는 보유 수량이 그대로인 구간의 추정치입니다.")

    re_change, _ = _matched_real_estate_change(start_row, end_row)
    if re_change != 0:
        components.append(
            {
                "key": _REAL_ESTATE_COMPONENT_KEY,
                "label": _REAL_ESTATE_COMPONENT_LABEL,
                "amount": re_change,
            }
        )
        recognized_total += re_change
        notes.append("부동산은 두 날짜에 모두 등록된 항목의 평가액 차이만 반영했습니다.")

    unclassified = change - recognized_total
    components.append(
        {
            "key": _UNCLASSIFIED_COMPONENT_KEY,
            "label": _UNCLASSIFIED_COMPONENT_LABEL,
            "amount": unclassified,
        }
    )

    return {
        "month": month_str,
        "available": True,
        "partial": partial,
        "start_date": start_row["date"],
        "end_date": end_row["date"],
        "starting_value": start_nw,
        "ending_value": end_nw,
        "change": change,
        "components": components,
        "categories": categories,
        "notes": _dedupe_notes(notes),
    }
