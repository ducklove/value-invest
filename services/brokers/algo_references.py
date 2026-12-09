"""분할 주문(algo orders)의 기준값·적용 가능 종류·과거 분포(밴드) 공급 모듈.

가격 한도 5종(`fixed`, `pref_spread`, `holding_nav`, `spac_liquidation`, `etf_nav`)의
기준값(V)과 1년(최근 250거래일) 과거 분포를 제공한다.

안전 규칙:
- 장중 시세가 필요한 기준값(`pref_spread`, `holding_nav`, `etf_nav`)은 주문과 같은 NH
  브로커 시세(`stock_orders.book`, `namuh.pages`)만 쓴다.
- 입력 시세가 하나라도 없거나 0 이하이면 기준값은 ``None`` 으로 돌려주고(스냅샷·스테일
  폴백 금지), 호출부(실행기)가 그 회차를 쉰다.
- 형제 도구(`common_preferred_spread`, `holding_value`, `spac-hunter`) 조회 실패는
  해당 종류만 건너뛰며 `fixed` 를 막지 않는다.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
from datetime import date
from typing import Any

import httpx

from core.cache import MemoryTTLCache, cached_fetch
from domain.numbers import parse_number
from domain.timeutil import now_kst, today_kst
from repositories.broker_secrets import BrokerError
from services.brokers import namuh, stock_orders
from services.ecosystem import external_tools, live_cards, siblings
from services.ecosystem.fetch import FETCH_ERRORS

logger = logging.getLogger(__name__)

ETF_CURRENT = "/krstock/quote/v1/etfCurrent"
REF_CACHE_TTL = 20
HISTORY_CACHE_TTL = 6 * 3600
HISTORY_WINDOW = 250
SPAC_MAX_AGE_DAYS = 7

_DAY_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})")
_PAIR_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_BROKER_ERRORS = (BrokerError, httpx.HTTPError, ValueError, KeyError, TypeError)
_SIBLING_ERRORS = (*FETCH_ERRORS, TimeoutError)

_ref_cache = MemoryTTLCache("algo.references", REF_CACHE_TTL, evict_expired_after=300)
_history_cache = MemoryTTLCache("algo.history", HISTORY_CACHE_TTL, evict_expired_after=24 * 3600)


def reset() -> None:
    """테스트용 — 모듈 내 기준값·이력 캐시를 비운다."""
    _ref_cache.clear()
    _history_cache.clear()


def _code(ticker: Any) -> str:
    return str(ticker or "").split(".", 1)[0].strip().upper()


def _num(value: Any) -> float | None:
    number = parse_number(value)
    return number if number is not None and math.isfinite(number) else None


def _pos_num(value: Any) -> float | None:
    number = _num(value)
    return number if number is not None and number > 0 else None


def _parse_day(value: Any) -> date | None:
    match = _DAY_RE.match(str(value or "").strip())
    if not match:
        return None
    try:
        return date.fromisoformat(match.group(1))
    except ValueError:
        return None


def _now_iso() -> str:
    return now_kst().isoformat(timespec="seconds")


def _ref_result(
    *,
    value: float | None,
    label: str,
    live: bool,
    pair_role: str | None = None,
    inputs: list[dict[str, Any]] | None = None,
    error: str | None = None,
    as_of: str | None = None,
) -> dict[str, Any]:
    return {
        "value": value,
        "label": label,
        "live": live,
        "pair_role": pair_role,
        "inputs": list(inputs) if inputs is not None else [],
        "error": error,
        "as_of": as_of or _now_iso(),
    }


def _first_output(pages: list[dict[str, Any]], block: str = "Output_0") -> dict[str, Any]:
    for page in pages or []:
        if not isinstance(page, dict):
            continue
        value = page.get(block)
        if isinstance(value, list) and value:
            value = value[0]
        if isinstance(value, dict):
            return value
    return {}


def _traded_role(meta: dict[str, Any] | None) -> str | None:
    if not isinstance(meta, dict):
        return None
    traded = meta.get("traded_role")
    if traded in {"preferred", "common"}:
        return traded
    pair_role = meta.get("pair_role")
    if pair_role == "common":
        return "preferred"
    if pair_role == "preferred":
        return "common"
    return None


def _common_display_name(row: dict[str, Any], fallback: str) -> str:
    if row.get("commonName"):
        return str(row["commonName"]).strip()
    name = str(row.get("name") or "").strip()
    if name:
        return name.split("/", 1)[0].strip() or fallback
    return fallback


def _extract_spac_entry(data: dict[str, Any], code: str) -> dict[str, Any] | None:
    spacs = data.get("spacs") if isinstance(data, dict) else None
    if not isinstance(spacs, list):
        return None
    item = next(
        (row for row in spacs if isinstance(row, dict) and _code(row.get("code")) == code),
        None,
    )
    if item is None:
        return None
    current_val = _pos_num(item.get("currentLiquidationValue"))
    if current_val is not None:
        raw_date = item.get("currentLiquidationValueAsOf") or data.get("valuationDate") or data.get("lastUpdated")
        value = current_val
    else:
        raw_date = data.get("valuationDate") or data.get("lastUpdated")
        value = _pos_num(item.get("liquidationValuePerShare"))
    day = _parse_day(raw_date)
    return {"value": value, "as_of": day.isoformat() if day else None}


def _holding_shares(rows: list[dict[str, Any]]) -> tuple[float | None, float | None]:
    for row in rows:
        total = _num(row.get("holdingTotalShares"))
        adjusted = _num(row.get("holdingAdjustedShares"))
        raw_treasury = row.get("holdingTreasuryShares")
        treasury = _num(raw_treasury)
        if total is not None and total > 0:
            if treasury is None:
                if raw_treasury in (None, ""):
                    if adjusted is not None and 0 < adjusted <= total:
                        treasury = total - adjusted
                    else:
                        treasury = 0.0
                else:
                    return total, None
            return total, treasury
        if adjusted is not None and adjusted > 0:
            return adjusted, 0.0
    return None, None


async def _applicable_pref_spread(code: str) -> dict[str, Any] | None:
    try:
        _, config = await external_tools.load_spread_pairs()
    except _SIBLING_ERRORS as exc:
        logger.info("algo_references pref_spread unavailable (%s): %s", code, exc)
        return None
    if not isinstance(config, list):
        return None
    matches: list[dict[str, Any]] = []
    for row in config:
        if not isinstance(row, dict):
            continue
        pair_id = str(row.get("id") or "").strip()
        common_code = _code(row.get("commonTicker"))
        pref_code = _code(row.get("preferredTicker"))
        if not pair_id or not common_code or not pref_code:
            continue
        if code == pref_code:
            matches.append({
                "pair_id": pair_id,
                "pair_role": "common",
                "pair_code": common_code,
                "pair_name": _common_display_name(row, common_code),
                "traded_role": "preferred",
            })
        elif code == common_code:
            pref_name = str(row.get("preferredName") or row.get("name") or pref_code).strip()
            matches.append({
                "pair_id": pair_id,
                "pair_role": "preferred",
                "pair_code": pref_code,
                "pair_name": pref_name,
                "traded_role": "common",
            })
    if not matches:
        return None
    primary = dict(matches[0])
    if len(matches) > 1:
        primary["alternatives"] = matches[1:]
    return primary


async def _applicable_holding_nav(code: str) -> dict[str, Any] | None:
    try:
        config = await live_cards.holding_config()
    except _SIBLING_ERRORS as exc:
        logger.info("algo_references holding_nav unavailable (%s): %s", code, exc)
        return None
    if not isinstance(config, list):
        return None
    rows = [row for row in config if isinstance(row, dict) and _code(row.get("holdingTicker")) == code]
    if not rows:
        return None
    pair_id = str(rows[0].get("id") or "").strip()
    total_shares, treasury_shares = _holding_shares(rows)
    subsidiaries: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        for sub in row.get("subsidiaries") or []:
            if not isinstance(sub, dict):
                continue
            sub_code = _code(sub.get("ticker") or sub.get("code"))
            if not sub_code or sub_code in seen:
                continue
            seen.add(sub_code)
            raw_shares = sub.get("sharesHeld") if "sharesHeld" in sub else sub.get("shares")
            subsidiaries.append({
                "code": sub_code,
                "name": str(sub.get("name") or sub_code).strip(),
                "shares": _num(raw_shares),
            })
    if not subsidiaries:
        return None
    meta: dict[str, Any] = {
        "pair_id": pair_id,
        "total_shares": total_shares,
        "treasury_shares": treasury_shares,
        "subsidiaries": subsidiaries,
    }
    if len(rows) > 1:
        merged_ids = [str(row.get("id")).strip() for row in rows if row.get("id")]
        meta["merged_pair_ids"] = merged_ids
        meta["note"] = f"{len(rows)}개 지주사 구성 항목의 자회사를 중복 없이 합쳤습니다."
        logger.info("algo_references merged %d holding_nav rows for %s: %s", len(rows), code, merged_ids)
    return meta


async def _applicable_spac(code: str) -> dict[str, Any] | None:
    try:
        data = await external_tools.fetch_spac_data()
    except _SIBLING_ERRORS as exc:
        logger.info("algo_references spac_liquidation unavailable (%s): %s", code, exc)
        return None
    return _extract_spac_entry(data, code)


async def _applicable_etf(user: str, account_id: str, code: str) -> dict[str, Any] | None:
    try:
        snapshot = await stock_orders.book(user, account_id, code)
    except _BROKER_ERRORS as exc:
        logger.info("algo_references etf_nav check failed (%s): %s", code, exc)
        return None
    if isinstance(snapshot, dict) and snapshot.get("etf"):
        return {}
    return None


async def applicable(user: str, account_id: str, code: str) -> dict[str, dict[str, Any]]:
    """종목에 적용 가능한 가격 한도 종류별 메타를 돌려준다. `fixed` 는 항상 포함한다."""
    norm_code = _code(code)
    result: dict[str, dict[str, Any]] = {"fixed": {}}
    if not norm_code:
        return result
    pref_meta, holding_meta, spac_meta, etf_meta = await asyncio.gather(
        _applicable_pref_spread(norm_code),
        _applicable_holding_nav(norm_code),
        _applicable_spac(norm_code),
        _applicable_etf(user, account_id, norm_code),
    )
    if pref_meta is not None:
        result["pref_spread"] = pref_meta
    if holding_meta is not None:
        result["holding_nav"] = holding_meta
    if spac_meta is not None:
        result["spac_liquidation"] = spac_meta
    if etf_meta is not None:
        result["etf_nav"] = etf_meta
    return result


async def _ref_pref_spread(user: str, account_id: str, meta: dict[str, Any]) -> dict[str, Any]:
    pair_code = _code(meta.get("pair_code"))
    pair_role = meta.get("pair_role")
    pair_name = str(meta.get("pair_name") or pair_code or "짝 종목").strip()
    label = f"{pair_name} 현재가"
    if not pair_code:
        return _ref_result(value=None, label=label, live=False, pair_role=pair_role,
                           error="짝 종목 코드가 없습니다.")
    try:
        snapshot = await stock_orders.book(user, account_id, pair_code)
    except BrokerError as exc:
        return _ref_result(value=None, label=label, live=False, pair_role=pair_role,
                           error=f"{pair_name} 현재가 조회 실패: {exc}")
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        return _ref_result(value=None, label=label, live=False, pair_role=pair_role,
                           error=f"{pair_name} 현재가를 조회하지 못했습니다.")
    price = _pos_num(snapshot.get("price")) if isinstance(snapshot, dict) else None
    if price is None:
        return _ref_result(value=None, label=label, live=False, pair_role=pair_role,
                           error=f"{pair_name}({pair_code}) 현재가가 유효하지 않습니다.")
    return _ref_result(
        value=price,
        label=label,
        live=True,
        pair_role=pair_role,
        inputs=[{"code": pair_code, "name": pair_name, "price": price, "role": pair_role}],
    )


async def _ref_holding_nav(user: str, account_id: str, meta: dict[str, Any]) -> dict[str, Any]:
    label = "주당 지분가치"
    total = _num(meta.get("total_shares"))
    treasury = _num(meta.get("treasury_shares"))
    if total is None or total <= 0:
        return _ref_result(value=None, label=label, live=False, error="지주사 발행주식수 정보가 없습니다.")
    if treasury is None or treasury < 0:
        return _ref_result(value=None, label=label, live=False, error="지주사 자사주 수량 정보가 올바르지 않습니다.")
    denominator = total - treasury
    if denominator <= 0:
        return _ref_result(value=None, label=label, live=False, error="지주사 유통주식수(발행−자사주)가 0 이하입니다.")
    subs = meta.get("subsidiaries")
    if not isinstance(subs, list) or not subs:
        return _ref_result(value=None, label=label, live=False, error="상장 자회사 정보가 없습니다.")

    async def load_sub(sub: Any) -> tuple[dict[str, Any], str | None]:
        if not isinstance(sub, dict):
            return {"code": "", "name": "자회사", "price": None, "shares": None, "value": None}, "자회사"
        sub_code = _code(sub.get("code") or sub.get("ticker"))
        sub_name = str(sub.get("name") or sub_code or "자회사").strip()
        raw_shares = sub.get("shares") if "shares" in sub else sub.get("sharesHeld")
        shares = _pos_num(raw_shares)
        display = f"{sub_name}({sub_code})" if sub_code and sub_name != sub_code else sub_name
        if not sub_code or shares is None:
            return {"code": sub_code, "name": sub_name, "price": None, "shares": shares, "value": None}, display
        try:
            snapshot = await stock_orders.book(user, account_id, sub_code)
        except _BROKER_ERRORS:
            return {"code": sub_code, "name": sub_name, "price": None, "shares": shares, "value": None}, display
        price = _pos_num(snapshot.get("price")) if isinstance(snapshot, dict) else None
        if price is None:
            return {"code": sub_code, "name": sub_name, "price": None, "shares": shares, "value": None}, display
        return {
            "code": sub_code,
            "name": sub_name,
            "price": price,
            "shares": shares,
            "value": price * shares,
        }, None

    results = await asyncio.gather(*(load_sub(sub) for sub in subs))
    inputs = [entry for entry, _ in results]
    missing = [name for _, name in results if name is not None]
    if missing:
        return _ref_result(
            value=None,
            label=label,
            live=False,
            inputs=inputs,
            error=f"자회사 장중 시세를 확인하지 못했습니다: {', '.join(missing)}",
        )
    total_value = math.fsum(item["value"] for item in inputs)
    nav = total_value / denominator
    if not math.isfinite(nav) or nav <= 0:
        return _ref_result(value=None, label=label, live=False, inputs=inputs,
                           error="주당 지분가치를 계산할 수 없습니다.")
    return _ref_result(value=nav, label=label, live=True, inputs=inputs)


async def _ref_spac_liquidation(code: str, meta: dict[str, Any]) -> dict[str, Any]:
    label = "스팩 해산가치"
    if "value" in meta or "as_of" in meta:
        raw_value = meta.get("value")
        raw_as_of = meta.get("as_of")
    else:
        entry = await _applicable_spac(code)
        if entry is None:
            return _ref_result(value=None, label=label, live=False,
                               error="SPAC Hunter에서 종목 해산가치를 찾지 못했습니다.")
        raw_value = entry.get("value")
        raw_as_of = entry.get("as_of")

    value = _pos_num(raw_value)
    as_of_day = _parse_day(raw_as_of)
    if value is None:
        return _ref_result(value=None, label=label, live=False,
                           error="스팩 해산가치를 확인할 수 없습니다.")
    if as_of_day is None:
        return _ref_result(
            value=None,
            label=label,
            live=False,
            inputs=[{"value": value, "as_of": raw_as_of}],
            error="스팩 해산가치 기준일을 확인할 수 없습니다.",
        )
    age_days = (today_kst() - as_of_day).days
    if age_days > SPAC_MAX_AGE_DAYS:
        return _ref_result(
            value=None,
            label=label,
            live=False,
            inputs=[{"value": value, "as_of": as_of_day.isoformat(), "age_days": age_days}],
            error=f"스팩 해산가치 기준일({as_of_day.isoformat()})이 {SPAC_MAX_AGE_DAYS}일을 넘었습니다.",
            as_of=as_of_day.isoformat(),
        )
    return _ref_result(
        value=value,
        label=label,
        live=True,
        inputs=[{"value": value, "as_of": as_of_day.isoformat(), "age_days": max(0, age_days)}],
        as_of=as_of_day.isoformat(),
    )


async def _ref_etf_nav(user: str, account_id: str, code: str) -> dict[str, Any]:
    label = "ETF 장중 NAV"
    try:
        target = await stock_orders.link(user, account_id)
        pages = await namuh.pages(
            user,
            target["credential_id"],
            ETF_CURRENT,
            {"iem_cd": code},
            target["environment"],
        )
    except BrokerError as exc:
        return _ref_result(value=None, label=label, live=False, error=f"ETF NAV 조회 실패: {exc}")
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        return _ref_result(value=None, label=label, live=False, error="ETF NAV를 조회하지 못했습니다.")

    raw = _first_output(pages)
    if not raw:
        return _ref_result(value=None, label=label, live=False, error="ETF 현재가 응답이 비어 있습니다.")

    nav = _pos_num(raw.get("itmt_last_nav"))
    dprt = _num(raw.get("dprt"))
    stck_prpr = _pos_num(raw.get("stck_prpr"))
    entry = {"code": code, "itmt_last_nav": nav, "dprt": dprt, "stck_prpr": stck_prpr}
    if nav is None:
        return _ref_result(
            value=None,
            label=label,
            live=False,
            inputs=[entry],
            error="ETF 장중 NAV 값이 유효하지 않습니다.",
        )
    return _ref_result(value=nav, label=label, live=True, inputs=[entry])


async def reference(user: str, account_id: str, code: str, kind: str, meta: dict[str, Any]) -> dict[str, Any]:
    """가격 한도 종류의 현재 기준값(V)을 조회한다. 성공 결과만 (account_id, code, kind)별 20초 캐시."""
    norm_code = _code(code)
    meta = meta if isinstance(meta, dict) else {}
    if kind == "fixed":
        return _ref_result(value=None, label="고정 가격", live=True)

    key = f"{account_id}:{norm_code}:{kind}"

    async def load() -> dict[str, Any]:
        if kind == "pref_spread":
            return await _ref_pref_spread(user, account_id, meta)
        if kind == "holding_nav":
            return await _ref_holding_nav(user, account_id, meta)
        if kind == "spac_liquidation":
            return await _ref_spac_liquidation(norm_code, meta)
        if kind == "etf_nav":
            return await _ref_etf_nav(user, account_id, norm_code)
        return _ref_result(value=None, label=str(kind), live=False,
                           error=f"지원하지 않는 기준값 종류입니다: {kind}")

    return await cached_fetch(
        _ref_cache,
        key,
        load,
        stale_ttl=None,
        is_valid=lambda result: isinstance(result, dict) and result.get("error") is None,
    )


def _percentile(sorted_values: list[float], pct: float) -> float:
    n = len(sorted_values)
    if n == 1:
        return sorted_values[0]
    pos = (pct / 100.0) * (n - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return sorted_values[lo]
    return sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * (pos - lo)


def _percentile_rank(values: list[float], current: float) -> int:
    count = sum(1 for v in values if v <= current)
    rank = math.floor(count / len(values) * 100.0 + 0.5)
    return max(0, min(100, rank))


def _band_default_param(kind: str, meta: dict[str, Any], side: str, p20: float, p80: float) -> float | None:
    if side not in {"buy", "sell"}:
        return None
    if kind == "pref_spread":
        role = _traded_role(meta)
        if role == "preferred":
            return p80 if side == "buy" else p20
        if role == "common":
            return p20 if side == "buy" else p80
        return None
    if kind == "holding_nav":
        return p20 if side == "buy" else p80
    return None


async def band(kind: str, meta: dict[str, Any], side: str, current: float | None = None) -> dict[str, Any] | None:
    """`pref_spread`·`holding_nav`의 최근 250거래일 과거 분포와 기본 파라미터."""
    tool_map = {
        "pref_spread": ("common_preferred_spread", "괴리율"),
        "holding_nav": ("holding_value", "지분가치 대비 가격"),
    }
    if kind not in tool_map or not isinstance(meta, dict):
        return None
    pair_id = str(meta.get("pair_id") or "").strip()
    if not pair_id or not _PAIR_ID_RE.fullmatch(pair_id):
        return None
    tool_id, metric = tool_map[kind]
    try:
        url = f"{siblings.base_url(tool_id)}/data/history/{pair_id}.json"
        payload = await cached_fetch(
            _history_cache,
            f"{tool_id}:{pair_id}",
            lambda: external_tools._get_json(url),
            stale_ttl=None,
            is_valid=lambda data: isinstance(data, dict),
        )
    except _SIBLING_ERRORS as exc:
        logger.info("algo_references history unavailable (%s/%s): %s", tool_id, pair_id, exc)
        return None
    if not isinstance(payload, dict):
        return None

    values: list[float] = []
    if kind == "pref_spread":
        raw_series = payload.get("spread")
        if not isinstance(raw_series, list):
            return None
        for item in raw_series:
            number = _num(item)
            if number is not None:
                values.append(number)
    else:
        raw_series = payload.get("ratio")
        if not isinstance(raw_series, list):
            return None
        for item in raw_series:
            ratio = _pos_num(item)
            if ratio is not None:
                converted = 10000.0 / ratio
                if math.isfinite(converted):
                    values.append(converted)

    values = values[-HISTORY_WINDOW:]
    if not values:
        return None

    ordered = sorted(values)
    low = round(ordered[0], 2)
    p20 = round(_percentile(ordered, 20), 2)
    p50 = round(_percentile(ordered, 50), 2)
    p80 = round(_percentile(ordered, 80), 2)
    high = round(ordered[-1], 2)

    cur_num = _num(current)
    cur_val = cur_num if cur_num is not None else values[-1]
    return {
        "metric": metric,
        "unit": "%",
        "low": low,
        "p20": p20,
        "p50": p50,
        "p80": p80,
        "high": high,
        "current": round(cur_val, 2),
        "current_pct": _percentile_rank(values, cur_val),
        "days": len(values),
        "default_param": _band_default_param(kind, meta, side, p20, p80),
    }


def live_metric(
    kind: str,
    meta: dict[str, Any],
    price: float | None,
    reference_value: float | None,
) -> float | None:
    """현재가와 기준값으로 밴드 지표의 실시간 값을 계산한다."""
    live_price = _pos_num(price)
    ref = _pos_num(reference_value)
    if live_price is None or ref is None:
        return None
    if kind == "pref_spread":
        role = _traded_role(meta)
        if role == "preferred":
            common, preferred = ref, live_price
        elif role == "common":
            common, preferred = live_price, ref
        else:
            return None
        value = (common - preferred) / common * 100.0
        return value if math.isfinite(value) else None
    if kind == "holding_nav":
        value = live_price / ref * 100.0
        return value if math.isfinite(value) else None
    return None


def default_param(
    kind: str,
    side: str,
    *,
    price: float | None,
    band: dict[str, Any] | None,
) -> float | None:
    """가격 한도 종류·매매 방향별 기본 파라미터."""
    if kind == "fixed":
        return _pos_num(price)
    if kind in {"pref_spread", "holding_nav"}:
        return _num(band.get("default_param")) if isinstance(band, dict) else None
    if kind == "spac_liquidation":
        return 100.0
    if kind == "etf_nav":
        if side == "buy":
            return 0.3
        if side == "sell":
            return -0.3
        return None
    return None
