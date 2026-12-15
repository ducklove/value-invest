"""과거 자료(기간 보고서·손익 분해)의 종목명을 포트폴리오에 보이는 이름으로 맞춘다.

스냅샷·저장 보고서는 만든 시점의 이름(또는 코드 그대로)을 담고 있다. 보유 화면과 같은
이름으로 읽히도록 다음 순서로 고른다.

1. 지금 포트폴리오에 있는 이름(사용자가 고친 이름 포함).
2. 정리한 종목은 체결 원장·증권사 주문·실현손익·선물 롤오버의 가장 최근 이름.
3. 만기로 사라진 선물은 같은 기초자산의 다른 월물 이름에서 월물만 바꿔 만든다.

어디에도 없으면 기존 값을 그대로 둔다.
"""

from __future__ import annotations

import re
from typing import Any

from repositories import portfolio as portfolio_repo

# KRX 선물 표준코드: K + 상품 3자리 + 연도(0~9 → 202x) + 월(1~9, A~C) + 000.
_FUTURES_CODE = re.compile(r"^KRFUT_(K[0-9A-Z]{3})([0-9])([1-9ABC])000$")
_FUTURES_NAME = re.compile(r"^(.*\S)\s+F\s+\d{6}$")
_MONTH_CODES = {**{str(m): m for m in range(1, 10)}, "A": 10, "B": 11, "C": 12}


def _futures_name(code: str, names: dict[str, str]) -> str | None:
    match = _FUTURES_CODE.match(code)
    if not match:
        return None
    product, year, month = match.groups()
    for other, name in names.items():
        other_match = _FUTURES_CODE.match(other)
        base = _FUTURES_NAME.match(name) if other_match and other_match.group(1) == product else None
        if base:
            return f"{base.group(1)} F 202{year}{_MONTH_CODES[month]:02d}"
    return None


def resolve(codes: set[str], current: dict[str, str], history: dict[str, str]) -> dict[str, str]:
    """코드 → 표시명. 찾지 못한 코드는 결과에 없다."""
    known = {**history, **current}
    out: dict[str, str] = {}
    for code in codes:
        name = known.get(code) or _futures_name(code, known)
        if name:
            out[code] = name
    return out


def _codes(obj: Any, found: set[str]) -> set[str]:
    if isinstance(obj, dict):
        if "stock_code" in obj and "stock_name" in obj and obj["stock_code"]:
            found.add(str(obj["stock_code"]))
        for value in obj.values():
            _codes(value, found)
    elif isinstance(obj, list):
        for value in obj:
            _codes(value, found)
    return found


def relabel(obj: Any, names: dict[str, str]) -> Any:
    """``stock_code``·``stock_name`` 을 함께 가진 모든 dict 의 이름을 바꾼다(제자리 수정)."""
    if isinstance(obj, dict):
        code = obj.get("stock_code")
        if "stock_name" in obj and code and str(code) in names:
            obj["stock_name"] = names[str(code)]
        for value in obj.values():
            relabel(value, names)
    elif isinstance(obj, list):
        for value in obj:
            relabel(value, names)
    return obj


async def apply_portfolio_names(google_sub: str, obj: Any) -> Any:
    codes = _codes(obj, set())
    if not codes:
        return obj
    current, history = await portfolio_repo.get_known_stock_names(google_sub)
    return relabel(obj, resolve(codes, current, history))
