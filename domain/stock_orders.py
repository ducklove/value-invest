"""국내주식 주문의 순수 규칙: 호가단위, 주문 가능 시간, 호가창 정규화, 체결 통보 해석.

NH 나무 OpenAPI 국내주식(`krstock`) 명세 기준. 거래소는 KRX만 사용한다(NXT·SOR 미지원).
"""

import math
import re
from datetime import datetime, time

from domain.timeutil import KST

SIDES = ("buy", "sell")
ORDER_TYPES = ("limit", "market")
PRICE_TYPE_CODE = {"limit": "01", "market": "05"}  # 01 보통가(지정가), 05 시장가
# NH 공통 매매구분: 1 매도, 2 매수(선물 주문·체결내역과 같은 체계).
SIDE_FROM_CODE = {"1": "sell", "2": "buy"}
SIDE_LABEL = {"buy": "매수", "sell": "매도"}
# 정규장 호가 접수: 장전 동시호가(08:30~09:00) · 접속매매 · 장마감 동시호가(15:20~15:30).
SESSION_OPEN = time(8, 30)
SESSION_CLOSE = time(15, 30)
BOOK_LEVELS = 10
STOCK_CODE = re.compile(r"[0-9][0-9A-Z]{5}")
# 실시간 호가(ob)의 단계별 필드 접두사. 1단계는 접두사가 없다.
_WS_LEVEL_PREFIX = ["", "P_", "S_", "S4_", "S5_", "S6_", "S7_", "S8_", "S9_", "S10_"]


def tick_size(price: float, *, etf: bool = False) -> int:
    """KRX 호가가격단위(2023-01-25 시행). ETF·ETN은 2,000원 이상 5원."""
    if price < 2000:
        return 1
    if etf:
        return 5
    for limit, tick in ((5000, 5), (20000, 10), (50000, 50), (200000, 100), (500000, 500)):
        if price < limit:
            return tick
    return 1000


def on_tick(price: float, *, etf: bool = False) -> bool:
    return price > 0 and float(price).is_integer() and int(price) % tick_size(price, etf=etf) == 0


def session_error(now: datetime, *, trading_day: bool) -> str | None:
    now = now.astimezone(KST)
    if not trading_day:
        return "오늘은 KRX 휴장일입니다."
    if not SESSION_OPEN <= now.time() < SESSION_CLOSE:
        return f"정규장 주문 접수 시간({SESSION_OPEN:%H:%M}~{SESSION_CLOSE:%H:%M})에만 주문할 수 있습니다."
    return None


def _number(value) -> float | None:
    try:
        result = float(str(value).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _level(price, size) -> list[float] | None:
    price, size = _number(price), _number(size)
    if not price or price <= 0:
        return None
    return [price, max(0.0, size or 0.0)]


def _sorted_book(asks: list, bids: list) -> tuple[list, list]:
    # 단계 이름과 무관하게 가격으로 정렬한다: 매도는 낮은 가격부터, 매수는 높은 가격부터.
    asks = sorted((level for level in asks if level), key=lambda level: level[0])[:BOOK_LEVELS]
    bids = sorted((level for level in bids if level), key=lambda level: -level[0])[:BOOK_LEVELS]
    return asks, bids


def book_from_rest(raw: dict, code: str) -> dict:
    """`/krstock/quote/v1/currentPrice` Output_0 → 호가창. 가격 제한·종목 구분을 함께 담는다."""
    asks, bids = _sorted_book([_level(raw.get(f"askp{i}"), raw.get(f"askp_rsqn{i}")) for i in range(1, 11)],
                              [_level(raw.get(f"bidp{i}"), raw.get(f"bidp_rsqn{i}")) for i in range(1, 11)])
    group = str(raw.get("scrt_grp_isnm") or "").strip()
    return {"code": code, "name": str(raw.get("iem_nm") or "").strip() or None,
            "price": _number(raw.get("stck_prpr")), "previous_close": _number(raw.get("stck_prdy_clpr")),
            "upper": _number(raw.get("stck_mxpr")), "lower": _number(raw.get("stck_llam")),
            "asks": asks, "bids": bids,
            "total_ask": _number(raw.get("total_askp_rsqn")), "total_bid": _number(raw.get("total_bidp_rsqn")),
            "etf": group in {"ETF", "ETN"}, "group": group or None,
            "market_status": str(raw.get("market_status") or "").strip() or None,
            "book_time": _clock(raw.get("hoga_bsop_hour")), "source": "rest"}


def book_from_ws(body: dict) -> dict | None:
    """실시간 호가 `ob`(KRX) 본문 → 호가창 변경분. 종목코드가 없으면 버린다."""
    code = str(body.get("code") or "").strip()
    if not STOCK_CODE.fullmatch(code):
        return None
    asks, bids = _sorted_book([_level(body.get(f"{p}offer"), body.get(f"{p}offerrem")) for p in _WS_LEVEL_PREFIX],
                              [_level(body.get(f"{p}bid"), body.get(f"{p}bidrem")) for p in _WS_LEVEL_PREFIX])
    if not asks and not bids:
        return None
    return {"code": code, "asks": asks, "bids": bids,
            "total_ask": _number(body.get("T_offerrem")), "total_bid": _number(body.get("T_bidrem")),
            "book_time": _clock(body.get("hotime")), "source": "ws"}


def _clock(value) -> str | None:
    digits = re.sub(r"\D", "", str(value or ""))
    if len(digits) < 6:
        return None
    hh, mm, ss = digits[:2], digits[2:4], digits[4:6]
    return f"{hh}:{mm}:{ss}" if int(hh) < 24 and int(mm) < 60 and int(ss) < 60 else None


def _side(value) -> str | None:
    text = str(value or "").strip()
    if text in SIDE_FROM_CODE:
        return SIDE_FROM_CODE[text]
    if "매도" in text:
        return "sell"
    if "매수" in text:
        return "buy"
    return None


def stock_code(value) -> str:
    """통보·체결내역의 종목코드(A005930, KAC96C000 등)를 보유 코드 형식에 맞춘다."""
    code = str(value or "").strip().upper()
    if len(code) == 7 and code.startswith("A") and STOCK_CODE.fullmatch(code[1:]):
        return code[1:]
    return code


def fill_from_notice(body: dict) -> dict | None:
    """체결통보(d2·dv) 본문 → 체결 알림. 체결 수량·가격이 없으면(접수·거부·확인 통보) None.

    필드 의미는 명세(국내주식 실시간체결통보)의 이름만 확인했다. 매도·매수 코드는 NH 공통 체계(1·2)로
    읽고, 다른 값이면 방향을 비워 둔다(추측해서 표시하지 않는다).
    """
    quantity, price = _number(body.get("concgty")), _number(body.get("concprc"))
    if not quantity or quantity <= 0 or not price or price <= 0:
        return None
    code = stock_code(body.get("issuecd"))
    if not code:
        return None
    name = str(body.get("issue_nm") or body.get("issuename") or "").strip() or None
    order_no = re.sub(r"\D", "", str(body.get("orderno") or "")).lstrip("0") or None
    return {"code": code, "name": name, "side": _side(body.get("slbygb")), "quantity": quantity, "price": price,
            "time": _clock(body.get("conctime")), "order_no": order_no}


def order_amount(quantity: int, price: float | None, book: dict, side: str) -> float | None:
    """주문 금액 추정. 시장가 매수는 상한가, 시장가 매도는 현재가로 계산한다."""
    if price is None:
        price = book.get("upper") if side == "buy" else book.get("price")
    return quantity * price if price else None


def price_error(price: float, book: dict) -> str | None:
    upper, lower = book.get("upper"), book.get("lower")
    if upper and price > upper:
        return f"주문가격이 상한가({upper:,.0f}원)보다 높습니다."
    if lower and price < lower:
        return f"주문가격이 하한가({lower:,.0f}원)보다 낮습니다."
    if not on_tick(price, etf=bool(book.get("etf"))):
        return f"호가단위({tick_size(price, etf=bool(book.get('etf'))):,}원)에 맞지 않는 가격입니다."
    return None
