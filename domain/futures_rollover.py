"""주식선물 롤오버 규칙. 월물·스프레드 매칭, 주문 방향, 가격 검증, 결과 요약 — 외부 호출 없음.

스프레드 가격은 KRX 관례대로 원월물 − 근월물이다. 스프레드 매수 = 원월물 매수 + 근월물 매도,
스프레드 매도 = 원월물 매도 + 근월물 매수. 매도 포지션 롤오버는 스프레드 매도, 매수 포지션은
스프레드 매수다(운영 시세 2026-12-08: 두산 F 202701 623,000 − 202612 621,000 = SP 2,000).
"""

import re
from collections import Counter
from datetime import datetime, time

RECORD = 97
MONTH = re.compile(r"\bF\s+(20\d{2}(?:0[1-9]|1[0-2]))\b")
SPREAD_MONTHS = re.compile(r"\bSP\s+(\d{2}(?:0[1-9]|1[0-2]))-(\d{2}(?:0[1-9]|1[0-2]))\b")
MULTIPLIER = re.compile(r"\(\s*([0-9]+(?:\.[0-9]+)?)\s*\)\s*$")
CODE = re.compile(r"K[0-9A-Z]{8}")
UNDERLYING = re.compile(r"[0-9][0-9A-Z]{5}")
# 현재가(스프레드는 두 월물 호가로 계산한 이론 스프레드) 대비 허용 폭. 오타 방지용이다.
PRICE_BAND = 0.03
SESSION_OPEN = time(9, 0)
# 15:35부터 종가 단일가라 IOC를 낼 수 없다. 최종거래일 근월물은 15:20에 끝난다.
SESSION_CLOSE = time(15, 35)
LAST_DAY_CLOSE = time(15, 10)
SIDE_CODE = {"sell": "1", "buy": "2"}
STATUS_LABELS = {
    "working": "체결 대기", "done": "완료", "partial": "일부 완료", "imbalanced": "차월물 부족",
    "no_fill": "체결 없음", "failed": "거절", "needs_check": "확인 필요",
}


def parse_master(raw: bytes, *, spread: bool) -> list[dict]:
    """NH 주식선물(m_stkfut)·스프레드(m_stkfutsp) 마스터. 97바이트 CP949 고정 길이 레코드."""
    if not raw or len(raw) > 2_000_000 or len(raw) % RECORD:
        raise ValueError("NH 주식선물 마스터 길이가 명세와 다릅니다.")
    rows, seen = [], set()
    for offset in range(0, len(raw), RECORD):
        record = raw[offset:offset + RECORD]
        code = record[:9].decode("ascii").strip()
        if record[-1:] != b"\n" or not CODE.fullmatch(code) or code in seen:
            raise ValueError("NH 주식선물 마스터 형식 오류")
        seen.add(code)
        name = record[9:39].decode("cp949", errors="replace").rstrip()
        underlying = record[69:75].decode("ascii", errors="replace").strip()
        multiplier = MULTIPLIER.search(name)
        months = (SPREAD_MONTHS if spread else MONTH).search(name)
        # 지수·ETF 등 형식이 다른 소수 행(K1·K4)은 롤오버 대상이 아니므로 건너뛴다.
        if not multiplier or not months or not UNDERLYING.fullmatch(underlying):
            continue
        row = {"code": code, "name": name, "underlying": underlying,
               "underlying_name": record[75:95].decode("cp949", errors="replace").strip(),
               "multiplier": float(multiplier[1])}
        if spread:
            row.update(near_month="20" + months[1], far_month="20" + months[2])
        else:
            row["month"] = months[1]
        rows.append(row)
    return rows


def display_name(name: str) -> str:
    return re.sub(r"\s+", " ", MULTIPLIER.sub("", name)).strip()


def targets(futures: list[dict], near_code: str) -> list[dict]:
    """같은 기초자산·거래승수의 이후 결제월. 같은 결제월이 둘 이상(권리조정)이면 제외한다."""
    near = next((row for row in futures if row["code"] == near_code), None)
    if not near:
        return []
    later = [row for row in futures if row["underlying"] == near["underlying"] and row["month"] > near["month"]]
    counts = Counter((row["month"], row["multiplier"]) for row in later)
    return sorted((row for row in later if row["multiplier"] == near["multiplier"]
                   and counts[(row["month"], row["multiplier"])] == 1), key=lambda row: row["month"])


def pair(futures: list[dict], near_code: str, far_code: str) -> tuple[dict, dict]:
    near = next((row for row in futures if row["code"] == near_code), None)
    if not near:
        raise ValueError("주식선물 종목마스터에 없는 계약입니다. 지수선물·옵션은 롤오버하지 않습니다.")
    far = next((row for row in targets(futures, near_code) if row["code"] == far_code), None)
    if not far:
        raise ValueError("같은 기초자산·거래단위의 이후 결제월 계약만 선택할 수 있습니다.")
    return near, far


def spread_code(spreads: list[dict], near: dict, far: dict) -> str | None:
    matches = [row["code"] for row in spreads if row["underlying"] == near["underlying"]
               and row["near_month"] == near["month"] and row["far_month"] == far["month"]
               and row["multiplier"] == near["multiplier"]]
    return matches[0] if len(matches) == 1 else None


def sides(position_side: str) -> dict:
    if position_side == "short":
        return {"close": "buy", "open": "sell", "spread": "sell"}
    if position_side == "long":
        return {"close": "sell", "open": "buy", "spread": "buy"}
    raise ValueError("포지션 방향을 확인할 수 없습니다.")


def _number(raw) -> float | None:
    try:
        value = float(str(raw).replace(",", ""))
    except (TypeError, ValueError):
        return None
    return value if value == value and abs(value) != float("inf") else None


def normalize_quote(raw: dict, code: str) -> dict:
    """NH 주간 시세 응답. 시세 코드는 선두 K가 빠진 8자리다. 잔량 0인 호가는 없는 호가로 본다."""
    if str(raw.get("iem_cd", "")).strip().removeprefix("K") != code.removeprefix("K"):
        raise ValueError("시세 응답의 종목코드가 요청과 다릅니다.")
    values = {key: _number(raw.get(key)) for key in (
        "prpr", "bidp1", "askp1", "bidp_rsqn1", "askp_rsqn1", "mxpr", "llam", "dynmc_uplmtprc", "dynmc_lwlmtprc")}
    if values["mxpr"] is None or values["llam"] is None or values["prpr"] is None:
        raise ValueError("시세의 현재가·가격제한폭을 확인할 수 없습니다.")
    upper, lower = values["mxpr"], values["llam"]
    if raw.get("dynmc_prc_lmt_yn") == "Y" and values["dynmc_uplmtprc"] is not None and values["dynmc_lwlmtprc"] is not None:
        upper, lower = min(upper, values["dynmc_uplmtprc"]), max(lower, values["dynmc_lwlmtprc"])
    bid_size, ask_size = int(values["bidp_rsqn1"] or 0), int(values["askp_rsqn1"] or 0)
    expiry = str(raw.get("last_tr_date", "")).strip()
    return {
        "code": code, "name": display_name(str(raw.get("iem_nm", "")).strip()) or code, "price": values["prpr"],
        "bid": values["bidp1"] if bid_size > 0 else None, "ask": values["askp1"] if ask_size > 0 else None,
        "bid_size": bid_size, "ask_size": ask_size, "upper": upper, "lower": lower,
        "last_trade_date": f"{expiry[:4]}-{expiry[4:6]}-{expiry[6:]}" if re.fullmatch(r"\d{8}", expiry) else None,
        "continuous": str(raw.get("cncc_cls_code", "")).strip() == "0",
        "quoted_at": str(raw.get("bsop_hour", "")).strip() or None,
    }


def _mid(quote: dict) -> float:
    if quote["bid"] is not None and quote["ask"] is not None:
        return (quote["bid"] + quote["ask"]) / 2
    return quote["price"]


def implied_spread(near: dict, far: dict) -> float:
    """두 월물 호가 중간값으로 계산한 스프레드(원월물 − 근월물). 스프레드 주문가 검증 기준이다."""
    return _mid(far) - _mid(near)


def suggestions(position_side: str, near: dict, far: dict, spread: dict | None) -> dict:
    """바로 체결될 가격(상대 최우선 호가)으로 두 방식의 롤 스프레드를 비교한다.

    매도 포지션은 스프레드(원월물 − 근월물)가 높을수록, 매수 포지션은 낮을수록 유리하다.
    """
    short = position_side == "short"
    close_price = near["ask"] if short else near["bid"]
    open_price = far["bid"] if short else far["ask"]
    legs = {"close_price": close_price, "open_price": open_price,
            "spread": open_price - close_price if close_price is not None and open_price is not None else None,
            "depth": min(near["ask_size"] if short else near["bid_size"], far["bid_size"] if short else far["ask_size"])}
    result = {"legs": legs, "spread": None, "implied_spread": implied_spread(near, far), "better": "legs"}
    if spread:
        price = spread["bid"] if short else spread["ask"]
        result["spread"] = {"price": price, "depth": spread["bid_size"] if short else spread["ask_size"]}
        if price is not None and (legs["spread"] is None or (price >= legs["spread"] if short else price <= legs["spread"])):
            result["better"] = "spread"
    return result


def session_error(now: datetime, *, trading_day: bool | None, last_trade_date: str | None) -> str | None:
    if trading_day is None:
        return "거래일 달력이 없는 연도라 주문을 보류합니다."
    if not trading_day:
        return "오늘은 KRX 휴장일입니다."
    close = LAST_DAY_CLOSE if last_trade_date == now.date().isoformat() else SESSION_CLOSE
    if not SESSION_OPEN <= now.time() < close:
        return f"주식선물 접속매매 시간({SESSION_OPEN:%H:%M}~{close:%H:%M})에만 주문할 수 있습니다."
    return None


def price_error(price: float, quote: dict, *, reference: float, band_base: float, label: str) -> str | None:
    if not quote["continuous"]:
        return f"{label} 동시호가·거래정지 중이라 주문하지 않습니다."
    if not quote["lower"] <= price <= quote["upper"]:
        return f"{label} 주문가격이 가격제한 범위({quote['lower']:,.0f}~{quote['upper']:,.0f})를 벗어났습니다."
    if abs(price - reference) > abs(band_base) * PRICE_BAND:
        return f"{label} 주문가격이 기준가({reference:,.0f})에서 {PRICE_BAND:.0%} 이상 벗어났습니다."
    return None


def order_price(value: float):
    """주식선물 호가는 원 단위 정수다. 정수면 정수로 보낸다(공식 SDK 예제와 같은 형식)."""
    return int(value) if float(value).is_integer() else value


def summarize(rollover: dict, orders: list[dict], now: datetime | None = None) -> dict:
    """주문 원장으로 롤오버 결과를 계산한다. 결과를 모르는 주문이 있으면 확인 필요다."""
    def filled(leg):
        return sum(int(order["filled_qty"]) for order in orders if order["leg"] == leg)

    working = sum(max(int(order["quantity"]) - int(order["filled_qty"]), 0) for order in orders
                  if order["state"] == "pending" and order["condition"] == "day" and not order.get("cancel_order_no"))
    unresolved = any(order["state"] in {"sending", "unknown"} or (order["state"] == "pending" and (
        order["condition"] == "ioc" or order.get("cancel_order_no"))) for order in orders)
    if rollover["mode"] == "spread":
        rolled = closed = opened = filled("spread")
    else:
        closed, opened = filled("close"), filled("open")
        rolled = min(closed, opened)
    deficit = max(closed - opened, 0)
    if unresolved:
        status = "needs_check"
    elif working:
        status = "working"
    elif deficit:
        status = "imbalanced"
    elif not orders or all(order["state"] == "rejected" for order in orders):
        status = "failed"
    elif rolled == 0:
        status = "no_fill"
    elif rolled < int(rollover["requested_qty"]):
        status = "partial"
    else:
        status = "done"
    return {"status": status, "status_label": STATUS_LABELS[status], "rolled_qty": rolled, "closed_qty": closed,
            "opened_qty": opened, "deficit_qty": deficit, "working_qty": working}


def today_order_date(now: datetime) -> str:
    return now.strftime("%Y%m%d")
