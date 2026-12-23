"""NH 종합거래내역을 현금 변경 없이 정규화한다. 개인 식별 원문은 저장하지 않는다."""

import hashlib
import json
import re
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from domain.broker_activity import INCOME_KINDS
from domain.broker_activity import stamp as stamp
from domain.timeutil import KST
from repositories.broker_secrets import BrokerError
from services.brokers import namuh
from services.portfolio.currencies import CURRENCY_TO_FX_CODE


def digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def numeric(row: dict, key: str) -> Decimal | None:
    value = row.get(key)
    if value is None or str(value).strip() == "":
        return None
    try:
        if isinstance(value, bool):
            raise ValueError
        number = Decimal(str(value).replace(",", "").strip())
        if not number.is_finite() or abs(number) > Decimal("1e15"):
            raise ValueError
        return number
    except (InvalidOperation, ValueError):
        raise BrokerError("NH 거래내역에 올바르지 않은 금액이 있어 이전 내역을 유지했습니다.") from None


def classify(label: str, net: Decimal | None, interest: Decimal | None) -> str:
    label = re.sub(r"\s+", "", label)
    # 정정·취소는 원거래 연결이 명세에 없어 자동으로 수입/입출금에 더하지 않는다.
    if any(word in label for word in ("취소", "정정", "반환", "환급", "대출", "융자", "상환")):
        return "review"
    if net is not None and net > 0:
        if any(word in label for word in ("배당", "분배금")) and "주식배당" not in label:
            return "dividend"
        if "이자" in label or "예탁금이용료" in label or (interest is not None and interest > 0):
            return "interest"
        if any(word in label for word in ("대여수수료", "대여료수입", "대여료입금")):
            return "other_income"
    if any(word in label for word in ("환전", "외화매입", "외화매도", "RP매", "CMA매", "발행어음매")):
        return "internal"
    if any(word in label for word in ("매수", "매도", "매매", "입고", "출고", "결제")):
        return "trade"
    if net is not None and net < 0 and any(word in label for word in ("수수료", "세금", "소득세", "주민세")):
        return "fee"
    if net and any(word in label for word in ("입금", "출금", "입출금", "이체")):
        return "transfer"
    return "review"


def normalize(row: dict, link: dict) -> dict:
    if not isinstance(row, dict) or row.get("act_no") not in (None, "", link["account_no"]):
        raise BrokerError("NH 거래내역의 계좌를 확인할 수 없습니다.")
    try:
        day = datetime.strptime(str(row["trd_dt"]).strip(), "%Y%m%d").date().isoformat()
    except (KeyError, ValueError, TypeError):
        raise BrokerError("NH 응답의 거래일자가 없거나 올바르지 않아 수입·입출금 내역 가져오기를 보류했습니다.") from None
    try:
        raw_serial = row["trd_sno"]
        if not isinstance(raw_serial, (str, int)) or isinstance(raw_serial, bool):
            raise ValueError
        serial = str(raw_serial).strip()
        if not re.fullmatch(r"[0-9A-Za-z-]{1,40}", serial):
            raise ValueError
    except (KeyError, ValueError, TypeError):
        raise BrokerError("NH 응답의 거래 일련번호가 없거나 올바르지 않아 수입·입출금 내역 가져오기를 보류했습니다.") from None
    currency = str(row.get("cur_cd") or "").strip().upper()
    if not re.fullmatch(r"[A-Z]{3}", currency):
        raise BrokerError("NH 거래내역의 통화를 확인할 수 없습니다.")
    suffix = "dca" if currency == "KRW" else "fc_dca"
    before, after = (numeric(row, "trd_" + part + "_" + suffix) for part in ("bf", "af"))
    net = after - before if before is not None and after is not None else None
    label = " · ".join(dict.fromkeys(str(row.get(key) or "").strip() for key in ("sps_cd_krl_anm", "act_trd_tp_nm"))).strip(" ·")[:200]
    tax, fee, gross, interest = (numeric(row, key) for key in ("tax_sum", "trd_orn_fee", "trd_amt", "int_amt"))
    kind = classify(label, net, interest)
    income = net if kind in INCOME_KINDS else None
    # RP 등 원금과 이자가 함께 입금되면 원금은 수입이 아니다. 명시적인 이자/세금만 사용한다.
    if kind == "interest" and interest and interest > 0:
        income = interest - tax if currency == "KRW" and tax is not None else None
        if income is not None and not 0 <= income <= net:
            income = None
    if kind in INCOME_KINDS and (income is None or income <= 0):
        kind = "review"
        income = None
    # 총액·공제액의 통화/의미를 추정하지 않고 실제 예수금 증감과 맞을 때만 세전 표시.
    verified_gross = gross is not None and tax is not None and fee is not None and net is not None and gross == net + tax + fee
    fx = Decimal(1) if currency == "KRW" else numeric(row, "aly_xcg_rt")
    # NH 환율의 단위가 통화마다 다를 수 있으므로 원화환산은 KRW만 자동 확정한다.
    # 외화 금액은 원통화로 보존하고, 사용자가 거래내역에서 1단위당 환율을 확인한다.
    fx = fx if currency == "KRW" else None
    raw_code = str(row.get("iem_cd") or "").strip()
    code = raw_code[3:9] if re.fullmatch(r"KR7[0-9A-Z]{6}[0-9]{3}", raw_code) else raw_code
    code = code[1:] if re.fullmatch(r"A[0-9A-Z]{6}", code) else code
    if not re.fullmatch(r"[A-Z0-9][A-Z0-9._-]{0,23}", code):
        code = ""
    identity = [link["account_fingerprint"], link["environment"], day, serial.lstrip("0") or "0", currency]
    data = {"date": day, "serial": serial, "currency": currency, "stock_code": code,
            "stock_name": str(row.get("iem_nm") or "")[:80], "description": label,
            "net_amount": float(net) if net is not None else None,
            "income_amount": float(income) if income is not None else None,
            "gross_amount": float(gross) if verified_gross else None,
            "tax_amount": float(tax) if verified_gross else None,
            "fee_amount": float(fee) if verified_gross else None,
            "fx_rate": float(fx) if fx else None, "auto_kind": kind}
    return {**data, "source_key": digest(identity), "source_revision": digest(data)}


# ---------------------------------------------------------------------------
# 배당 전용 가져오기 (2026-10 운영 응답 검증)
#
# 종합거래내역에는 거래 일련번호·거래 전 예수금이 없어 일반 수입·입출금 자동 반영은 계속
# 보류한다. 배당만 아래 두 경로로 가져온다. 현금·NAV 입출금은 변경하지 않는다.
# - 국내: 종합거래내역의 원화 '배당금'/'분배금' 행. 키 = 계좌 지문·처리일·적요·종목·동일 키 순번.
#   금액은 키가 아닌 내용 버전에 두어, 증권사 정정은 중복 대신 '확인 필요'로 전환된다.
# - 해외: 해외주식 일별거래내역(입금, 외화주식). 키 = 계좌 지문·처리일·거래일련번호.

GB_DAILY = "/gbstock/inquiry/v1/dailyTransaction"
# 조회할 내역이 없으면 Output 블록 없이 이 응답코드만 온다(운영 확인).
EMPTY_RESPONSE_CODES = frozenset({"13578"})
# 종합거래내역 한 번 조회 기간(시작~종료 일수 차). 운영 탐사의 365일 단일 조회와 같다.
DOMESTIC_WINDOW_DAYS = 365
# 내용 버전에서 제외하는 파생 값. 조회 범위·종목 마스터에 따라 달라질 수 있다.
VOLATILE_FIELDS = frozenset({"balance_check", "stock_code"})


class ActivityBatch(list):
    """확정 배당 원장 + 거래번호를 만들지 않는 수입 일별 합계."""

    def __init__(self, entries, cash_summaries, start, end):
        super().__init__(entries)
        self.cash_summaries = cash_summaries
        self.start = start.isoformat()
        self.end = end.isoformat()
        # 해외 체결 이력. 해외 거래내역을 조회하지 않은 가져오기는 None(저장된 이력 유지).
        self.stock_trades: list[dict] | None = None


def cash_income_summary(row: dict, link: dict, previous: dict | None) -> dict | None:
    """명시적인 원화 이자·대여료만 검산한다. RP 상환 등 원금 혼합은 제외한다."""
    label = _compact(row.get("sps_cd_krl_anm"))
    labels = {
        "예탁금이용료": "interest", "예수금이자": "interest", "예탁금이자": "interest",
        "이자입금": "interest", "이자지급": "interest",
        "대여수수료": "other_income", "대여수수료입금": "other_income",
        "대여료입금": "other_income", "대여료수입": "other_income",
    }
    kind = labels.get(label)
    currency = str(row.get("cur_cd") or "").strip().upper() or "KRW"
    if not kind or currency != "KRW":
        return None
    if row.get("act_no") not in (None, "", link["account_no"]):
        raise BrokerError("NH 거래내역의 계좌를 확인할 수 없습니다.")
    booked = _ymd(row, "trd_dt")
    if not booked:
        raise BrokerError("NH 수입 내역의 날짜를 확인할 수 없습니다.")
    actual = _ymd(row, "ral_trd_dt")
    day = actual if actual and actual <= booked else booked
    gross, tax, fee, interest = (_lenient(row, key) for key in ("trd_amt", "tax_sum", "trd_orn_fee", "int_amt"))
    valid = gross is not None and tax is not None and fee is not None and gross > 0 and tax >= 0 and fee >= 0
    net = gross - tax - fee if valid else None
    if net is not None and (net <= 0 or (interest is not None and interest > 0 and interest != gross)):
        net = None
    before = _lenient(previous, "trd_af_dca") if previous else None
    after = _lenient(row, "trd_af_dca")
    # 바로 앞 행이 다른 통화라면 원화 잔고 전후 검산에 사용하지 않는다.
    previous_currency = str((previous or {}).get("cur_cd") or "").strip().upper() or "KRW"
    if before is not None and after is not None and previous_currency == "KRW" and net is not None and after - before != net:
        net = None
    return {"booked_date": booked, "date": day, "currency": currency, "kind": kind,
            "amount": float(net) if net is not None else None}


def mmw_cash_summaries(row: dict, link: dict, previous: dict | None) -> list[dict]:
    """현금 합산 대상 MMW의 평가이자와 매도 시 공제만 대조한다. 원금은 제외한다."""
    if _compact(row.get("sps_cd_krl_anm")) != "MMW매도" or row.get("iem_cd") != "MMW1003":
        return []
    if (str(row.get("cur_cd") or "").strip().upper() or "KRW") != "KRW":
        return []
    if row.get("act_no") not in (None, "", link["account_no"]):
        raise BrokerError("NH 거래내역의 계좌를 확인할 수 없습니다.")
    booked = _ymd(row, "trd_dt")
    if not booked:
        raise BrokerError("NH MMW 내역의 날짜를 확인할 수 없습니다.")
    actual = _ymd(row, "ral_trd_dt")
    gross, principal, interest, tax, fee, balance = (_lenient(row, key) for key in
        ("trd_amt", "trd_qty", "int_amt", "tax_sum", "trd_orn_fee", "trd_af_bnc_qty"))
    valid = all(value is not None for value in (gross, principal, interest, tax, fee, balance))
    valid = valid and principal > 0 and interest >= 0 and tax >= 0 and fee >= 0 and balance == 0
    # 운영 원화 MMW: 거래수량=원금(원), 거래금액=원금+이자. 다른 상품에는 적용하지 않는다.
    valid = valid and gross - principal == interest and tax + fee <= interest
    before = _lenient(previous, "trd_af_dca") if previous else None
    after = _lenient(row, "trd_af_dca")
    previous_currency = str((previous or {}).get("cur_cd") or "").strip().upper() or "KRW"
    if valid and before is not None and after is not None and previous_currency == "KRW":
        valid = after - before == gross - tax - fee
    context = {"booked_date": booked, "date": actual if actual and actual <= booked else booked, "currency": "KRW"}
    return [{**context, "kind": "mmw_interest", "amount": float(interest) if valid else None},
            {**context, "kind": "mmw_charges", "amount": -float(tax + fee) if valid else None}]


def cash_source_summary(row: dict, link: dict, previous: dict | None) -> dict | None:
    """외화 이용료와 대체 입출금의 명시적 금액만 사유 대조에 사용한다."""
    label = _compact(row.get("sps_cd_krl_anm"))
    currency = str(row.get("cur_cd") or "KRW").strip().upper() or "KRW"
    if label not in {"외화예탁금이용료", "대체입금", "대체출금"}:
        return None
    if row.get("act_no") not in (None, "", link["account_no"]):
        raise BrokerError("NH 거래내역의 계좌를 확인할 수 없습니다.")
    booked, actual = _ymd(row, "trd_dt"), _ymd(row, "ral_trd_dt")
    if not booked:
        raise BrokerError("NH 현금 내역의 날짜를 확인할 수 없습니다.")
    amount, fee, tax = (_lenient(row, key) for key in ("trd_amt", "trd_orn_fee", "tax_sum"))
    if amount is None or amount <= 0 or fee != 0 or tax is None or tax < 0:
        return None
    result = {"booked_date": booked, "date": actual if actual and actual <= booked else booked,
              "currency": currency, "amount": float(amount)}
    if label == "외화예탁금이용료":
        if not re.fullmatch(r"[A-Z]{3}", currency) or currency == "KRW":
            return None
        # trd_amt는 외화 입금, tax_sum은 원화 세금이다. 서로 빼거나 환산하지 않는다.
        # 전후 외화 잔액이 없는 응답은 실제 관측 전액과 정확히 일치할 때만 사용한다.
        before, after = (_lenient(row, key) for key in ("trd_bf_fc_dca", "trd_af_fc_dca"))
        if before is not None and after is not None and after - before != amount:
            return None
        return {**result, "kind": "foreign_interest"}
    if currency != "KRW" or tax != 0:
        return None
    sign = 1 if label == "대체입금" else -1
    before, after = _lenient(previous or {}, "trd_af_dca"), _lenient(row, "trd_af_dca")
    previous_currency = str((previous or {}).get("cur_cd") or "KRW").strip().upper() or "KRW"
    names = [_compact(row.get(key)) for key in ("opi_cus_fnm", "cli_pe_fnm")]
    if before is None or after is None or previous_currency != "KRW" or after - before != sign * amount or not all(names):
        return None
    # 개인 이름 원문은 저장하지 않는다. 양쪽 원장의 상대/의뢰인 조합을 대조하는 지문이다.
    return {**result, "kind": "transfer_in" if sign > 0 else "transfer_out", "amount": float(sign * amount),
            "party": digest(sorted(names))}


def _compact(value) -> str:
    return re.sub(r"\s+", "", str(value or ""))


def _ymd(row: dict, key: str) -> str | None:
    try:
        return datetime.strptime(str(row.get(key) or "").strip(), "%Y%m%d").date().isoformat()
    except ValueError:
        return None


def _finish(data: dict, identity: list) -> dict:
    stable = {key: value for key, value in data.items() if key not in VOLATILE_FIELDS}
    return {**data, "source_key": digest(identity), "source_revision": digest(stable)}


def _lenient(row: dict, key: str) -> Decimal | None:
    try:
        return numeric(row, key)
    except BrokerError:
        return None


def is_domestic_dividend_label(label: str) -> bool:
    text = _compact(label)
    if not text or any(word in text for word in ("주식배당", "외화", "취소", "정정", "환급", "반환", "출금")):
        return False
    return "배당" in text or "분배금" in text


def domestic_dividend(row: dict, link: dict, ordinal: int, previous: dict | None) -> dict | None:
    """종합거래내역 원화 배당 행. 배당이 아니거나 국내 종목이 아니면 None(보류 유지)."""
    if not isinstance(row, dict) or not is_domestic_dividend_label(row.get("sps_cd_krl_anm")):
        return None
    currency = str(row.get("cur_cd") or "").strip().upper() or "KRW"
    raw_code = str(row.get("iem_cd") or "").strip().upper()
    code = raw_code[3:9] if re.fullmatch(r"KR7[0-9A-Z]{6}[0-9]{3}", raw_code) else raw_code
    code = code[1:] if re.fullmatch(r"A[0-9A-Z]{6}", code) else code
    if currency != "KRW" or not re.fullmatch(r"[0-9][0-9A-Z]{5}", code):
        return None
    if row.get("act_no") not in (None, "", link["account_no"]):
        raise BrokerError("NH 거래내역의 계좌를 확인할 수 없습니다.")
    booked = _ymd(row, "trd_dt")
    if not booked:
        raise BrokerError("NH 응답의 거래일자가 없거나 올바르지 않아 배당 가져오기를 보류했습니다.")
    actual = _ymd(row, "ral_trd_dt")
    label = str(row.get("sps_cd_krl_anm") or "").strip()[:100]
    gross, tax, fee = numeric(row, "trd_amt"), numeric(row, "tax_sum"), numeric(row, "trd_orn_fee")
    valid = gross is not None and tax is not None and gross > 0 and 0 <= tax < gross and not fee
    net = gross - tax if valid else None
    # 종합거래내역은 거래 전 예수금이 없다. 바로 앞 행의 거래 후 예수금과의 차이로 검산한다.
    after, before = _lenient(row, "trd_af_dca"), _lenient(previous, "trd_af_dca") if previous else None
    check = "no_previous" if before is None or after is None else "matched" if net is not None and after - before == net else "mismatch"
    data = {"date": actual if actual and actual <= booked else booked, "booked_date": booked, "serial": "",
            "currency": "KRW", "stock_code": code, "symbol": "", "stock_name": str(row.get("iem_nm") or "")[:80],
            "description": label, "net_amount": float(net) if net is not None else None,
            "income_amount": float(net) if net is not None else None,
            "gross_amount": float(gross) if valid else None, "tax_amount": float(tax) if valid else None,
            "fee_amount": 0.0 if valid else None, "fx_rate": 1.0, "domestic_tax_krw": 0,
            "auto_kind": "dividend" if valid else "review", "nh_dividend": True, "source": "nh_total",
            "verification": "nh_confirmed" if valid else "needs_review", "balance_check": check}
    identity = [link["account_fingerprint"], link["environment"], "nh-krdiv", booked, _compact(label), code, ordinal]
    return _finish(data, identity)


def overseas_symbol(symbol: str) -> tuple[str, str]:
    """일별거래내역 종목코드 '티커 시장'(예: 'XYZ US')을 분리한다."""
    match = re.fullmatch(r"([A-Z0-9./-]{1,16})\s+([A-Z]{2})", str(symbol or "").strip().upper())
    return (match[1], match[2]) if match else ("", "")


async def resolve_overseas_code(symbol: str, currency: str) -> str:
    """잔고 동기화와 같은 종목코드로 해석한다. 실패해도 배당은 원래 티커로 기록한다."""
    from services.brokers import overseas_realtime
    from services.brokers.symbols import foreign_code
    ticker, market = overseas_symbol(symbol)
    if not ticker:
        return ""
    try:
        if market in {"US", "HK", "JP"}:
            return foreign_code(ticker, {"US": "200", "HK": "120", "JP": "070"}[market])
        nation, listing = {"AU": ("AUS", "AUD"), "DE": ("DEU", "EUR"), "VN": ("VNM", "VND")}.get(market, (None, None))
        if nation and currency == listing:
            await overseas_realtime.ensure_master()
            return overseas_realtime.code_for_balance(nation + ticker, listing) or ""
    except BrokerError:
        return ""
    return ""


def verified_rate(base: Decimal | None, rate: Decimal | None, taxable_krw: Decimal | None) -> Decimal | None:
    """NH 적용환율을 원화 과세표준으로 자가검증한다. 1단위당 원이 아니면 100단위 표기를 한 번만 시도한다."""
    if base is None or rate is None or taxable_krw is None or base <= 0 or rate <= 0 or taxable_krw <= 0:
        return None
    for candidate in (rate, rate / 100):
        if abs((base * candidate).quantize(Decimal(1), rounding=ROUND_HALF_UP) - taxable_krw) <= 1:
            return candidate
    return None


def overseas_dividend(row: dict, link: dict, stock_code: str = "") -> dict | None:
    """해외주식 일별거래내역 입금 행. 배당·세금 정산 외의 행은 None."""
    if not isinstance(row, dict):
        raise BrokerError("NH 해외 거래내역 형식이 올바르지 않습니다.")
    label = _compact(row.get("sps_cd_nm"))
    if "제세금환급" in label:
        role = "tax_refund"
    elif "배당" in label or "분배" in label:
        role = "dividend" if not any(word in label for word in ("취소", "정정", "주식배당")) else "review"
    else:
        return None
    booked = _ymd(row, "trd_dt")
    raw_serial = row.get("trd_sno")
    serial = str(raw_serial).strip() if isinstance(raw_serial, (int, str)) and not isinstance(raw_serial, bool) else ""
    if not booked or not re.fullmatch(r"[0-9]{1,10}", serial):
        raise BrokerError("NH 해외 거래내역의 거래일자·일련번호를 확인할 수 없어 배당 가져오기를 보류했습니다.")
    currency = str(row.get("cur_cd_nm") or "").strip().upper()
    if not re.fullmatch(r"[A-Z]{3}", currency) or currency == "KRW":
        raise BrokerError("NH 해외 배당의 통화를 확인할 수 없어 배당 가져오기를 보류했습니다.")
    actual = _ymd(row, "ral_trd_dt")
    net, local, domestic = numeric(row, "fc_trd_amt"), numeric(row, "fc_tax_sum"), numeric(row, "tax_sum")
    rate, taxable = numeric(row, "aly_xcg_rt"), numeric(row, "krw_sas_amt")
    checks = net is not None and net > 0 and local is not None and local >= 0 and domestic is not None and domestic >= 0
    # 예수금 전후 값이 오면 외화 +순입금, 원화 −국내세 관계를 검산한다(운영 69/69 성립).
    fc_before, fc_after = _lenient(row, "trd_bf_fc_dca"), _lenient(row, "trd_af_fc_dca")
    krw_before, krw_after = _lenient(row, "trd_bf_dca"), _lenient(row, "trd_af_dca")
    if checks and fc_before is not None and fc_after is not None and abs(fc_after - fc_before - net) > Decimal("0.005"):
        checks = False
    if checks and krw_before is not None and krw_after is not None and abs(krw_after - krw_before + domestic) > Decimal("0.5"):
        checks = False
    # 배당: 세전 = 순입금 + 현지세. 세금 정산: fc_tax_sum 이 원배당 세전(과세표준 기준)이다.
    gross = net + local if checks and role == "dividend" else None
    base = gross if role == "dividend" else local
    fx = verified_rate(base, rate, taxable) if checks and role != "review" else None
    verified = fx is not None
    net_krw = (net * fx).quantize(Decimal(1), rounding=ROUND_HALF_UP) - domestic if verified else None
    ticker, market = overseas_symbol(row.get("iem_cd"))
    name = str(row.get("iem_krl_nm") or row.get("oss_iem_nm") or "")[:80]
    description = "외화제세금환급 · 배당 세금 정산" if role == "tax_refund" else str(row.get("sps_cd_nm") or "").strip()[:100]
    data = {"date": actual if actual and actual <= booked else booked, "booked_date": booked, "serial": serial,
            "currency": currency, "stock_code": stock_code, "symbol": f"{ticker} {market}".strip(), "stock_name": name,
            "description": description, "net_amount": float(net) if net is not None else None,
            "income_amount": float(net) if net is not None and net > 0 else None,
            "gross_amount": float(gross) if gross is not None else None,
            "tax_amount": float(local) if role == "dividend" and local is not None else None,
            "fee_amount": None, "fx_rate": float(fx) if verified else None,
            "domestic_tax_krw": float(domestic) if domestic is not None else None,
            "gross_krw": float(taxable) if verified and role == "dividend" else None,
            "net_krw": float(net_krw) if net_krw is not None else None,
            "auto_kind": "dividend" if verified else "review", "nh_dividend": role == "dividend",
            "adjustment": "tax_refund" if role == "tax_refund" else None, "source": "nh_gbdaily",
            "verification": "nh_confirmed" if verified else "needs_review"}
    if role == "tax_refund":
        data["refund_base_gross"] = float(local) if local is not None else None
    identity = [link["account_fingerprint"], link["environment"], "nh-gbdaily", booked, serial.lstrip("0") or "0"]
    return _finish(data, identity)


def _check_message(page: dict):
    message = page.get("message")
    detail = str(message.get("usr_msg") or "") if isinstance(message, dict) else ""
    if any(word in detail for word in ("오류", "실패", "불가", "권한", "초과", "잘못")):
        raise BrokerError("NH 거래내역 조회를 처리하지 못했습니다. 기존 내역을 유지합니다.")


def _put(collected: dict, data: dict):
    old = collected.get(data["source_key"])
    if old and old != data:
        raise BrokerError("동일 거래의 내용이 달라 내역 갱신을 보류했습니다.")
    collected[data["source_key"]] = data


async def _domestic_dividends(user: str, link: dict, start: date, end: date, collected: dict,
                              cash_summaries: dict | None = None, cash_parts: dict | None = None):
    ordinals: dict[tuple, int] = {}
    while start <= end:
        # 운영에서 365일 한 번 조회(연속 조회 포함)를 확인했다. 빈 구간 호출 수를 줄인다.
        until = min(start + timedelta(days=DOMESTIC_WINDOW_DAYS), end)
        pages = await namuh.pages(user, link["credential_id"], "/common/inquiry/v1/totalTransaction", {
            "act_no": link["account_no"], "iqr_tp_cd": "1", "iqr_rge_cd": "2",
            "iqr_sta_dt": start.strftime("%Y%m%d"), "iqr_end_dt": until.strftime("%Y%m%d"),
            "iem_llf_cd": "00", "act_trd_dtl_cd": "00",
        }, "live")
        previous = None
        for page in pages:
            _check_message(page)
            rows = page.get("Output_0")
            if rows is None and str(page.get("rsp_cd") or "").strip() in EMPTY_RESPONSE_CODES:
                # 내역이 없는 기간은 Output 블록 없이 '조회할 내역이 없습니다'만 온다.
                continue
            if not isinstance(rows, list):
                # 누락 블록을 0건 성공으로 처리하면 누락된 내역이 이후에도 숨겨진다.
                raise BrokerError("NH 거래내역 응답을 확인할 수 없어 이전 내역을 유지했습니다.")
            for row in rows:
                if not isinstance(row, dict):
                    raise BrokerError("NH 거래내역 형식이 올바르지 않습니다.")
                if cash_summaries is not None:
                    incomes = [cash_income_summary(row, link, previous), *mmw_cash_summaries(row, link, previous),
                               cash_source_summary(row, link, previous)]
                    for income in filter(None, incomes):
                        if not start.isoformat() <= income["booked_date"] <= until.isoformat():
                            raise BrokerError("NH 조회 기간 밖의 수입이 반환되었습니다.")
                        key = tuple(income[field] for field in ("booked_date", "date", "currency", "kind"))
                        old = cash_summaries.get(key, 0)
                        # 같은 일자·분류 중 검산 실패가 하나라도 있으면 부분 합계를 확정하지 않는다.
                        cash_summaries[key] = None if old is None or income["amount"] is None else old + Decimal(str(income["amount"]))
                        if cash_parts is not None and income["amount"] is not None:
                            part = {"amount": income["amount"]}
                            if income.get("party"):
                                part["party"] = income["party"]
                            cash_parts.setdefault(key, []).append(part)
                if is_domestic_dividend_label(row.get("sps_cd_krl_anm")):
                    group = (str(row.get("trd_dt")), _compact(row.get("sps_cd_krl_anm")), str(row.get("iem_cd") or "").strip())
                    ordinals[group] = ordinals.get(group, 0) + 1
                    data = domestic_dividend(row, link, ordinals[group], previous)
                    if data:
                        if not start.isoformat() <= data["booked_date"] <= until.isoformat():
                            raise BrokerError("NH 조회 기간 밖의 거래가 반환되었습니다.")
                        _put(collected, data)
                previous = row
        start = until + timedelta(days=1)


def _overseas_trade(row: dict) -> tuple[tuple, dict] | None:
    """외화 결제 순액은 거래 전후 예수금과 수량의 방향까지 맞을 때만 보존한다."""
    side = {("매수", "외화증권매수"): -1, ("매도", "외화증권매도"): 1}.get(
        (_compact(row.get("act_trd_tp_nm")), _compact(row.get("sps_cd_nm"))))
    if side is None:
        return None
    booked, actual = _ymd(row, "trd_dt"), _ymd(row, "ral_trd_dt")
    serial = str(row.get("trd_sno") or "").strip()
    currency = str(row.get("cur_cd_nm") or "").strip().upper()
    if not booked or not actual or actual > booked or not re.fullmatch(r"[0-9]{1,5}", serial) or currency not in CURRENCY_TO_FX_CODE:
        return None
    net, before, after, qty, old_qty, new_qty = (_lenient(row, key) for key in
        ("fc_trd_amt", "trd_bf_fc_dca", "trd_af_fc_dca", "trd_qty", "trd_bf_bnc_qty", "trd_af_bnc_qty"))
    if (None in (net, before, after, qty, old_qty, new_qty) or net <= 0 or qty <= 0
            or after - before != side * net or new_qty - old_qty != side * -qty):
        return None
    return (booked, actual, currency, "foreign_trade"), {
        "serial": int(serial), "amount": float(side * net), "before": float(before), "after": float(after),
    }


def overseas_fill(row: dict, stock_code: str = "") -> dict | None:
    """해외 매수·매도 한 건의 표시용 이력. 예수금 대조(_overseas_trade)와 달리 전후 잔액 검산에 쓰지 않는다."""
    side = {("매수", "외화증권매수"): "buy", ("매도", "외화증권매도"): "sell"}.get(
        (_compact(row.get("act_trd_tp_nm")), _compact(row.get("sps_cd_nm"))))
    day, currency = _ymd(row, "trd_dt"), str(row.get("cur_cd_nm") or "").strip().upper()
    quantity, price = _lenient(row, "trd_qty"), _lenient(row, "trd_uit_pr")
    if (not side or not day or currency not in CURRENCY_TO_FX_CODE or quantity is None or price is None
            or quantity <= 0 or price <= 0):
        return None
    ticker, market = overseas_symbol(row.get("iem_cd"))
    name = next((str(row[key]).strip() for key in ("iem_krl_nm", "iem_nm", "oss_iem_nm") if row.get(key)), "")
    return {"date": day, "stock_code": stock_code, "symbol": f"{ticker} {market}".strip(), "stock_name": name[:80], "side": side,
            "currency": currency, "quantity": float(quantity), "amount": float(quantity * price)}


async def _overseas_activity(user: str, link: dict, start: date, end: date, collected: dict, fills: list | None = None) -> list[dict]:
    pages = await namuh.pages(user, link["credential_id"], GB_DAILY, {
        "act_no": link["account_no"], "iqr_sta_dt": start.strftime("%Y%m%d"), "iqr_end_dt": end.strftime("%Y%m%d"),
        # 00=전체, 00001=외화주식. 매매는 예수금 대조에만 쓰고 배당만 원장에 기록한다.
        "act_trd_cfc_cd": "00", "iem_mlf_cd": "00001", "iem_cd": "",
    }, "live")
    codes: dict[tuple, str] = {}
    trades: dict[tuple, tuple] = {}
    history: dict[tuple, dict] = {}

    async def code_of(row):
        key = (str(row.get("iem_cd") or ""), str(row.get("cur_cd_nm") or "").strip().upper())
        if key not in codes:
            codes[key] = await resolve_overseas_code(*key)
        return codes[key]

    for page in pages:
        _check_message(page)
        rows = page.get("Output_0")
        if rows is None and str(page.get("rsp_cd") or "").strip() in EMPTY_RESPONSE_CODES:
            continue
        if not isinstance(rows, list):
            raise BrokerError("NH 해외 거래내역 응답을 확인할 수 없어 이전 내역을 유지했습니다.")
        for row in rows:
            if not isinstance(row, dict):
                raise BrokerError("NH 해외 거래내역 형식이 올바르지 않습니다.")
            trade = _overseas_trade(row)
            if trade:
                key, part = trade
                if not start.isoformat() <= key[0] <= end.isoformat():
                    raise BrokerError("NH 조회 기간 밖의 해외 매매가 반환되었습니다.")
                identity = (key[0], part["serial"])
                if identity in trades and trades[identity] != trade:
                    raise BrokerError("같은 일련번호의 NH 해외 매매 내용이 다릅니다.")
                trades[identity] = trade
            fill = overseas_fill(row)
            if fill and start.isoformat() <= fill["date"] <= end.isoformat():
                # (처리일, 일련번호)가 유일하다. 연속조회 경계에서 겹친 행을 두 번 세지 않는다.
                history[(fill["date"], str(row.get("trd_sno")))] = {**fill, "stock_code": await code_of(row)}
            if not overseas_dividend(row, link):
                continue
            data = overseas_dividend(row, link, await code_of(row))
            if not start.isoformat() <= data["booked_date"] <= end.isoformat():
                raise BrokerError("NH 조회 기간 밖의 거래가 반환되었습니다.")
            _put(collected, data)
    if fills is not None:
        fills.extend(history.values())
    groups: dict[tuple, list] = {}
    for key, part in (trades[identity] for identity in sorted(trades)):
        groups.setdefault(key, []).append(part)
    return [dict(zip(("booked_date", "date", "currency", "kind"), key),
                 amount=float(sum(Decimal(str(part["amount"])) for part in parts)), parts=parts)
            for key, parts in groups.items()]


async def fetch(user: str, link: dict, start: date, end: date) -> list[dict]:
    """확정 배당과 예수금 변동 대조에 쓰는 별도 근거를 조회한다."""
    if link["environment"] != "live":
        raise BrokerError("NH 종합거래내역은 실계좌에서만 제공됩니다.")
    if start > end or end > datetime.now(KST).date() or (end - start).days > 366:
        raise BrokerError("거래내역 조회 기간은 오늘까지 최대 1년으로 지정해 주세요.")
    collected: dict[str, dict] = {}
    cash_summaries = {}
    cash_parts = {}
    await _domestic_dividends(user, link, start, end, collected, cash_summaries, cash_parts)
    summaries = [dict(zip(("booked_date", "date", "currency", "kind"), key), amount=float(amount), parts=cash_parts[key])
                 for key, amount in cash_summaries.items() if amount is not None]
    fills = None
    if link.get("product", "stocks") == "stocks":
        fills = []
        summaries.extend(await _overseas_activity(user, link, start, end, collected, fills))
    batch = ActivityBatch(collected.values(), summaries, start, end)
    batch.stock_trades = fills
    return batch
